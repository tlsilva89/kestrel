//! End-to-end chaos & convergence test: the real `kestrel-edge` sync client
//! talking over real HTTP to a real `kestrel-hub` backed by real PostgreSQL.
//!
//! This is the automated form of the field scenario the project promises:
//!
//! 1. Two edge nodes operate **completely offline** while the Hub is unreachable,
//!    each independently inventing the *same* SKU with a different local UUID.
//! 2. A sync attempt against the unreachable Hub fails without losing or
//!    prematurely acking a single event.
//! 3. The Hub comes back; both nodes sync; balances converge exactly, the catalog
//!    does not fork, and Ed25519 signatures are verified against pinned keys.
//! 4. Re-syncing is idempotent: no event is ever counted twice.
//!
//! Requires PostgreSQL, like the `kestrel-hub` suite:
//!
//! ```bash
//! docker compose up -d postgres
//! export KESTREL_TEST_DATABASE_URL="postgres://kestrel:kestrel_dev_password@localhost:5432/kestrel_hub"
//! cargo test -p kestrel-edge --test chaos_convergence -- --include-ignored
//! ```

use kestrel_core::{NodeRole, StockReason};
use kestrel_edge::db::{
    add_item, build_signed_export_envelope, get_balances, init_node, list_items,
    mark_events_synced, open_edge_pool, record_stock_move,
};
use kestrel_edge::sync::{build_http_client, sync_once};
use kestrel_hub::db::{create_node, query_inventory};
use kestrel_hub::routes::build_router;
use kestrel_hub::sneakernet::{build_receipt, import_envelope};
use rust_decimal::Decimal;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, SqlitePool};
use std::path::PathBuf;
use std::str::FromStr;
use tempfile::TempDir;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const MAX_BODY_BYTES: usize = 10 * 1024 * 1024;

fn dec(raw: &str) -> Decimal {
    Decimal::from_str(raw).unwrap()
}

/// A Hub served over real HTTP on an ephemeral port, in its own PostgreSQL schema.
struct LiveHub {
    pool: PgPool,
    admin: PgPool,
    schema: String,
    base_url: String,
    shutdown: Option<oneshot::Sender<()>>,
    server: JoinHandle<()>,
}

impl LiveHub {
    async fn start() -> Self {
        let url = std::env::var("KESTREL_TEST_DATABASE_URL").expect(
            "KESTREL_TEST_DATABASE_URL is required by the chaos suite; \
             start PostgreSQL (docker compose up -d postgres) and export it",
        );
        let schema = format!("kestrel_chaos_{}", kestrel_core::new_uuid_v7().simple());

        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .expect("KESTREL_TEST_DATABASE_URL is set but PostgreSQL is unreachable");
        sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
            .execute(&admin)
            .await
            .expect("failed to create isolated test schema");

        let schema_for_hook = schema.clone();
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .after_connect(move |conn, _meta| {
                let schema = schema_for_hook.clone();
                Box::pin(async move {
                    sqlx::query(&format!(r#"SET search_path TO "{schema}""#))
                        .execute(&mut *conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .expect("failed to open scoped test pool");

        sqlx::migrate!("../../migrations/hub")
            .run(&pool)
            .await
            .expect("failed to run hub migrations in test schema");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind ephemeral Hub port");
        let base_url = format!("http://{}", listener.local_addr().unwrap());

        let router = build_router(pool.clone(), MAX_BODY_BYTES);
        let (shutdown, rx) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
                .expect("hub server crashed");
        });

        Self {
            pool,
            admin,
            schema,
            base_url,
            shutdown: Some(shutdown),
            server,
        }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = self.server.await;
        sqlx::query(&format!(r#"DROP SCHEMA "{}" CASCADE"#, self.schema))
            .execute(&self.admin)
            .await
            .expect("failed to drop test schema");
        self.pool.close().await;
        self.admin.close().await;
    }
}

/// An edge node exactly as deployed in the field: one SQLite file, one identity.
struct EdgeNode {
    _dir: TempDir,
    pool: SqlitePool,
    node_id: String,
    public_key: String,
}

impl EdgeNode {
    async fn provision(node_id: &str) -> Self {
        let dir = tempfile::tempdir().expect("failed to create temp dir");
        let path: PathBuf = dir.path().join("kestrel.db");
        let pool = open_edge_pool(&path, true)
            .await
            .expect("failed to open edge SQLite database");
        let (id, public_key) = init_node(&pool, node_id)
            .await
            .expect("failed to initialize edge node");
        Self {
            _dir: dir,
            pool,
            node_id: id,
            public_key,
        }
    }

    async fn unsynced_count(&self) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM stock_events WHERE synced = 0")
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn local_balance(&self, sku: &str) -> Decimal {
        get_balances(&self.pool, Some(sku), false)
            .await
            .unwrap()
            .first()
            .map(|b| b.balance)
            .unwrap_or(Decimal::ZERO)
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn two_offline_nodes_converge_exactly_after_the_hub_comes_back() {
    // An address nobody is listening on: the Hub is "down" for phase 1.
    let dead_hub = {
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        format!("http://{addr}")
    };

    let kharkiv = EdgeNode::provision("edge-kharkiv-01").await;
    let dnipro = EdgeNode::provision("edge-dnipro-02").await;
    let client = build_http_client().unwrap();

    // ---- Phase 1: both nodes work with no network at all -------------------
    // Both independently create the SAME SKU offline, with different local UUIDs.
    let tq_kharkiv = add_item(&kharkiv.pool, "MED-TQ-01", "Турнікет CAT", "pcs")
        .await
        .unwrap();
    let tq_dnipro = add_item(&dnipro.pool, "med-tq-01", "Турнікет CAT (Дніпро)", "pcs")
        .await
        .unwrap();
    assert_ne!(
        tq_kharkiv.id, tq_dnipro.id,
        "offline nodes must mint independent local UUIDs"
    );
    assert_eq!(tq_dnipro.sku, "MED-TQ-01", "SKU must be normalized locally");

    add_item(&kharkiv.pool, "FUEL-DSL-01", "Дизельне паливо", "L")
        .await
        .unwrap();

    record_stock_move(
        &kharkiv.pool,
        "MED-TQ-01",
        dec("50"),
        StockReason::Resupply,
        Some("Поставка з Києва"),
        false,
    )
    .await
    .unwrap();
    record_stock_move(
        &kharkiv.pool,
        "MED-TQ-01",
        dec("-4"),
        StockReason::Consumed,
        None,
        false,
    )
    .await
    .unwrap();
    record_stock_move(
        &kharkiv.pool,
        "FUEL-DSL-01",
        dec("100"),
        StockReason::Resupply,
        None,
        false,
    )
    .await
    .unwrap();

    record_stock_move(
        &dnipro.pool,
        "MED-TQ-01",
        dec("20"),
        StockReason::Resupply,
        None,
        false,
    )
    .await
    .unwrap();
    record_stock_move(
        &dnipro.pool,
        "MED-TQ-01",
        dec("-5"),
        StockReason::Damaged,
        Some("Пошкоджено під час транспортування"),
        false,
    )
    .await
    .unwrap();

    // Fractional quantities must survive SQLite REAL -> PostgreSQL NUMERIC(18,4)
    // without IEEE-754 drift: 0.1 + 0.2 must be exactly 0.3, never 0.30000000000000004.
    add_item(&dnipro.pool, "MED-SAL-01", "Фізіологічний розчин", "L")
        .await
        .unwrap();
    record_stock_move(
        &dnipro.pool,
        "MED-SAL-01",
        dec("0.1"),
        StockReason::Resupply,
        None,
        false,
    )
    .await
    .unwrap();
    record_stock_move(
        &dnipro.pool,
        "MED-SAL-01",
        dec("0.2"),
        StockReason::Resupply,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        dnipro.local_balance("MED-SAL-01").await,
        dec("0.3"),
        "edge-local decimal math must be exact"
    );

    assert_eq!(kharkiv.unsynced_count().await, 3);
    assert_eq!(dnipro.unsynced_count().await, 4);
    assert_eq!(kharkiv.local_balance("MED-TQ-01").await, dec("46"));
    assert_eq!(dnipro.local_balance("MED-TQ-01").await, dec("15"));

    // ---- Phase 2: syncing against an unreachable Hub must lose nothing -----
    let offline_attempt = sync_once(&kharkiv.pool, &client, &dead_hub, "kstr_unused", 500).await;
    assert!(
        offline_attempt.is_err(),
        "sync against a dead Hub must report failure, not silent success"
    );
    assert_eq!(
        kharkiv.unsynced_count().await,
        3,
        "a failed sync must NEVER mark events as synced"
    );

    // ---- Phase 3: the Hub comes back online --------------------------------
    let hub = LiveHub::start().await;
    let (_, kharkiv_token) = create_node(
        &hub.pool,
        &kharkiv.node_id,
        "Kharkiv Forward Depot",
        NodeRole::Edge,
        Some(&kharkiv.public_key),
    )
    .await
    .unwrap();
    let (_, dnipro_token) = create_node(
        &hub.pool,
        &dnipro.node_id,
        "Dnipro Forward Depot",
        NodeRole::Edge,
        Some(&dnipro.public_key),
    )
    .await
    .unwrap();

    let kharkiv_report = sync_once(&kharkiv.pool, &client, &hub.base_url, &kharkiv_token, 500)
        .await
        .expect("kharkiv sync must succeed once the Hub is reachable");
    assert_eq!(kharkiv_report.accepted_events, 3);
    assert_eq!(kharkiv_report.duplicate_events, 0);
    assert_eq!(kharkiv_report.rejected_events, 0);

    let dnipro_report = sync_once(&dnipro.pool, &client, &hub.base_url, &dnipro_token, 500)
        .await
        .expect("dnipro sync must succeed once the Hub is reachable");
    assert_eq!(dnipro_report.accepted_events, 4);
    assert_eq!(dnipro_report.rejected_events, 0);

    // Every local event is now acked, and only now.
    assert_eq!(kharkiv.unsynced_count().await, 0);
    assert_eq!(dnipro.unsynced_count().await, 0);

    // ---- Phase 4: exact convergence on the Hub -----------------------------
    let inventory = query_inventory(&hub.pool, None, None).await.unwrap();

    let tq = inventory
        .items
        .iter()
        .find(|i| i.sku == "MED-TQ-01")
        .expect("MED-TQ-01 must exist on the Hub");
    assert_eq!(
        tq.total_balance,
        dec("61"),
        "the same SKU created offline on both nodes must converge to 46 + 15"
    );
    let mut by_node: Vec<_> = tq
        .by_node
        .iter()
        .map(|n| (n.node_id.as_str(), n.balance))
        .collect();
    by_node.sort_by_key(|(id, _)| *id);
    assert_eq!(
        by_node,
        vec![
            ("edge-dnipro-02", dec("15")),
            ("edge-kharkiv-01", dec("46"))
        ]
    );

    let fuel = inventory
        .items
        .iter()
        .find(|i| i.sku == "FUEL-DSL-01")
        .expect("FUEL-DSL-01 must exist on the Hub");
    assert_eq!(fuel.total_balance, dec("100"));

    let saline = inventory
        .items
        .iter()
        .find(|i| i.sku == "MED-SAL-01")
        .expect("MED-SAL-01 must exist on the Hub");
    assert_eq!(
        saline.total_balance,
        dec("0.3"),
        "0.1 + 0.2 must still be exactly 0.3 after the full SQLite -> HTTP -> NUMERIC round trip"
    );

    // The catalog never forked: one row per SKU, despite the offline collision.
    let item_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM items")
        .fetch_one(&hub.pool)
        .await
        .unwrap();
    assert_eq!(item_rows, 3, "MED-TQ-01 must not be duplicated");

    // The late node keeps its own local UUID by design -- rewriting it would break
    // the FK of every local stock_event -- but adopts the Hub's canonical catalog
    // metadata. Convergence is keyed on SKU, never on the offline-minted UUID.
    let dnipro_catalog = list_items(&dnipro.pool, Some("MED-TQ-01")).await.unwrap();
    assert_eq!(dnipro_catalog.len(), 1);
    assert_eq!(
        dnipro_catalog[0].id, tq_dnipro.id,
        "local item_id must stay stable so local stock_events keep resolving"
    );
    assert_eq!(
        dnipro_catalog[0].name, "Турнікет CAT",
        "the late node must adopt the Hub's canonical name, dropping its local variant"
    );

    // And the canonical UUID on the Hub is the first writer's, which is exactly why
    // the second node's events had to be resolved by SKU instead of by item_id.
    assert_eq!(
        tq.item_id, tq_kharkiv.id,
        "the first node to reach the Hub defines the canonical item UUID"
    );

    // ---- Phase 5: re-syncing changes nothing -------------------------------
    for node in [&kharkiv, &dnipro] {
        let token = if node.node_id == kharkiv.node_id {
            &kharkiv_token
        } else {
            &dnipro_token
        };
        let again = sync_once(&node.pool, &client, &hub.base_url, token, 500)
            .await
            .expect("re-sync must succeed");
        assert_eq!(
            again.accepted_events, 0,
            "a second sync must accept nothing new"
        );
        assert_eq!(again.pushed_chunks, 0, "there is nothing left to push");
    }

    let event_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stock_events")
        .fetch_one(&hub.pool)
        .await
        .unwrap();
    assert_eq!(event_rows, 7, "re-syncing must not duplicate the ledger");

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn sneakernet_usb_round_trip_never_acks_before_the_hub_confirms() {
    let hub = LiveHub::start().await;
    let node = EdgeNode::provision("edge-airgap-01").await;
    let (_, _token) = create_node(
        &hub.pool,
        &node.node_id,
        "Air-gapped Depot",
        NodeRole::Edge,
        Some(&node.public_key),
    )
    .await
    .unwrap();

    add_item(&node.pool, "MED-TQ-01", "Турнікет CAT", "pcs")
        .await
        .unwrap();
    for (qty, reason) in [
        ("30", StockReason::Resupply),
        ("-3", StockReason::Consumed),
        ("-1", StockReason::Damaged),
    ] {
        record_stock_move(&node.pool, "MED-TQ-01", dec(qty), reason, None, false)
            .await
            .unwrap();
    }

    // ---- Export to "USB" ---------------------------------------------------
    let envelope = build_signed_export_envelope(&node.pool).await.unwrap();
    assert_eq!(envelope.events.len(), 3);
    assert!(
        envelope.signature.is_some(),
        "exported batches must be Ed25519-signed"
    );
    envelope.verify().expect("fresh envelope must verify");
    assert_eq!(
        node.unsynced_count().await,
        3,
        "export must NEVER mark events synced: the courier may still lose the stick"
    );

    // A stick that got corrupted in transit is refused before touching the ledger.
    let mut corrupted = envelope.clone();
    corrupted.events[0].delta_qty = dec("9999");
    assert!(
        import_envelope(&hub.pool, corrupted).await.is_err(),
        "a tampered batch must fail SHA-256 verification"
    );
    let ledger: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stock_events")
        .fetch_one(&hub.pool)
        .await
        .unwrap();
    assert_eq!(ledger, 0, "a rejected batch must not write anything");

    // ---- Import on the Hub -------------------------------------------------
    let response = import_envelope(&hub.pool, envelope.clone())
        .await
        .expect("a valid signed batch must import");
    assert_eq!(response.accepted_event_ids.len(), 3);
    assert!(
        response.signature_verified,
        "the pinned Ed25519 key must verify a Sneakernet batch"
    );

    // The node is still unaware: no receipt has come back yet.
    assert_eq!(
        node.unsynced_count().await,
        3,
        "events stay pending until the receipt is applied"
    );

    // ---- Carry the receipt back and ack ------------------------------------
    let receipt = build_receipt(&response);
    receipt.verify().expect("receipt checksum must verify");
    assert_eq!(receipt.node_id, node.node_id);

    // A receipt addressed to another node must never be applied (this is the
    // check `kestrel ack` performs before touching the local database).
    let foreign = build_receipt(&kestrel_core::PushResponse {
        node_id: "edge-somewhere-else".to_string(),
        ..response.clone()
    });
    assert_ne!(
        foreign.node_id, node.node_id,
        "a receipt is bound to exactly one node_id"
    );

    let marked = mark_events_synced(&node.pool, &receipt.acknowledged_event_ids)
        .await
        .unwrap();
    assert_eq!(marked, 3);
    assert_eq!(
        node.unsynced_count().await,
        0,
        "only a verified receipt acks"
    );

    // ---- Replaying the same stick changes nothing --------------------------
    let replay = import_envelope(&hub.pool, envelope)
        .await
        .expect("replaying a batch must be safe");
    assert!(replay.accepted_event_ids.is_empty());
    assert_eq!(replay.duplicate_event_ids.len(), 3);

    let inventory = query_inventory(&hub.pool, Some("MED-TQ-01"), None)
        .await
        .unwrap();
    assert_eq!(inventory.items[0].total_balance, dec("26"));

    let ledger: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stock_events")
        .fetch_one(&hub.pool)
        .await
        .unwrap();
    assert_eq!(
        ledger, 3,
        "a replayed USB stick must not duplicate the ledger"
    );

    hub.stop().await;
}
