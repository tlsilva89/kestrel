//! Integration tests for `kestrel-hub` against a real PostgreSQL instance.
//!
//! These tests exercise the guarantees that cannot be proven by unit tests alone:
//! Bearer authentication, `node_id` anti-spoofing, end-to-end push idempotency,
//! canonical SKU convergence for items created offline on multiple nodes,
//! server-clock pull cursors, inventory aggregation, and Ed25519 key pinning.
//!
//! They require a PostgreSQL server. Point `KESTREL_TEST_DATABASE_URL` at it:
//!
//! ```bash
//! docker compose up -d postgres
//! export KESTREL_TEST_DATABASE_URL="postgres://kestrel:kestrel_dev_password@localhost:5432/kestrel_hub"
//! cargo test -p kestrel-hub --test hub_integration -- --include-ignored
//! ```
//!
//! Every test is `#[ignore]`d so that a plain `cargo test --workspace` on a
//! machine with no database reports them honestly as *ignored* rather than as
//! passing. Run them with `-- --include-ignored`; CI always does, against a
//! PostgreSQL 16 service container (see `.github/workflows/ci.yml`).
//!
//! Every test runs inside its own throwaway PostgreSQL schema, so tests are
//! isolated and may run concurrently against one database.

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use kestrel_core::{
    generate_ed25519_keypair, sign_push_body, InventoryResponse, Item, NodeRole, PullResponse,
    PushEventDto, PushRequest, PushResponse, StockReason,
};
use kestrel_hub::db::{create_node, revoke_node};
use kestrel_hub::routes::build_router;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::str::FromStr;
use tower::ServiceExt;
use uuid::Uuid;

const MAX_BODY_BYTES: usize = 10 * 1024 * 1024;

/// A disposable Hub instance bound to its own PostgreSQL schema.
struct TestHub {
    router: Router,
    pool: PgPool,
    admin: PgPool,
    schema: String,
}

impl TestHub {
    async fn start() -> Self {
        let url = std::env::var("KESTREL_TEST_DATABASE_URL").expect(
            "KESTREL_TEST_DATABASE_URL is required by the hub integration suite; \
             start PostgreSQL (docker compose up -d postgres) and export it",
        );
        let schema = format!("kestrel_test_{}", kestrel_core::new_uuid_v7().simple());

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

        Self {
            router: build_router(pool.clone(), MAX_BODY_BYTES),
            pool,
            admin,
            schema,
        }
    }

    async fn request(&self, req: Request<Body>) -> (StatusCode, Vec<u8>) {
        let response = self
            .router
            .clone()
            .oneshot(req)
            .await
            .expect("router call failed");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), MAX_BODY_BYTES)
            .await
            .expect("failed to read response body");
        (status, bytes.to_vec())
    }

    async fn get(&self, uri: &str, token: Option<&str>) -> (StatusCode, Vec<u8>) {
        let mut builder = Request::builder().method("GET").uri(uri);
        if let Some(t) = token {
            builder = builder.header("Authorization", format!("Bearer {t}"));
        }
        self.request(builder.body(Body::empty()).unwrap()).await
    }

    async fn push(&self, token: &str, payload: &PushRequest) -> (StatusCode, Vec<u8>) {
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/sync/push")
            .header("Authorization", format!("Bearer {token}"))
            .header("Content-Type", "application/json")
            .body(Body::from(serde_json::to_vec(payload).unwrap()))
            .unwrap();
        self.request(req).await
    }

    /// Pushes and asserts `200 OK`, returning the decoded response.
    async fn push_ok(&self, token: &str, payload: &PushRequest) -> PushResponse {
        let (status, body) = self.push(token, payload).await;
        assert_eq!(status, StatusCode::OK, "push failed: {}", as_text(&body));
        decode(&body)
    }

    async fn inventory(&self, token: &str, query: &str) -> InventoryResponse {
        let uri = if query.is_empty() {
            "/api/v1/inventory".to_string()
        } else {
            format!("/api/v1/inventory?{query}")
        };
        let (status, body) = self.get(&uri, Some(token)).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "inventory failed: {}",
            as_text(&body)
        );
        decode(&body)
    }

    async fn stop(self) {
        sqlx::query(&format!(r#"DROP SCHEMA "{}" CASCADE"#, self.schema))
            .execute(&self.admin)
            .await
            .expect("failed to drop test schema");
        self.pool.close().await;
        self.admin.close().await;
    }
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> T {
    serde_json::from_slice(body)
        .unwrap_or_else(|e| panic!("unexpected body ({e}): {}", as_text(body)))
}

fn as_text(body: &[u8]) -> String {
    String::from_utf8_lossy(body).to_string()
}

fn dec(raw: &str) -> Decimal {
    Decimal::from_str(raw).unwrap()
}

/// Renders a pull cursor the way the edge client does: microsecond precision so
/// the cursor never floors back onto an already-seen row, and a `Z` suffix so it
/// survives a query string without percent-encoding.
fn cursor(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn item(sku: &str, name: &str, unit: &str) -> Item {
    Item {
        id: kestrel_core::new_uuid_v7(),
        sku: sku.to_string(),
        name: name.to_string(),
        unit: unit.to_string(),
        created_at: Utc::now(),
    }
}

fn event(item: &Item, qty: &str, reason: StockReason) -> PushEventDto {
    PushEventDto {
        event_id: Uuid::now_v7(),
        item_id: item.id,
        sku: Some(item.sku.clone()),
        delta_qty: dec(qty),
        reason,
        note: None,
        created_at: Utc::now(),
    }
}

fn unsigned_batch(node_id: &str, items: Vec<Item>, events: Vec<PushEventDto>) -> PushRequest {
    PushRequest {
        node_id: node_id.to_string(),
        items,
        events,
        public_key: None,
        signature: None,
    }
}

/// Looks up a SKU's consolidated balance, or `None` when the SKU has no events.
fn total_for<'a>(
    inv: &'a InventoryResponse,
    sku: &str,
) -> Option<&'a kestrel_core::InventoryItemDto> {
    inv.items.iter().find(|i| i.sku == sku)
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn health_endpoint_verifies_real_database_connectivity() {
    let hub = TestHub::start().await;

    let (status, body) = hub.get("/health", None).await;
    assert_eq!(status, StatusCode::OK);

    let health: serde_json::Value = decode(&body);
    assert_eq!(health["status"], "ok");
    assert_eq!(health["database"], "connected");
    assert_eq!(health["version"], env!("CARGO_PKG_VERSION"));
    assert!(health["server_time"].is_string());

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn protected_endpoints_reject_missing_invalid_and_revoked_tokens() {
    let hub = TestHub::start().await;
    let (_, token) = create_node(
        &hub.pool,
        "edge-kharkiv-01",
        "Kharkiv 01",
        NodeRole::Edge,
        None,
    )
    .await
    .unwrap();

    // No Authorization header at all.
    let (status, _) = hub.get("/api/v1/inventory", None).await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "missing token must be 401"
    );

    // Malformed scheme.
    let req = Request::builder()
        .method("GET")
        .uri("/api/v1/inventory")
        .header("Authorization", format!("Basic {token}"))
        .body(Body::empty())
        .unwrap();
    let (status, _) = hub.request(req).await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "non-Bearer scheme must be 401"
    );

    // Well-formed but unknown token.
    let (status, _) = hub.get("/api/v1/inventory", Some("kstr_deadbeef")).await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "unknown token must be 401"
    );

    // Valid token works before revocation...
    let (status, _) = hub.get("/api/v1/inventory", Some(&token)).await;
    assert_eq!(status, StatusCode::OK, "valid token must be accepted");

    // ...and stops working immediately after revocation.
    revoke_node(&hub.pool, "edge-kharkiv-01").await.unwrap();
    let (status, _) = hub.get("/api/v1/inventory", Some(&token)).await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "revoked token must be 401"
    );

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn edge_token_cannot_spoof_events_for_another_node() {
    let hub = TestHub::start().await;
    let (_, alpha_token) = create_node(&hub.pool, "edge-alpha", "Alpha", NodeRole::Edge, None)
        .await
        .unwrap();
    create_node(&hub.pool, "edge-bravo", "Bravo", NodeRole::Edge, None)
        .await
        .unwrap();

    let fuel = item("FUEL-DSL-01", "Дизельне паливо", "L");
    let batch = unsigned_batch(
        "edge-bravo",
        vec![fuel.clone()],
        vec![event(&fuel, "10", StockReason::Resupply)],
    );

    let (status, body) = hub.push(&alpha_token, &batch).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "edge token must not push for another node"
    );
    assert!(as_text(&body).contains("edge-bravo"));

    // Nothing was written on behalf of the spoofed node.
    let inv = hub.inventory(&alpha_token, "").await;
    assert!(total_for(&inv, "FUEL-DSL-01").is_none());

    // A relay token, by contrast, is allowed to deliver batches for other nodes.
    let (_, relay_token) = create_node(
        &hub.pool,
        "relay-courier-01",
        "Courier",
        NodeRole::Relay,
        None,
    )
    .await
    .unwrap();
    let relayed = hub.push_ok(&relay_token, &batch).await;
    assert_eq!(relayed.node_id, "edge-bravo");
    assert_eq!(relayed.accepted_event_ids.len(), 1);

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn repeated_batches_are_idempotent_and_never_duplicate_balances() {
    let hub = TestHub::start().await;
    let (_, token) = create_node(&hub.pool, "edge-alpha", "Alpha", NodeRole::Edge, None)
        .await
        .unwrap();

    let tq = item("MED-TQ-01", "Турнікет CAT", "pcs");
    let batch = unsigned_batch(
        "edge-alpha",
        vec![tq.clone()],
        vec![
            event(&tq, "50", StockReason::Resupply),
            event(&tq, "-4", StockReason::Consumed),
        ],
    );

    let first = hub.push_ok(&token, &batch).await;
    assert_eq!(
        first.accepted_event_ids.len(),
        2,
        "first push must accept all"
    );
    assert!(first.duplicate_event_ids.is_empty());
    assert!(first.rejected_events.is_empty());

    // Re-send the exact same batch twice more (HTTP retry + Sneakernet replay).
    for attempt in 2..=3 {
        let again = hub.push_ok(&token, &batch).await;
        assert!(
            again.accepted_event_ids.is_empty(),
            "attempt {attempt} must accept nothing"
        );
        assert_eq!(
            again.duplicate_event_ids.len(),
            2,
            "attempt {attempt} must report both events as duplicates"
        );
    }

    let inv = hub.inventory(&token, "").await;
    let row = total_for(&inv, "MED-TQ-01").expect("SKU must be present");
    assert_eq!(
        row.total_balance,
        dec("46"),
        "balance must not be duplicated"
    );
    assert_eq!(row.by_node.len(), 1);
    assert_eq!(row.by_node[0].balance, dec("46"));

    // Exactly two rows ever reached the ledger.
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stock_events")
        .fetch_one(&hub.pool)
        .await
        .unwrap();
    assert_eq!(count, 2, "ON CONFLICT (event_id) DO NOTHING must hold");

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn offline_nodes_creating_the_same_sku_converge_canonically() {
    let hub = TestHub::start().await;
    let (_, kharkiv) = create_node(
        &hub.pool,
        "edge-kharkiv-01",
        "Kharkiv",
        NodeRole::Edge,
        None,
    )
    .await
    .unwrap();
    let (_, dnipro) = create_node(&hub.pool, "edge-dnipro-02", "Dnipro", NodeRole::Edge, None)
        .await
        .unwrap();

    // Both nodes invented the same SKU offline, with different local UUIDs.
    let tq_kharkiv = item("MED-TQ-01", "Турнікет CAT", "pcs");
    let tq_dnipro = item("med-tq-01", "Турнікет CAT (Дніпро)", "pcs");
    assert_ne!(tq_kharkiv.id, tq_dnipro.id);

    hub.push_ok(
        &kharkiv,
        &unsigned_batch(
            "edge-kharkiv-01",
            vec![tq_kharkiv.clone()],
            vec![
                event(&tq_kharkiv, "50", StockReason::Resupply),
                event(&tq_kharkiv, "-4", StockReason::Consumed),
            ],
        ),
    )
    .await;

    let second = hub
        .push_ok(
            &dnipro,
            &unsigned_batch(
                "edge-dnipro-02",
                vec![tq_dnipro.clone()],
                vec![
                    event(&tq_dnipro, "20", StockReason::Resupply),
                    event(&tq_dnipro, "-5", StockReason::Damaged),
                ],
            ),
        )
        .await;

    // The Hub answers with the canonical item, not the node's local guess.
    let canonical = second
        .canonical_items
        .iter()
        .find(|i| i.sku == "MED-TQ-01")
        .expect("canonical item must be returned");
    assert_eq!(
        canonical.id, tq_kharkiv.id,
        "first writer's UUID is canonical; the second node must adopt it"
    );

    // One catalog row, two node ledgers, exact convergence.
    let item_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM items")
        .fetch_one(&hub.pool)
        .await
        .unwrap();
    assert_eq!(item_rows, 1, "SKU collision must not fork the catalog");

    let inv = hub.inventory(&kharkiv, "").await;
    let row = total_for(&inv, "MED-TQ-01").expect("SKU must be present");
    assert_eq!(
        row.total_balance,
        dec("61"),
        "46 + 15 must converge exactly"
    );

    let mut by_node: Vec<_> = row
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

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn pull_cursor_follows_server_clock_and_tolerates_edge_skew() {
    let hub = TestHub::start().await;
    let (_, token) = create_node(&hub.pool, "edge-alpha", "Alpha", NodeRole::Edge, None)
        .await
        .unwrap();

    let fuel = item("FUEL-DSL-01", "Дизельне паливо", "L");
    let first = hub
        .push_ok(
            &token,
            &unsigned_batch(
                "edge-alpha",
                vec![fuel.clone()],
                vec![event(&fuel, "100", StockReason::Resupply)],
            ),
        )
        .await;

    // A full catalog pull sees it.
    let (status, body) = hub.get("/api/v1/sync/pull", Some(&token)).await;
    assert_eq!(status, StatusCode::OK);
    let full: PullResponse = decode(&body);
    assert_eq!(full.items.len(), 1);

    // An event stamped 72h in the past by a drifted Raspberry Pi clock is still
    // accepted, and must not drag the server-side cursor backwards.
    let mut skewed = event(&fuel, "-10", StockReason::Consumed);
    skewed.created_at = Utc::now() - ChronoDuration::hours(72);
    let batch_two = unsigned_batch(
        "edge-alpha",
        vec![item("MED-TQ-01", "Турнікет CAT", "pcs")],
        vec![skewed],
    );
    let second = hub.push_ok(&token, &batch_two).await;
    assert_eq!(
        second.accepted_event_ids.len(),
        1,
        "skewed event must be accepted"
    );
    assert!(
        second.server_time > first.server_time,
        "server cursor must advance monotonically regardless of edge clocks"
    );

    // Cursor from the first push returns both items; cursor from the second, only the new one.
    let (_, body) = hub
        .get(
            &format!("/api/v1/sync/pull?since={}", cursor(first.server_time)),
            Some(&token),
        )
        .await;
    let since_first: PullResponse = decode(&body);
    assert_eq!(since_first.items.len(), 2);

    let (_, body) = hub
        .get(
            &format!("/api/v1/sync/pull?since={}", cursor(second.server_time)),
            Some(&token),
        )
        .await;
    let since_second: PullResponse = decode(&body);
    assert_eq!(
        since_second.items.len(),
        1,
        "cursor must not replay old catalog"
    );
    assert_eq!(since_second.items[0].sku, "MED-TQ-01");

    // A cursor in the future returns nothing, and a malformed one is a 400.
    let future = cursor(Utc::now() + ChronoDuration::hours(1));
    let (_, body) = hub
        .get(&format!("/api/v1/sync/pull?since={future}"), Some(&token))
        .await;
    let empty: PullResponse = decode(&body);
    assert!(empty.items.is_empty());

    let (status, _) = hub
        .get("/api/v1/sync/pull?since=not-a-timestamp", Some(&token))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // A numeric UTC offset is equally valid, but `+` MUST be percent-encoded as
    // `%2B` — an unencoded `+` decodes to a space and is correctly rejected.
    let offset_form = first.server_time.to_rfc3339(); // ends in +00:00
    assert!(offset_form.contains('+'));
    let (status, body) = hub
        .get(
            &format!(
                "/api/v1/sync/pull?since={}",
                offset_form.replace('+', "%2B")
            ),
            Some(&token),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "encoded offset must work: {}",
        as_text(&body)
    );
    let encoded: PullResponse = decode(&body);
    assert_eq!(encoded.items.len(), 2);

    let (status, _) = hub
        .get(
            &format!("/api/v1/sync/pull?since={offset_form}"),
            Some(&token),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "an unencoded '+' is a client bug and must not be silently reinterpreted"
    );

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn inventory_aggregates_filters_and_flags_negative_nodes() {
    let hub = TestHub::start().await;
    let (_, alpha) = create_node(&hub.pool, "edge-alpha", "Alpha", NodeRole::Edge, None)
        .await
        .unwrap();
    let (_, bravo) = create_node(&hub.pool, "edge-bravo", "Bravo", NodeRole::Edge, None)
        .await
        .unwrap();

    let fuel = item("FUEL-DSL-01", "Дизельне паливо", "L");
    let tq = item("MED-TQ-01", "Турнікет CAT", "pcs");

    hub.push_ok(
        &alpha,
        &unsigned_batch(
            "edge-alpha",
            vec![fuel.clone(), tq.clone()],
            vec![
                event(&fuel, "100.5", StockReason::Resupply),
                event(&tq, "10", StockReason::Resupply),
            ],
        ),
    )
    .await;

    // Bravo drives its own ledger negative — legal in an emergency, but flagged.
    hub.push_ok(
        &bravo,
        &unsigned_batch(
            "edge-bravo",
            vec![fuel.clone()],
            vec![event(&fuel, "-8.25", StockReason::Consumed)],
        ),
    )
    .await;

    let all = hub.inventory(&alpha, "").await;
    assert_eq!(all.items.len(), 2, "both SKUs must be listed");

    let fuel_row = total_for(&all, "FUEL-DSL-01").unwrap();
    assert_eq!(
        fuel_row.total_balance,
        dec("92.25"),
        "exact decimal aggregation, no float drift"
    );
    assert!(
        fuel_row.has_negative_node,
        "a node below zero must raise has_negative_node"
    );

    let tq_row = total_for(&all, "MED-TQ-01").unwrap();
    assert!(!tq_row.has_negative_node);

    // SKU filter narrows the result set.
    let only_fuel = hub.inventory(&alpha, "sku=fuel-dsl-01").await;
    assert_eq!(only_fuel.items.len(), 1);
    assert_eq!(only_fuel.items[0].sku, "FUEL-DSL-01");

    // Node filter reports that node's share only.
    let only_bravo = hub.inventory(&alpha, "node_id=edge-bravo").await;
    let bravo_fuel = total_for(&only_bravo, "FUEL-DSL-01").unwrap();
    assert_eq!(bravo_fuel.total_balance, dec("-8.25"));
    assert_eq!(bravo_fuel.by_node.len(), 1);
    assert_eq!(bravo_fuel.by_node[0].node_id, "edge-bravo");

    // An invalid filter is rejected rather than silently ignored.
    let (status, _) = hub
        .get("/api/v1/inventory?sku=invalid%20sku%21", Some(&alpha))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn pinned_public_key_rejects_unsigned_tampered_and_foreign_batches() {
    let hub = TestHub::start().await;
    let (secret, public) = generate_ed25519_keypair();
    let (_, token) = create_node(
        &hub.pool,
        "edge-alpha",
        "Alpha",
        NodeRole::Edge,
        Some(&public),
    )
    .await
    .unwrap();

    let fuel = item("FUEL-DSL-01", "Дизельне паливо", "L");
    let events = vec![event(&fuel, "100", StockReason::Resupply)];
    let items = vec![fuel.clone()];

    // 1. Once a key is pinned, an unsigned batch is refused outright.
    let (status, body) = hub
        .push(
            &token,
            &unsigned_batch("edge-alpha", items.clone(), events.clone()),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "pinned node must not accept unsigned batches: {}",
        as_text(&body)
    );

    // 2. A correctly signed batch is accepted and reported as verified.
    let (pk, sig) = sign_push_body(&secret, "edge-alpha", &items, &events).unwrap();
    let signed = PushRequest {
        node_id: "edge-alpha".to_string(),
        items: items.clone(),
        events: events.clone(),
        public_key: Some(pk.clone()),
        signature: Some(sig.clone()),
    };
    let accepted = hub.push_ok(&token, &signed).await;
    assert!(accepted.signature_verified, "valid signature must verify");
    assert_eq!(accepted.accepted_event_ids.len(), 1);

    // 3. A tampered signature fails.
    let mut bad_sig = signed.clone();
    let flipped = if sig.starts_with('0') { '1' } else { '0' };
    bad_sig.signature = Some(format!("{flipped}{}", &sig[1..]));
    let (status, _) = hub.push(&token, &bad_sig).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "tampered signature must be 403"
    );

    // 4. A tampered payload under a valid signature fails (digest mismatch).
    let mut bad_payload = signed.clone();
    bad_payload.events[0].delta_qty = dec("999");
    bad_payload.events[0].event_id = Uuid::now_v7();
    let (status, _) = hub.push(&token, &bad_payload).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "tampered payload must be 403"
    );

    // 5. A batch signed by a different key is refused by key pinning.
    let (other_secret, _) = generate_ed25519_keypair();
    let mut foreign_events = events.clone();
    foreign_events[0].event_id = Uuid::now_v7();
    let (other_pk, other_sig) =
        sign_push_body(&other_secret, "edge-alpha", &items, &foreign_events).unwrap();
    let foreign = PushRequest {
        node_id: "edge-alpha".to_string(),
        items: items.clone(),
        events: foreign_events,
        public_key: Some(other_pk),
        signature: Some(other_sig),
    };
    let (status, _) = hub.push(&token, &foreign).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "foreign key must be 403");

    // Only the single legitimate event ever landed.
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stock_events")
        .fetch_one(&hub.pool)
        .await
        .unwrap();
    assert_eq!(count, 1, "rejected batches must not write to the ledger");

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn malformed_events_are_rejected_without_failing_the_whole_batch() {
    let hub = TestHub::start().await;
    let (_, token) = create_node(&hub.pool, "edge-alpha", "Alpha", NodeRole::Edge, None)
        .await
        .unwrap();

    let fuel = item("FUEL-DSL-01", "Дизельне паливо", "L");
    let good = event(&fuel, "100", StockReason::Resupply);

    // Wrong sign for the reason: RESUPPLY must be positive.
    let mut wrong_sign = event(&fuel, "-5", StockReason::Resupply);
    wrong_sign.sku = Some(fuel.sku.clone());

    // References a SKU the Hub has never seen and that is absent from items[].
    let ghost = item("GHOST-SKU-99", "Ghost", "pcs");
    let unknown_item = event(&ghost, "7", StockReason::Resupply);

    let batch = unsigned_batch(
        "edge-alpha",
        vec![fuel.clone()],
        vec![good.clone(), wrong_sign.clone(), unknown_item.clone()],
    );

    let response = hub.push_ok(&token, &batch).await;
    assert_eq!(
        response.accepted_event_ids,
        vec![good.event_id],
        "the valid event must still be ingested"
    );
    assert_eq!(response.rejected_events.len(), 2);

    let rejected_ids: Vec<Uuid> = response
        .rejected_events
        .iter()
        .map(|r| r.event_id)
        .collect();
    assert!(rejected_ids.contains(&wrong_sign.event_id));
    assert!(rejected_ids.contains(&unknown_item.event_id));

    let unknown_reason = response
        .rejected_events
        .iter()
        .find(|r| r.event_id == unknown_item.event_id)
        .unwrap();
    assert!(
        unknown_reason.reason.contains("UNKNOWN_ITEM"),
        "unexpected reason: {}",
        unknown_reason.reason
    );

    let inv = hub.inventory(&token, "").await;
    assert_eq!(
        total_for(&inv, "FUEL-DSL-01").unwrap().total_balance,
        dec("100")
    );
    assert!(total_for(&inv, "GHOST-SKU-99").is_none());

    hub.stop().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL: set KESTREL_TEST_DATABASE_URL and run with --include-ignored"]
async fn pushes_for_unregistered_or_revoked_target_nodes_are_refused() {
    let hub = TestHub::start().await;
    let (_, relay) = create_node(
        &hub.pool,
        "relay-courier-01",
        "Courier",
        NodeRole::Relay,
        None,
    )
    .await
    .unwrap();
    create_node(&hub.pool, "edge-bravo", "Bravo", NodeRole::Edge, None)
        .await
        .unwrap();

    let fuel = item("FUEL-DSL-01", "Дизельне паливо", "L");

    // A courier carrying a batch for a node that was never provisioned.
    let (status, body) = hub
        .push(
            &relay,
            &unsigned_batch(
                "edge-ghost-99",
                vec![fuel.clone()],
                vec![event(&fuel, "10", StockReason::Resupply)],
            ),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "unknown target node must be 404"
    );
    assert!(as_text(&body).contains("edge-ghost-99"));

    // A courier carrying a batch for a node whose credentials were revoked.
    revoke_node(&hub.pool, "edge-bravo").await.unwrap();
    let (status, _) = hub
        .push(
            &relay,
            &unsigned_batch(
                "edge-bravo",
                vec![fuel.clone()],
                vec![event(&fuel, "10", StockReason::Resupply)],
            ),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "revoked target node must be 403"
    );

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stock_events")
        .fetch_one(&hub.pool)
        .await
        .unwrap();
    assert_eq!(count, 0);

    hub.stop().await;
}
