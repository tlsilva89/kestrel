use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Utc};
use kestrel_core::{
    calculate_balance, generate_ed25519_keypair, new_uuid_v7, normalize_and_validate_sku,
    public_key_from_secret_hex, validate_delta_qty, validate_node_id, validate_non_empty_text,
    BalanceSummary, ExportEnvelope, Item, PushEventDto, StockEvent, StockReason,
};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqlitePool};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;
use uuid::Uuid;

pub const CONFIG_NODE_ID: &str = "node_id";
pub const CONFIG_INITIALIZED_AT: &str = "initialized_at";
pub const CONFIG_LAST_PULL_SERVER_TIME: &str = "last_pull_server_time";
pub const CONFIG_LAST_PUSH_AT: &str = "last_push_at";
pub const CONFIG_ED25519_SECRET_KEY: &str = "ed25519_secret_key";
pub const CONFIG_ED25519_PUBLIC_KEY: &str = "ed25519_public_key";

#[derive(Debug, Clone, Serialize)]
pub struct HistoryRow {
    pub event_id: Uuid,
    pub sku: String,
    pub item_name: String,
    pub unit: String,
    pub delta_qty: Decimal,
    pub reason: StockReason,
    pub note: Option<String>,
    pub created_at: DateTime<Utc>,
    pub synced: bool,
    pub synced_at: Option<DateTime<Utc>>,
}

/// Converts a SQLite REAL into an exact Decimal rounded to 4 decimal places,
/// eliminating IEEE 754 binary artifacts while preserving full PDF schema compatibility.
fn real_to_decimal(v: f64) -> Result<Decimal> {
    if !v.is_finite() {
        bail!("corrupted non-finite delta_qty in SQLite");
    }
    let formatted = format!("{v:.4}");
    Ok(Decimal::from_str(&formatted)?.normalize())
}

fn decimal_to_real(d: Decimal) -> Result<f64> {
    d.normalize()
        .to_f64()
        .ok_or_else(|| anyhow!("failed to represent decimal {d} as f64"))
}

/// Opens the local SQLite database with full crash-safety PRAGMAs and runs embedded migrations.
pub async fn open_edge_pool(db_path: &Path, create_if_missing: bool) -> Result<SqlitePool> {
    if create_if_missing {
        if let Some(parent) = db_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create directory {}", parent.display()))?;
        }
    } else if !db_path.exists() {
        bail!(
            "database '{}' does not exist; run `kestrel init --node-id <id> --db {}` first",
            db_path.display(),
            db_path.display()
        );
    }

    let opts = SqliteConnectOptions::new()
        .filename(db_path)
        .create_if_missing(create_if_missing)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5))
        .pragma("temp_store", "MEMORY");

    let pool = SqlitePoolOptions::new()
        .max_connections(4)
        .connect_with(opts)
        .await
        .with_context(|| format!("failed to open SQLite database {}", db_path.display()))?;

    sqlx::migrate!("../../migrations/edge")
        .run(&pool)
        .await
        .context("failed to run embedded edge SQLite migrations")?;

    Ok(pool)
}

pub async fn init_node(pool: &SqlitePool, raw_node_id: &str) -> Result<(String, String)> {
    let node_id = validate_node_id(raw_node_id)?;

    if let Some(existing) = get_config(pool, CONFIG_NODE_ID).await? {
        if existing != node_id {
            bail!(
                "database is already initialized for node_id '{existing}'; refusing to overwrite with '{node_id}'"
            );
        }
        let (_, pub_key) = ensure_node_keypair(pool).await?;
        return Ok((existing, pub_key));
    }

    let now = Utc::now().to_rfc3339();
    let (secret_hex, public_hex) = generate_ed25519_keypair();
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO node_config (key, value) VALUES (?, ?)")
        .bind(CONFIG_NODE_ID)
        .bind(&node_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO node_config (key, value) VALUES (?, ?)")
        .bind(CONFIG_INITIALIZED_AT)
        .bind(&now)
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO node_config (key, value) VALUES (?, ?)")
        .bind(CONFIG_ED25519_SECRET_KEY)
        .bind(&secret_hex)
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO node_config (key, value) VALUES (?, ?)")
        .bind(CONFIG_ED25519_PUBLIC_KEY)
        .bind(&public_hex)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    Ok((node_id, public_hex))
}

/// Ensures the edge node has an Ed25519 keypair (auto-migrates older v1.0 DBs seamlessly).
pub async fn ensure_node_keypair(pool: &SqlitePool) -> Result<(String, String)> {
    if let Some(secret) = get_config(pool, CONFIG_ED25519_SECRET_KEY).await? {
        let public = match get_config(pool, CONFIG_ED25519_PUBLIC_KEY).await? {
            Some(pk) => pk,
            None => {
                let derived = public_key_from_secret_hex(&secret)?;
                set_config(pool, CONFIG_ED25519_PUBLIC_KEY, &derived).await?;
                derived
            }
        };
        return Ok((secret, public));
    }

    let (secret_hex, public_hex) = generate_ed25519_keypair();
    set_config(pool, CONFIG_ED25519_SECRET_KEY, &secret_hex).await?;
    set_config(pool, CONFIG_ED25519_PUBLIC_KEY, &public_hex).await?;
    Ok((secret_hex, public_hex))
}

/// Builds a cryptographically signed Sneakernet ExportEnvelope for all unsynced events.
pub async fn build_signed_export_envelope(pool: &SqlitePool) -> Result<ExportEnvelope> {
    let (node_id, items, events) = fetch_unsynced_batch(pool, None).await?;
    let (secret_hex, _) = ensure_node_keypair(pool).await?;
    let mut envelope = ExportEnvelope::new(node_id, items, events);
    envelope.sign(&secret_hex)?;
    Ok(envelope)
}

pub async fn get_config(pool: &SqlitePool, key: &str) -> Result<Option<String>> {
    let row = sqlx::query("SELECT value FROM node_config WHERE key = ?")
        .bind(key)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|r| r.get::<String, _>("value")))
}

pub async fn set_config(pool: &SqlitePool, key: &str, value: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO node_config (key, value) VALUES (?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(key)
    .bind(value)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn require_node_id(pool: &SqlitePool) -> Result<String> {
    get_config(pool, CONFIG_NODE_ID).await?.ok_or_else(|| {
        anyhow!("edge database is not initialized; run `kestrel init --node-id <id>` first")
    })
}

pub async fn add_item(
    pool: &SqlitePool,
    raw_sku: &str,
    raw_name: &str,
    raw_unit: &str,
) -> Result<Item> {
    let _ = require_node_id(pool).await?;
    let sku = normalize_and_validate_sku(raw_sku)?;
    let name = validate_non_empty_text("name", raw_name, 256)?;
    let unit = validate_non_empty_text("unit", raw_unit, 32)?;

    let item = Item {
        id: new_uuid_v7(),
        sku,
        name,
        unit,
        created_at: Utc::now(),
    };

    let res =
        sqlx::query("INSERT INTO items (id, sku, name, unit, created_at) VALUES (?, ?, ?, ?, ?)")
            .bind(item.id.to_string())
            .bind(&item.sku)
            .bind(&item.name)
            .bind(&item.unit)
            .bind(item.created_at.to_rfc3339())
            .execute(pool)
            .await;

    match res {
        Ok(_) => Ok(item),
        Err(sqlx::Error::Database(db_err)) if db_err.is_unique_violation() => {
            bail!(
                "item with SKU '{}' already exists in the local catalog",
                item.sku
            )
        }
        Err(err) => Err(err.into()),
    }
}

pub async fn upsert_items_from_hub(pool: &SqlitePool, items: &[Item]) -> Result<usize> {
    if items.is_empty() {
        return Ok(0);
    }

    let mut tx = pool.begin().await?;
    let mut upserted = 0usize;

    for item in items {
        let sku = normalize_and_validate_sku(&item.sku)?;
        let existing = sqlx::query("SELECT id FROM items WHERE sku = ?")
            .bind(&sku)
            .fetch_optional(&mut *tx)
            .await?;

        if existing.is_some() {
            // Preserve local item_id so existing local stock_events FK references never break;
            // Hub resolves canonically by SKU on push.
            sqlx::query("UPDATE items SET name = ?, unit = ? WHERE sku = ?")
                .bind(&item.name)
                .bind(&item.unit)
                .bind(&sku)
                .execute(&mut *tx)
                .await?;
        } else {
            sqlx::query(
                "INSERT INTO items (id, sku, name, unit, created_at) VALUES (?, ?, ?, ?, ?)
                 ON CONFLICT(id) DO UPDATE SET name = excluded.name, unit = excluded.unit",
            )
            .bind(item.id.to_string())
            .bind(&sku)
            .bind(&item.name)
            .bind(&item.unit)
            .bind(item.created_at.to_rfc3339())
            .execute(&mut *tx)
            .await?;
        }
        upserted += 1;
    }

    tx.commit().await?;
    Ok(upserted)
}

pub async fn list_items(pool: &SqlitePool, search: Option<&str>) -> Result<Vec<Item>> {
    let rows = if let Some(q) = search.filter(|s| !s.trim().is_empty()) {
        let pattern = format!("%{}%", q.trim());
        sqlx::query(
            "SELECT id, sku, name, unit, created_at
             FROM items
             WHERE sku LIKE ? OR name LIKE ?
             ORDER BY sku ASC",
        )
        .bind(&pattern)
        .bind(&pattern)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query("SELECT id, sku, name, unit, created_at FROM items ORDER BY sku ASC")
            .fetch_all(pool)
            .await?
    };

    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        items.push(Item {
            id: Uuid::parse_str(&row.get::<String, _>("id"))?,
            sku: row.get("sku"),
            name: row.get("name"),
            unit: row.get("unit"),
            created_at: DateTime::parse_from_rfc3339(&row.get::<String, _>("created_at"))?
                .with_timezone(&Utc),
        });
    }
    Ok(items)
}

pub async fn record_stock_move(
    pool: &SqlitePool,
    raw_sku: &str,
    delta_qty: Decimal,
    reason: StockReason,
    note: Option<&str>,
    no_negative: bool,
) -> Result<(StockEvent, Decimal)> {
    let node_id = require_node_id(pool).await?;
    let sku = normalize_and_validate_sku(raw_sku)?;
    let validated_qty = validate_delta_qty(delta_qty, reason)?;
    let clean_note = match note {
        Some(n) if !n.trim().is_empty() => Some(validate_non_empty_text("note", n, 512)?),
        _ => None,
    };

    let mut tx = pool.begin().await?;

    let item_row = sqlx::query("SELECT id FROM items WHERE sku = ?")
        .bind(&sku)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            anyhow!("SKU '{sku}' not found in local catalog; run `kestrel item add` first")
        })?;
    let item_id = Uuid::parse_str(&item_row.get::<String, _>("id"))?;

    let existing_deltas = sqlx::query("SELECT delta_qty FROM stock_events WHERE item_id = ?")
        .bind(item_id.to_string())
        .fetch_all(&mut *tx)
        .await?;

    let mut parsed_deltas = Vec::with_capacity(existing_deltas.len() + 1);
    for row in existing_deltas {
        parsed_deltas.push(real_to_decimal(row.get::<f64, _>("delta_qty"))?);
    }
    parsed_deltas.push(validated_qty);
    let new_balance = calculate_balance(parsed_deltas)?;

    if no_negative && new_balance.is_sign_negative() && !new_balance.is_zero() {
        bail!(
            "operation blocked by --no-negative: SKU '{sku}' would drop to negative balance ({new_balance})"
        );
    }

    let event = StockEvent {
        event_id: new_uuid_v7(),
        node_id,
        item_id,
        sku: Some(sku),
        delta_qty: validated_qty,
        reason,
        note: clean_note,
        created_at: Utc::now(),
    };

    sqlx::query(
        "INSERT INTO stock_events (event_id, node_id, item_id, delta_qty, reason, note, created_at, synced)
         VALUES (?, ?, ?, ?, ?, ?, ?, 0)",
    )
    .bind(event.event_id.to_string())
    .bind(&event.node_id)
    .bind(event.item_id.to_string())
    .bind(decimal_to_real(event.delta_qty)?)
    .bind(event.reason.as_str())
    .bind(&event.note)
    .bind(event.created_at.to_rfc3339())
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok((event, new_balance))
}

pub async fn get_balances(
    pool: &SqlitePool,
    sku_filter: Option<&str>,
    only_negative: bool,
) -> Result<Vec<BalanceSummary>> {
    let items = if let Some(raw_sku) = sku_filter {
        let sku = normalize_and_validate_sku(raw_sku)?;
        let row = sqlx::query("SELECT id, sku, name, unit, created_at FROM items WHERE sku = ?")
            .bind(&sku)
            .fetch_optional(pool)
            .await?;
        match row {
            Some(r) => vec![Item {
                id: Uuid::parse_str(&r.get::<String, _>("id"))?,
                sku: r.get("sku"),
                name: r.get("name"),
                unit: r.get("unit"),
                created_at: DateTime::parse_from_rfc3339(&r.get::<String, _>("created_at"))?
                    .with_timezone(&Utc),
            }],
            None => Vec::new(),
        }
    } else {
        list_items(pool, None).await?
    };

    if items.is_empty() {
        return Ok(Vec::new());
    }

    let event_rows = sqlx::query("SELECT item_id, delta_qty, synced FROM stock_events")
        .fetch_all(pool)
        .await?;

    let mut deltas_by_item: HashMap<Uuid, Vec<Decimal>> = HashMap::new();
    let mut unsynced_by_item: HashMap<Uuid, i64> = HashMap::new();

    for row in event_rows {
        let item_id = Uuid::parse_str(&row.get::<String, _>("item_id"))?;
        let delta = real_to_decimal(row.get::<f64, _>("delta_qty"))?;
        let synced: i64 = row.get("synced");
        deltas_by_item.entry(item_id).or_default().push(delta);
        if synced == 0 {
            *unsynced_by_item.entry(item_id).or_insert(0) += 1;
        }
    }

    let mut summaries = Vec::with_capacity(items.len());
    for item in items {
        let deltas = deltas_by_item.remove(&item.id).unwrap_or_default();
        let balance = calculate_balance(deltas)?;
        let is_negative = balance.is_sign_negative() && !balance.is_zero();
        if only_negative && !is_negative {
            continue;
        }
        summaries.push(BalanceSummary {
            item_id: item.id,
            sku: item.sku,
            name: item.name,
            unit: item.unit,
            balance,
            unsynced_events: unsynced_by_item.get(&item.id).copied().unwrap_or(0),
            is_negative,
        });
    }

    Ok(summaries)
}

pub async fn get_history(
    pool: &SqlitePool,
    sku_filter: Option<&str>,
    limit: i64,
) -> Result<Vec<HistoryRow>> {
    let rows = if let Some(raw_sku) = sku_filter {
        let sku = normalize_and_validate_sku(raw_sku)?;
        sqlx::query(
            "SELECT e.event_id, i.sku, i.name, i.unit, e.delta_qty, e.reason, e.note,
                    e.created_at, e.synced, e.synced_at
             FROM stock_events e
             JOIN items i ON i.id = e.item_id
             WHERE i.sku = ?
             ORDER BY e.created_at DESC, e.event_id DESC
             LIMIT ?",
        )
        .bind(sku)
        .bind(limit)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query(
            "SELECT e.event_id, i.sku, i.name, i.unit, e.delta_qty, e.reason, e.note,
                    e.created_at, e.synced, e.synced_at
             FROM stock_events e
             JOIN items i ON i.id = e.item_id
             ORDER BY e.created_at DESC, e.event_id DESC
             LIMIT ?",
        )
        .bind(limit)
        .fetch_all(pool)
        .await?
    };

    let mut history = Vec::with_capacity(rows.len());
    for row in rows {
        let synced_at = match row.get::<Option<String>, _>("synced_at") {
            Some(ts) => Some(DateTime::parse_from_rfc3339(&ts)?.with_timezone(&Utc)),
            None => None,
        };
        history.push(HistoryRow {
            event_id: Uuid::parse_str(&row.get::<String, _>("event_id"))?,
            sku: row.get("sku"),
            item_name: row.get("name"),
            unit: row.get("unit"),
            delta_qty: real_to_decimal(row.get::<f64, _>("delta_qty"))?,
            reason: StockReason::from_str(&row.get::<String, _>("reason"))?,
            note: row.get("note"),
            created_at: DateTime::parse_from_rfc3339(&row.get::<String, _>("created_at"))?
                .with_timezone(&Utc),
            synced: row.get::<i64, _>("synced") == 1,
            synced_at,
        });
    }
    Ok(history)
}

/// Fetches unsynced events in chronological order along with all referenced catalog items.
pub async fn fetch_unsynced_batch(
    pool: &SqlitePool,
    limit: Option<i64>,
) -> Result<(String, Vec<Item>, Vec<PushEventDto>)> {
    let node_id = require_node_id(pool).await?;

    let rows = if let Some(lim) = limit {
        sqlx::query(
            "SELECT e.event_id, e.item_id, e.delta_qty, e.reason, e.note, e.created_at,
                    i.sku, i.name, i.unit, i.created_at AS item_created_at
             FROM stock_events e
             JOIN items i ON i.id = e.item_id
             WHERE e.synced = 0
             ORDER BY e.created_at ASC, e.event_id ASC
             LIMIT ?",
        )
        .bind(lim)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query(
            "SELECT e.event_id, e.item_id, e.delta_qty, e.reason, e.note, e.created_at,
                    i.sku, i.name, i.unit, i.created_at AS item_created_at
             FROM stock_events e
             JOIN items i ON i.id = e.item_id
             WHERE e.synced = 0
             ORDER BY e.created_at ASC, e.event_id ASC",
        )
        .fetch_all(pool)
        .await?
    };

    let mut items_map: BTreeMap<String, Item> = BTreeMap::new();
    let mut events = Vec::with_capacity(rows.len());

    for row in rows {
        let item_id = Uuid::parse_str(&row.get::<String, _>("item_id"))?;
        let sku: String = row.get("sku");

        items_map.entry(sku.clone()).or_insert_with(|| Item {
            id: item_id,
            sku: sku.clone(),
            name: row.get("name"),
            unit: row.get("unit"),
            created_at: DateTime::parse_from_rfc3339(&row.get::<String, _>("item_created_at"))
                .expect("valid RFC3339 item_created_at")
                .with_timezone(&Utc),
        });

        events.push(PushEventDto {
            event_id: Uuid::parse_str(&row.get::<String, _>("event_id"))?,
            item_id,
            sku: Some(sku),
            delta_qty: real_to_decimal(row.get::<f64, _>("delta_qty"))?,
            reason: StockReason::from_str(&row.get::<String, _>("reason"))?,
            note: row.get("note"),
            created_at: DateTime::parse_from_rfc3339(&row.get::<String, _>("created_at"))?
                .with_timezone(&Utc),
        });
    }

    let items: Vec<Item> = items_map.into_values().collect();
    Ok((node_id, items, events))
}

/// Marks explicitly acknowledged event_ids as synced = 1 inside one atomic SQLite transaction.
pub async fn mark_events_synced(pool: &SqlitePool, event_ids: &[Uuid]) -> Result<u64> {
    if event_ids.is_empty() {
        return Ok(0);
    }

    let now = Utc::now().to_rfc3339();
    let mut tx = pool.begin().await?;
    let mut updated = 0u64;

    for id in event_ids {
        let res = sqlx::query(
            "UPDATE stock_events SET synced = 1, synced_at = ? WHERE event_id = ? AND synced = 0",
        )
        .bind(&now)
        .bind(id.to_string())
        .execute(&mut *tx)
        .await?;
        updated += res.rows_affected();
    }

    tx.commit().await?;
    Ok(updated)
}

pub async fn run_wal_checkpoint(pool: &SqlitePool) -> Result<()> {
    sqlx::query("PRAGMA wal_checkpoint(PASSIVE);")
        .execute(pool)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::atomic::write_atomic;
    use kestrel_core::{ExportEnvelope, ReceiptEnvelope};
    use tempfile::tempdir;

    #[tokio::test]
    async fn full_offline_lifecycle_with_ukrainian_text_and_sneakernet() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("edge-kharkiv.db");

        let pool = open_edge_pool(&db_path, true).await.unwrap();

        // Verify WAL mode is active
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode;")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(mode.to_ascii_lowercase(), "wal");

        // Init node (idempotent for same id, generates Ed25519 keypair, rejects different id)
        let (id1, pk1) = init_node(&pool, "edge-kharkiv-01").await.unwrap();
        let (id2, pk2) = init_node(&pool, "edge-kharkiv-01").await.unwrap();
        assert_eq!(id1, "edge-kharkiv-01");
        assert_eq!(id2, "edge-kharkiv-01");
        assert_eq!(pk1, pk2);
        assert_eq!(pk1.len(), 64);
        assert!(init_node(&pool, "edge-other").await.is_err());

        // Add items with Cyrillic names
        add_item(&pool, "med-tq-01", "Турнікет CAT Gen 7", "unit")
            .await
            .unwrap();
        add_item(&pool, "fuel-dsl-01", "Дизельне паливо", "L")
            .await
            .unwrap();

        // Fractional fuel moves testing exact decimal math (0.1 + 0.2 - 0.3 == 0)
        record_stock_move(
            &pool,
            "fuel-dsl-01",
            Decimal::from_str("0.1").unwrap(),
            StockReason::Resupply,
            Some("Каністра 1"),
            false,
        )
        .await
        .unwrap();
        record_stock_move(
            &pool,
            "fuel-dsl-01",
            Decimal::from_str("0.2").unwrap(),
            StockReason::Resupply,
            Some("Каністра 2"),
            false,
        )
        .await
        .unwrap();
        let (_, fuel_bal) = record_stock_move(
            &pool,
            "fuel-dsl-01",
            Decimal::from_str("-0.3").unwrap(),
            StockReason::Consumed,
            Some("Генератор"),
            false,
        )
        .await
        .unwrap();
        assert_eq!(fuel_bal, Decimal::ZERO);

        // Medical stock moves + --no-negative guard
        record_stock_move(
            &pool,
            "MED-TQ-01",
            Decimal::from(10),
            StockReason::Resupply,
            None,
            false,
        )
        .await
        .unwrap();
        assert!(record_stock_move(
            &pool,
            "MED-TQ-01",
            Decimal::from(-15),
            StockReason::Consumed,
            None,
            true
        )
        .await
        .is_err());
        let (ev_out, med_bal) = record_stock_move(
            &pool,
            "MED-TQ-01",
            Decimal::from(-12),
            StockReason::Consumed,
            Some("Екстрена видача"),
            false,
        )
        .await
        .unwrap();
        assert_eq!(med_bal, Decimal::from(-2));

        // Balance summary check
        let balances = get_balances(&pool, Some("MED-TQ-01"), false).await.unwrap();
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].balance, Decimal::from(-2));
        assert!(balances[0].is_negative);
        assert_eq!(balances[0].unsynced_events, 2);

        // Export signed Sneakernet batch (MUST keep synced = 0!)
        let export_path = dir.path().join("batch.json");
        let envelope = build_signed_export_envelope(&pool).await.unwrap();
        assert_eq!(envelope.node_id, "edge-kharkiv-01");
        assert_eq!(envelope.items.len(), 2);
        assert_eq!(envelope.events.len(), 5);
        assert!(envelope.signature.is_some());
        write_atomic(&export_path, &serde_json::to_vec_pretty(&envelope).unwrap()).unwrap();

        let loaded: ExportEnvelope =
            serde_json::from_slice(&std::fs::read(&export_path).unwrap()).unwrap();
        loaded.verify().unwrap();
        loaded.verify_signature(Some(&pk1)).unwrap();

        // Still unsynced until ACK!
        let (node_id, _, still_unsynced) = fetch_unsynced_batch(&pool, None).await.unwrap();
        assert_eq!(still_unsynced.len(), 5);

        // Simulate receipt ACK for one event
        let receipt = ReceiptEnvelope::new(node_id, Utc::now(), vec![ev_out.event_id]);
        receipt.verify().unwrap();
        let marked = mark_events_synced(&pool, &receipt.acknowledged_event_ids)
            .await
            .unwrap();
        assert_eq!(marked, 1);

        let (_, _, remaining) = fetch_unsynced_batch(&pool, None).await.unwrap();
        assert_eq!(remaining.len(), 4);
    }
}
