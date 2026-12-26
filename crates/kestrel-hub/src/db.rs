use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use kestrel_core::{
    hash_bearer_token, normalize_and_validate_sku, validate_delta_qty, validate_ed25519_public_key,
    validate_node_id, validate_non_empty_text, verify_push_signature, InventoryItemDto,
    InventoryResponse, Item, NodeBalanceDto, NodeRole, PullResponse, PushRequest, PushResponse,
    RejectedEventDto, SignatureStatus,
};
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::Duration;
use tracing::warn;
use uuid::Uuid;

use crate::auth::generate_bearer_token;
use crate::error::HubError;

#[derive(Debug, Clone, Serialize)]
pub struct NodeRecord {
    pub node_id: String,
    pub name: String,
    pub role: NodeRole,
    pub public_key: Option<String>,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

pub async fn open_hub_pool(database_url: &str, max_connections: u32) -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(10))
        .connect(database_url)
        .await
        .context("failed to connect to PostgreSQL")?;

    sqlx::migrate!("../../migrations/hub")
        .run(&pool)
        .await
        .context("failed to run embedded PostgreSQL hub migrations")?;

    Ok(pool)
}

pub async fn create_node(
    pool: &PgPool,
    raw_node_id: &str,
    raw_name: &str,
    role: NodeRole,
    raw_public_key: Option<&str>,
) -> Result<(NodeRecord, String)> {
    let node_id = validate_node_id(raw_node_id)?;
    let name = validate_non_empty_text("name", raw_name, 128)?;
    let public_key = match raw_public_key {
        Some(pk) if !pk.trim().is_empty() => Some(validate_ed25519_public_key(pk)?),
        _ => None,
    };
    let raw_token = generate_bearer_token();
    let token_hash = hash_bearer_token(&raw_token);

    let row = sqlx::query(
        "INSERT INTO nodes (node_id, name, role, token_hash, public_key)
         VALUES ($1, $2, $3, $4, $5)
         RETURNING node_id, name, role, public_key, last_seen_at, revoked_at, created_at",
    )
    .bind(&node_id)
    .bind(&name)
    .bind(role.as_str())
    .bind(&token_hash)
    .bind(&public_key)
    .fetch_one(pool)
    .await
    .map_err(|e| match e {
        sqlx::Error::Database(db_err) if db_err.is_unique_violation() => {
            anyhow::anyhow!("node '{node_id}' already exists")
        }
        other => other.into(),
    })?;

    Ok((row_to_node_record(&row)?, raw_token))
}

pub async fn set_node_public_key(
    pool: &PgPool,
    raw_node_id: &str,
    raw_public_key: &str,
) -> Result<String> {
    let node_id = validate_node_id(raw_node_id)?;
    let public_key = validate_ed25519_public_key(raw_public_key)?;

    let res = sqlx::query("UPDATE nodes SET public_key = $1 WHERE node_id = $2")
        .bind(&public_key)
        .bind(&node_id)
        .execute(pool)
        .await?;

    if res.rows_affected() == 0 {
        bail!("node '{node_id}' not found");
    }

    Ok(public_key)
}

pub async fn get_node_public_key(pool: &PgPool, raw_node_id: &str) -> Result<Option<String>> {
    let node_id = validate_node_id(raw_node_id)?;
    let row = sqlx::query("SELECT public_key FROM nodes WHERE node_id = $1")
        .bind(&node_id)
        .fetch_optional(pool)
        .await?;
    Ok(row.and_then(|r| r.get::<Option<String>, _>("public_key")))
}

pub async fn list_nodes(pool: &PgPool) -> Result<Vec<NodeRecord>> {
    let rows = sqlx::query(
        "SELECT node_id, name, role, public_key, last_seen_at, revoked_at, created_at
         FROM nodes
         ORDER BY created_at ASC, node_id ASC",
    )
    .fetch_all(pool)
    .await?;

    rows.iter().map(row_to_node_record).collect()
}

pub async fn rotate_node_token(pool: &PgPool, raw_node_id: &str) -> Result<String> {
    let node_id = validate_node_id(raw_node_id)?;
    let raw_token = generate_bearer_token();
    let token_hash = hash_bearer_token(&raw_token);

    let res = sqlx::query("UPDATE nodes SET token_hash = $1, revoked_at = NULL WHERE node_id = $2")
        .bind(&token_hash)
        .bind(&node_id)
        .execute(pool)
        .await?;

    if res.rows_affected() == 0 {
        bail!("node '{node_id}' not found");
    }

    Ok(raw_token)
}

pub async fn revoke_node(pool: &PgPool, raw_node_id: &str) -> Result<()> {
    let node_id = validate_node_id(raw_node_id)?;
    let res = sqlx::query("UPDATE nodes SET revoked_at = NOW() WHERE node_id = $1")
        .bind(&node_id)
        .execute(pool)
        .await?;

    if res.rows_affected() == 0 {
        bail!("node '{node_id}' not found");
    }

    Ok(())
}

fn row_to_node_record(row: &sqlx::postgres::PgRow) -> Result<NodeRecord> {
    let role_str: String = row.get("role");
    Ok(NodeRecord {
        node_id: row.get("node_id"),
        name: row.get("name"),
        role: NodeRole::from_str(&role_str)?,
        public_key: row.get("public_key"),
        last_seen_at: row.get("last_seen_at"),
        revoked_at: row.get("revoked_at"),
        created_at: row.get("created_at"),
    })
}

/// Idempotently ingests a batch of events (and optional catalog items) inside a single PostgreSQL TX.
/// Resolves offline-created items canonically by SKU so FK constraints never deadlock.
/// When `preverified_signature` is Some(true), skips re-checking PushRequest Ed25519 signature
/// (used after verifying a Sneakernet ExportEnvelope signature directly).
pub async fn ingest_push_batch(
    pool: &PgPool,
    payload: &PushRequest,
    preverified_signature: Option<bool>,
) -> std::result::Result<PushResponse, HubError> {
    let node_id = validate_node_id(&payload.node_id)?;

    let mut tx = pool.begin().await?;

    // Verify target node exists, is active, and fetch any pinned Ed25519 public key
    let node_row = sqlx::query("SELECT revoked_at, public_key FROM nodes WHERE node_id = $1")
        .bind(&node_id)
        .fetch_optional(&mut *tx)
        .await?;

    let pinned_public_key: Option<String> = match node_row {
        None => {
            return Err(HubError::NotFound(format!(
                "target node_id '{node_id}' is not registered in Hub"
            )));
        }
        Some(row) => {
            let revoked: Option<DateTime<Utc>> = row.get("revoked_at");
            if revoked.is_some() {
                return Err(HubError::Forbidden(format!(
                    "target node_id '{node_id}' has been revoked"
                )));
            }
            row.get("public_key")
        }
    };

    let signature_verified = match preverified_signature {
        Some(verified) => verified,
        None => {
            let status = verify_push_signature(
                &node_id,
                &payload.items,
                &payload.events,
                payload.public_key.as_deref(),
                payload.signature.as_deref(),
                pinned_public_key.as_deref(),
            )
            .map_err(|e| HubError::Forbidden(format!("Ed25519 verification failed: {e}")))?;
            matches!(status, SignatureStatus::Verified { .. })
        }
    };

    // 1. Canonical SKU upsert for all items included in payload
    let mut sku_by_local_item_id: HashMap<Uuid, String> = HashMap::new();
    let mut canonical_by_sku: HashMap<String, Item> = HashMap::new();
    let mut canonical_items: Vec<Item> = Vec::new();

    for item in &payload.items {
        let sku = normalize_and_validate_sku(&item.sku)?;
        let name = validate_non_empty_text("name", &item.name, 256)?;
        let unit = validate_non_empty_text("unit", &item.unit, 32)?;

        sku_by_local_item_id.insert(item.id, sku.clone());

        sqlx::query(
            "INSERT INTO items (id, sku, name, unit, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, NOW())
             ON CONFLICT (sku) DO NOTHING",
        )
        .bind(item.id)
        .bind(&sku)
        .bind(&name)
        .bind(&unit)
        .bind(item.created_at)
        .execute(&mut *tx)
        .await?;

        let row = sqlx::query("SELECT id, sku, name, unit, created_at FROM items WHERE sku = $1")
            .bind(&sku)
            .fetch_one(&mut *tx)
            .await?;

        let canonical = Item {
            id: row.get("id"),
            sku: row.get("sku"),
            name: row.get("name"),
            unit: row.get("unit"),
            created_at: row.get("created_at"),
        };

        canonical_by_sku.entry(sku).or_insert_with(|| {
            canonical_items.push(canonical.clone());
            canonical
        });
    }

    // 2. Idempotent event insertion (`ON CONFLICT (event_id) DO NOTHING`)
    let mut accepted_event_ids: Vec<Uuid> = Vec::new();
    let mut duplicate_event_ids: Vec<Uuid> = Vec::new();
    let mut rejected_events: Vec<RejectedEventDto> = Vec::new();
    let now = Utc::now();

    for ev in &payload.events {
        let validated_qty = match validate_delta_qty(ev.delta_qty, ev.reason) {
            Ok(q) => q,
            Err(err) => {
                rejected_events.push(RejectedEventDto {
                    event_id: ev.event_id,
                    reason: err.to_string(),
                });
                continue;
            }
        };

        // Resolve canonical item_id: prefer SKU (immune to offline UUID divergence), fallback to item_id
        let maybe_sku = match &ev.sku {
            Some(s) => match normalize_and_validate_sku(s) {
                Ok(norm) => Some(norm),
                Err(err) => {
                    rejected_events.push(RejectedEventDto {
                        event_id: ev.event_id,
                        reason: err.to_string(),
                    });
                    continue;
                }
            },
            None => sku_by_local_item_id.get(&ev.item_id).cloned(),
        };

        let canonical_item_id: Option<Uuid> = if let Some(ref sku) = maybe_sku {
            if let Some(cached) = canonical_by_sku.get(sku) {
                Some(cached.id)
            } else {
                let id_opt: Option<Uuid> =
                    sqlx::query_scalar("SELECT id FROM items WHERE sku = $1")
                        .bind(sku)
                        .fetch_optional(&mut *tx)
                        .await?;
                id_opt
            }
        } else {
            sqlx::query_scalar("SELECT id FROM items WHERE id = $1")
                .bind(ev.item_id)
                .fetch_optional(&mut *tx)
                .await?
        };

        let Some(resolved_item_id) = canonical_item_id else {
            rejected_events.push(RejectedEventDto {
                event_id: ev.event_id,
                reason: "UNKNOWN_ITEM: item_id/sku does not exist in Hub catalog".to_string(),
            });
            continue;
        };

        if (now - ev.created_at).num_hours().abs() > 24 {
            warn!(
                node_id = %node_id,
                event_id = %ev.event_id,
                event_created_at = %ev.created_at,
                hub_now = %now,
                "detected >24h clock skew on incoming edge event (accepted safely)"
            );
        }

        let inserted: Option<Uuid> = sqlx::query_scalar(
            "INSERT INTO stock_events (event_id, node_id, item_id, delta_qty, reason, note, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (event_id) DO NOTHING
             RETURNING event_id",
        )
        .bind(ev.event_id)
        .bind(&node_id)
        .bind(resolved_item_id)
        .bind(validated_qty)
        .bind(ev.reason.as_str())
        .bind(&ev.note)
        .bind(ev.created_at)
        .fetch_optional(&mut *tx)
        .await?;

        if inserted.is_some() {
            accepted_event_ids.push(ev.event_id);
        } else {
            duplicate_event_ids.push(ev.event_id);
        }
    }

    sqlx::query("UPDATE nodes SET last_seen_at = NOW() WHERE node_id = $1")
        .bind(&node_id)
        .execute(&mut *tx)
        .await?;

    let server_time: DateTime<Utc> = sqlx::query_scalar("SELECT NOW()")
        .fetch_one(&mut *tx)
        .await?;

    tx.commit().await?;

    Ok(PushResponse {
        node_id,
        server_time,
        accepted_event_ids,
        duplicate_event_ids,
        rejected_events,
        canonical_items,
        signature_verified,
    })
}

pub async fn pull_items_since(
    pool: &PgPool,
    since: Option<DateTime<Utc>>,
) -> std::result::Result<PullResponse, HubError> {
    let server_time: DateTime<Utc> = sqlx::query_scalar("SELECT NOW()").fetch_one(pool).await?;

    let rows = if let Some(ts) = since {
        sqlx::query(
            "SELECT id, sku, name, unit, created_at
             FROM items
             WHERE updated_at >= $1
             ORDER BY updated_at ASC, sku ASC",
        )
        .bind(ts)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query(
            "SELECT id, sku, name, unit, created_at
             FROM items
             ORDER BY sku ASC",
        )
        .fetch_all(pool)
        .await?
    };

    let items = rows
        .into_iter()
        .map(|r| Item {
            id: r.get("id"),
            sku: r.get("sku"),
            name: r.get("name"),
            unit: r.get("unit"),
            created_at: r.get("created_at"),
        })
        .collect();

    Ok(PullResponse { server_time, items })
}

pub async fn query_inventory(
    pool: &PgPool,
    sku_filter: Option<&str>,
    node_filter: Option<&str>,
) -> std::result::Result<InventoryResponse, HubError> {
    let normalized_sku = match sku_filter {
        Some(s) if !s.trim().is_empty() => Some(normalize_and_validate_sku(s)?),
        _ => None,
    };
    let clean_node = match node_filter {
        Some(n) if !n.trim().is_empty() => Some(validate_node_id(n)?),
        _ => None,
    };

    let rows = sqlx::query(
        "SELECT
            i.id AS item_id,
            i.sku,
            i.name,
            i.unit,
            e.node_id,
            COALESCE(SUM(e.delta_qty), 0::NUMERIC(18, 4)) AS node_balance,
            MAX(e.created_at) AS last_event_at
         FROM items i
         LEFT JOIN stock_events e
           ON e.item_id = i.id
          AND ($2::TEXT IS NULL OR e.node_id = $2)
         WHERE ($1::TEXT IS NULL OR i.sku = $1)
         GROUP BY i.id, i.sku, i.name, i.unit, e.node_id
         ORDER BY i.sku ASC, e.node_id ASC",
    )
    .bind(&normalized_sku)
    .bind(&clean_node)
    .fetch_all(pool)
    .await?;

    let mut grouped: BTreeMap<String, InventoryItemDto> = BTreeMap::new();

    for row in rows {
        let sku: String = row.get("sku");
        let item_id: Uuid = row.get("item_id");
        let name: String = row.get("name");
        let unit: String = row.get("unit");
        let node_id: Option<String> = row.get("node_id");
        let node_balance: Decimal = row.get::<Decimal, _>("node_balance").normalize();
        let last_event_at: Option<DateTime<Utc>> = row.get("last_event_at");

        let entry = grouped
            .entry(sku.clone())
            .or_insert_with(|| InventoryItemDto {
                item_id,
                sku,
                name,
                unit,
                total_balance: Decimal::ZERO,
                has_negative_node: false,
                by_node: Vec::new(),
            });

        if let Some(nid) = node_id {
            entry.total_balance = (entry.total_balance + node_balance).normalize();
            if node_balance.is_sign_negative() && !node_balance.is_zero() {
                entry.has_negative_node = true;
            }
            entry.by_node.push(NodeBalanceDto {
                node_id: nid,
                balance: node_balance,
                last_event_at,
            });
        }
    }

    Ok(InventoryResponse {
        generated_at: Utc::now(),
        items: grouped.into_values().collect(),
    })
}
