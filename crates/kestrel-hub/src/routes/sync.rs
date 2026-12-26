use axum::extract::{Query, State};
use axum::Json;
use chrono::{DateTime, Utc};
use kestrel_core::{NodeRole, PullResponse, PushRequest, PushResponse};
use serde::Deserialize;

use crate::auth::AuthenticatedNode;
use crate::db::{ingest_push_batch, pull_items_since};
use crate::error::HubError;
use crate::routes::AppState;

#[derive(Debug, Deserialize)]
pub struct PullQuery {
    pub since: Option<String>,
}

pub async fn push_events(
    auth: AuthenticatedNode,
    State(state): State<AppState>,
    Json(payload): Json<PushRequest>,
) -> Result<Json<PushResponse>, HubError> {
    // Anti-spoofing: standard edge nodes may only push events for their own node_id.
    // Authorized relay nodes may push Sneakernet batches on behalf of other registered nodes.
    if auth.role == NodeRole::Edge && auth.node_id != payload.node_id {
        return Err(HubError::Forbidden(format!(
            "edge token for '{}' is not allowed to push events for '{}'",
            auth.node_id, payload.node_id
        )));
    }

    // Relay tokens uploading unsigned Sneakernet chunks may push on behalf of a pinned node
    // ONLY if the batch was already verified or if the target node does not enforce HTTP push signing;
    // direct edge pushes always enforce pinned Ed25519 signatures.
    let preverified = if auth.role == NodeRole::Relay && payload.signature.is_none() {
        Some(false)
    } else {
        None
    };

    let response = ingest_push_batch(&state.pool, &payload, preverified).await?;
    Ok(Json(response))
}

pub async fn pull_catalog(
    auth: AuthenticatedNode,
    State(state): State<AppState>,
    Query(query): Query<PullQuery>,
) -> Result<Json<PullResponse>, HubError> {
    let since = match query
        .since
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            let parsed = DateTime::parse_from_rfc3339(raw)
                .map_err(|e| {
                    HubError::BadRequest(format!("invalid ISO-8601 'since' parameter: {e}"))
                })?
                .with_timezone(&Utc);
            Some(parsed)
        }
        None => None,
    };

    let _ = sqlx::query("UPDATE nodes SET last_seen_at = NOW() WHERE node_id = $1")
        .bind(&auth.node_id)
        .execute(&state.pool)
        .await;

    let response = pull_items_since(&state.pool, since).await?;
    Ok(Json(response))
}
