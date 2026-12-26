use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use kestrel_core::sneakernet::constant_time_hex_eq;
use kestrel_core::{hash_bearer_token, NodeRole};
use rand::rngs::OsRng;
use rand::RngCore;
use sqlx::Row;
use std::str::FromStr;

use crate::error::HubError;
use crate::routes::AppState;

#[derive(Debug, Clone)]
pub struct AuthenticatedNode {
    pub node_id: String,
    pub name: String,
    pub role: NodeRole,
}

/// Generates a high-entropy 256-bit CSPRNG bearer token prefixed with `kstr_`.
pub fn generate_bearer_token() -> String {
    let mut bytes = [0u8; 32];
    OsRng.fill_bytes(&mut bytes);
    format!("kstr_{}", hex::encode(bytes))
}

impl FromRequestParts<AppState> for AuthenticatedNode {
    type Rejection = HubError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let auth_header = parts
            .headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| HubError::Unauthorized("missing Authorization header".to_string()))?;

        let raw_token = auth_header
            .strip_prefix("Bearer ")
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                HubError::Unauthorized("Authorization header must be 'Bearer <token>'".to_string())
            })?;

        let computed_hash = hash_bearer_token(raw_token);

        let row = sqlx::query(
            "SELECT node_id, name, role, token_hash
             FROM nodes
             WHERE token_hash = $1 AND revoked_at IS NULL",
        )
        .bind(&computed_hash)
        .fetch_optional(&state.pool)
        .await?
        .ok_or_else(|| HubError::Unauthorized("invalid or revoked bearer token".to_string()))?;

        let stored_hash: String = row.get("token_hash");
        if !constant_time_hex_eq(&stored_hash, &computed_hash) {
            return Err(HubError::Unauthorized("invalid bearer token".to_string()));
        }

        let role_raw: String = row.get("role");
        let role = NodeRole::from_str(&role_raw)
            .map_err(|_| HubError::Internal(anyhow::anyhow!("invalid node role '{role_raw}'")))?;

        Ok(Self {
            node_id: row.get("node_id"),
            name: row.get("name"),
            role,
        })
    }
}
