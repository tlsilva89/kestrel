use axum::extract::{Query, State};
use axum::Json;
use kestrel_core::InventoryResponse;
use serde::Deserialize;

use crate::auth::AuthenticatedNode;
use crate::db::query_inventory;
use crate::error::HubError;
use crate::routes::AppState;

#[derive(Debug, Deserialize)]
pub struct InventoryQuery {
    pub sku: Option<String>,
    pub node_id: Option<String>,
}

pub async fn get_inventory(
    _auth: AuthenticatedNode,
    State(state): State<AppState>,
    Query(query): Query<InventoryQuery>,
) -> Result<Json<InventoryResponse>, HubError> {
    let response = query_inventory(
        &state.pool,
        query.sku.as_deref(),
        query.node_id.as_deref(),
    )
    .await?;
    Ok(Json(response))
}
