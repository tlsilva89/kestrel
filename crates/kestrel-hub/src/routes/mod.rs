pub mod health;
pub mod inventory;
pub mod sync;

use axum::routing::{get, post};
use axum::Router;
use sqlx::PgPool;
use tower_http::compression::CompressionLayer;
use tower_http::decompression::RequestDecompressionLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::trace::TraceLayer;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
}

pub fn build_router(pool: PgPool, max_body_bytes: usize) -> Router {
    let state = AppState { pool };

    Router::new()
        .route("/health", get(health::health_check))
        .route("/api/v1/sync/push", post(sync::push_events))
        .route("/api/v1/sync/pull", get(sync::pull_catalog))
        .route("/api/v1/inventory", get(inventory::get_inventory))
        .layer(CompressionLayer::new())
        .layer(RequestDecompressionLayer::new())
        .layer(RequestBodyLimitLayer::new(max_body_bytes))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}
