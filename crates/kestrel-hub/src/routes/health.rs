use axum::extract::State;
use axum::Json;
use chrono::Utc;
use kestrel_core::HealthResponse;
use std::time::Duration;

use crate::error::HubError;
use crate::routes::AppState;

pub async fn health_check(
    State(state): State<AppState>,
) -> Result<Json<HealthResponse>, HubError> {
    let ping = tokio::time::timeout(
        Duration::from_secs(2),
        sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&state.pool),
    )
    .await;

    match ping {
        Ok(Ok(1)) => Ok(Json(HealthResponse {
            status: "ok".to_string(),
            database: "connected".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            server_time: Utc::now(),
        })),
        Ok(Ok(_)) | Ok(Err(_)) | Err(_) => Err(HubError::ServiceUnavailable(
            "database health check failed".to_string(),
        )),
    }
}
