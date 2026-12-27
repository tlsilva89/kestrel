use anyhow::{Context, Result};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use kestrel_core::{parse_and_validate_qty, StockReason};
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::SqlitePool;
use std::net::SocketAddr;
use std::str::FromStr;
use tokio::net::TcpListener;
use tracing::info;

use crate::db::{
    add_item, build_signed_export_envelope, ensure_node_keypair, get_balances, get_config,
    get_history, record_stock_move, require_node_id, CONFIG_LAST_PULL_SERVER_TIME,
    CONFIG_LAST_PUSH_AT,
};

/// Folder, inside the embedded bundle, that holds every static asset.
/// Kept in step with the `/assets/{*path}` route and with `index.html`.
const ASSETS_DIR: &str = "assets";

#[derive(RustEmbed)]
#[folder = "ui/"]
struct UiAssets;

#[derive(Clone)]
pub struct EdgeUiState {
    pub pool: SqlitePool,
}

#[derive(Debug, Serialize)]
pub struct EdgeStatusResponse {
    pub node_id: String,
    pub ed25519_public_key: String,
    pub total_items: usize,
    pub negative_items: usize,
    pub pending_events: i64,
    pub last_push_at: Option<String>,
    pub last_pull_server_time: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct BalanceQuery {
    pub sku: Option<String>,
    pub only_negative: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct HistoryQuery {
    pub sku: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct CreateItemRequest {
    pub sku: String,
    pub name: String,
    pub unit: String,
}

#[derive(Debug, Deserialize)]
pub struct RecordMoveRequest {
    pub sku: String,
    pub qty: String,
    pub reason: String,
    pub note: Option<String>,
    #[serde(default)]
    pub no_negative: bool,
}

pub fn build_edge_ui_router(pool: SqlitePool) -> Router {
    let state = EdgeUiState { pool };
    Router::new()
        .route("/", get(serve_index))
        .route("/assets/{*path}", get(serve_asset))
        .route("/api/edge/status", get(api_status))
        .route("/api/edge/balances", get(api_balances))
        .route("/api/edge/history", get(api_history))
        .route("/api/edge/items", post(api_create_item))
        .route("/api/edge/move", post(api_record_move))
        .route("/api/edge/export", get(api_export_sneakernet))
        .with_state(state)
}

pub async fn serve_edge_ui(pool: SqlitePool, bind_addr: SocketAddr) -> Result<()> {
    let app = build_edge_ui_router(pool);
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind embedded edge UI on {bind_addr}"))?;
    info!(bind_addr = %bind_addr, "embedded offline edge Web UI listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("embedded edge Web UI server exited with error")?;
    Ok(())
}

async fn serve_index() -> Response {
    serve_embedded_file("index.html")
}

/// Serves a file from the embedded `ui/assets/` tree.
///
/// The URL namespace mirrors the folder layout one-to-one -- `/assets/js/api.js`
/// is `ui/assets/js/api.js` -- so the path a browser requests is the path a
/// maintainer edits.
///
/// Any segment that could climb out of the bundle is rejected outright. In
/// release builds `rust-embed` resolves against a compiled-in map and a stray
/// `..` simply misses, but in debug builds it reads from disk, where it would
/// not. The guard keeps both builds behaving identically.
async fn serve_asset(AxumPath(path): AxumPath<String>) -> Response {
    let clean = path.trim_start_matches('/');

    if clean
        .split(['/', '\\'])
        .any(|segment| segment == ".." || segment == ".")
    {
        return (StatusCode::NOT_FOUND, "asset not found").into_response();
    }

    serve_embedded_file(&format!("{ASSETS_DIR}/{clean}"))
}

fn serve_embedded_file(path: &str) -> Response {
    match UiAssets::get(path) {
        Some(content) => {
            let mime = mime_guess::from_path(path).first_or_octet_stream();
            let mut resp = Response::new(axum::body::Body::from(content.data.into_owned()));
            if let Ok(ct) = HeaderValue::from_str(mime.as_ref()) {
                resp.headers_mut().insert(header::CONTENT_TYPE, ct);
            }
            resp
        }
        None => (StatusCode::NOT_FOUND, "asset not found").into_response(),
    }
}

async fn api_status(State(state): State<EdgeUiState>) -> Response {
    let res: Result<EdgeStatusResponse> = async {
        let node_id = require_node_id(&state.pool).await?;
        let (_, public_key) = ensure_node_keypair(&state.pool).await?;
        let balances = get_balances(&state.pool, None, false).await?;
        let total_items = balances.len();
        let negative_items = balances.iter().filter(|b| b.is_negative).count();
        let pending_events: i64 = balances.iter().map(|b| b.unsynced_events).sum();
        let last_push_at = get_config(&state.pool, CONFIG_LAST_PUSH_AT).await?;
        let last_pull_server_time = get_config(&state.pool, CONFIG_LAST_PULL_SERVER_TIME).await?;

        Ok(EdgeStatusResponse {
            node_id,
            ed25519_public_key: public_key,
            total_items,
            negative_items,
            pending_events,
            last_push_at,
            last_pull_server_time,
        })
    }
    .await;

    match res {
        Ok(status) => Json(status).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

async fn api_balances(
    State(state): State<EdgeUiState>,
    Query(query): Query<BalanceQuery>,
) -> Response {
    match get_balances(
        &state.pool,
        query.sku.as_deref(),
        query.only_negative.unwrap_or(false),
    )
    .await
    {
        Ok(rows) => Json(rows).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_history(
    State(state): State<EdgeUiState>,
    Query(query): Query<HistoryQuery>,
) -> Response {
    let limit = query.limit.unwrap_or(50).clamp(1, 500);
    match get_history(&state.pool, query.sku.as_deref(), limit).await {
        Ok(rows) => Json(rows).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_create_item(
    State(state): State<EdgeUiState>,
    Json(req): Json<CreateItemRequest>,
) -> Response {
    match add_item(&state.pool, &req.sku, &req.name, &req.unit).await {
        Ok(item) => (StatusCode::CREATED, Json(item)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_record_move(
    State(state): State<EdgeUiState>,
    Json(req): Json<RecordMoveRequest>,
) -> Response {
    let res = async {
        let reason = StockReason::from_str(&req.reason)?;
        let qty = parse_and_validate_qty(&req.qty, reason)?;
        record_stock_move(
            &state.pool,
            &req.sku,
            qty,
            reason,
            req.note.as_deref(),
            req.no_negative,
        )
        .await
    }
    .await;

    match res {
        Ok((event, new_balance)) => (
            StatusCode::CREATED,
            Json(json!({
                "event": event,
                "new_balance": new_balance.to_string(),
                "is_negative": new_balance.is_sign_negative() && !new_balance.is_zero()
            })),
        )
            .into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn api_export_sneakernet(State(state): State<EdgeUiState>) -> Response {
    match build_signed_export_envelope(&state.pool).await {
        Ok(envelope) => match serde_json::to_vec_pretty(&envelope) {
            Ok(bytes) => {
                let filename = format!("{}.batch.json", envelope.node_id);
                let mut resp = Response::new(axum::body::Body::from(bytes));
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                if let Ok(cd) =
                    HeaderValue::from_str(&format!("attachment; filename=\"{filename}\""))
                {
                    resp.headers_mut().insert(header::CONTENT_DISPOSITION, cd);
                }
                resp
            }
            Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err.into()),
        },
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

fn api_error(status: StatusCode, err: anyhow::Error) -> Response {
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{init_node, open_edge_pool};
    use kestrel_core::{ExportEnvelope, SignatureStatus};
    use tempfile::tempdir;

    #[tokio::test]
    async fn embedded_ui_and_api_work_completely_offline() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("ui-edge.db");
        let pool = open_edge_pool(&db_path, true).await.unwrap();
        let (_, pk) = init_node(&pool, "edge-lviv-ui").await.unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = build_edge_ui_router(pool);

        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });

        let client = reqwest::Client::new();
        let base = format!("http://{addr}");

        // 1. Embedded HTML and CSS/JS assets load without internet
        let html = client
            .get(&base)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(html.contains("KESTREL EDGE"));
        assert!(
            html.contains(r#"<script type="module" src="/assets/js/main.js">"#),
            "index.html must boot the ES module entry point"
        );

        // The UI is an ES module graph: if any one module 404s, the browser
        // silently renders an empty panel and only the console says why. Assert
        // every file the graph imports is actually embedded and served, with a
        // content type the browser will accept for a module import.
        for (path, expected_mime) in [
            ("css/styles.css", "text/css"),
            ("js/main.js", "javascript"),
            ("js/api.js", "javascript"),
            ("js/dom.js", "javascript"),
            ("js/i18n.js", "javascript"),
            ("js/render.js", "javascript"),
        ] {
            let resp = client
                .get(format!("{base}/assets/{path}"))
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "embedded asset {path} must be served"
            );
            let content_type = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            assert!(
                content_type.contains(expected_mime),
                "{path} served as '{content_type}', expected to contain '{expected_mime}'"
            );
        }

        // A path that escapes the embedded tree must 404, not leak the filesystem.
        // The percent-encoded form matters most: a literal `../` is normalized
        // away by the HTTP client, so only the encoded one actually reaches the
        // handler with `..` intact and proves the guard is not a no-op.
        for escape in [
            "../../../etc/passwd",
            "%2e%2e%2f%2e%2e%2f%2e%2e%2fetc%2fpasswd",
            "js/%2e%2e%2f%2e%2e%2findex.html",
        ] {
            let resp = client
                .get(format!("{base}/assets/{escape}"))
                .send()
                .await
                .unwrap();
            assert_ne!(
                resp.status(),
                StatusCode::OK,
                "asset serving must never resolve outside the embedded bundle: {escape}"
            );
        }

        // 2. Add Ukrainian item & record move via local LAN API
        let add_resp = client
            .post(format!("{base}/api/edge/items"))
            .json(&json!({
                "sku": "MED-IFAK-01",
                "name": "Аптечка IFAK Gen 2",
                "unit": "unit"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(add_resp.status(), StatusCode::CREATED);

        let move_resp = client
            .post(format!("{base}/api/edge/move"))
            .json(&json!({
                "sku": "MED-IFAK-01",
                "qty": "25",
                "reason": "RESUPPLY",
                "note": "Львівський хаб"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(move_resp.status(), StatusCode::CREATED);

        // 3. Status endpoint reports pending event + Ed25519 key
        let status: serde_json::Value = client
            .get(format!("{base}/api/edge/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status["node_id"], "edge-lviv-ui");
        assert_eq!(status["ed25519_public_key"], pk);
        assert_eq!(status["pending_events"], 1);

        // 4. One-click Sneakernet export is signed with Ed25519 and verifies cleanly
        let envelope: ExportEnvelope = client
            .get(format!("{base}/api/edge/export"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        envelope.verify().unwrap();
        assert_eq!(
            envelope.verify_signature(Some(&pk)).unwrap(),
            SignatureStatus::Verified { public_key: pk }
        );

        server.abort();
    }
}
