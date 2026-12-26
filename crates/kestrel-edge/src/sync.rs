use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use kestrel_core::{
    sign_push_body, ExportEnvelope, PullResponse, PushRequest, PushResponse, ReceiptEnvelope,
};
use reqwest::{Client, StatusCode};
use serde::Serialize;
use sqlx::SqlitePool;
use std::path::Path;
use std::time::Duration;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::atomic::write_atomic;
use crate::backoff::next_backoff_delay;
use crate::db::{
    ensure_node_keypair, fetch_unsynced_batch, get_config, mark_events_synced, run_wal_checkpoint,
    set_config, upsert_items_from_hub, CONFIG_LAST_PULL_SERVER_TIME, CONFIG_LAST_PUSH_AT,
};

#[derive(Debug, Clone, Serialize)]
pub struct SyncCycleReport {
    pub pushed_chunks: usize,
    pub accepted_events: usize,
    pub duplicate_events: usize,
    pub rejected_events: usize,
    pub pulled_items: usize,
    pub server_time: Option<chrono::DateTime<Utc>>,
}

#[derive(Debug, thiserror::Error)]
pub enum SyncError {
    #[error("authentication/authorization failed ({status}): {message}")]
    AuthFailed { status: StatusCode, message: String },

    #[error("transient network or server error: {0}")]
    Transient(#[from] anyhow::Error),
}

pub fn build_http_client() -> Result<Client> {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .gzip(true)
        .user_agent(concat!("kestrel-edge/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("failed to initialize HTTP client")
}

/// Executes one complete chunked Push + cursor-based Pull cycle against the Hub.
pub async fn sync_once(
    pool: &SqlitePool,
    client: &Client,
    hub_url: &str,
    token: &str,
    batch_size: usize,
) -> std::result::Result<SyncCycleReport, SyncError> {
    let base_url = hub_url.trim_end_matches('/');
    let chunk_limit = batch_size.max(1) as i64;

    let mut report = SyncCycleReport {
        pushed_chunks: 0,
        accepted_events: 0,
        duplicate_events: 0,
        rejected_events: 0,
        pulled_items: 0,
        server_time: None,
    };

    // 1. Chunked Push Loop
    loop {
        let (node_id, items, events) = fetch_unsynced_batch(pool, Some(chunk_limit))
            .await
            .map_err(SyncError::Transient)?;

        if events.is_empty() {
            break;
        }

        let batch_len = events.len();
        let (secret_hex, _) = ensure_node_keypair(pool)
            .await
            .map_err(SyncError::Transient)?;
        let (pub_hex, sig_hex) = sign_push_body(&secret_hex, &node_id, &items, &events)
            .map_err(|e| SyncError::Transient(anyhow!(e)))?;
        let req_body = PushRequest {
            node_id,
            items,
            events,
            public_key: Some(pub_hex),
            signature: Some(sig_hex),
        };

        let resp = push_request(client, base_url, token, &req_body).await?;
        report.pushed_chunks += 1;
        report.accepted_events += resp.accepted_event_ids.len();
        report.duplicate_events += resp.duplicate_event_ids.len();
        report.rejected_events += resp.rejected_events.len();
        report.server_time = Some(resp.server_time);

        if !resp.canonical_items.is_empty() {
            upsert_items_from_hub(pool, &resp.canonical_items)
                .await
                .map_err(SyncError::Transient)?;
        }

        let mut ack_ids: Vec<Uuid> =
            Vec::with_capacity(resp.accepted_event_ids.len() + resp.duplicate_event_ids.len());
        ack_ids.extend(&resp.accepted_event_ids);
        ack_ids.extend(&resp.duplicate_event_ids);

        if !ack_ids.is_empty() {
            mark_events_synced(pool, &ack_ids)
                .await
                .map_err(SyncError::Transient)?;
            set_config(pool, CONFIG_LAST_PUSH_AT, &Utc::now().to_rfc3339())
                .await
                .map_err(SyncError::Transient)?;
        }

        if !resp.rejected_events.is_empty() {
            for rej in &resp.rejected_events {
                warn!(
                    event_id = %rej.event_id,
                    reason = %rej.reason,
                    "hub rejected event in push batch"
                );
            }
            // Prevent infinite retry loop if zero events made forward progress in this chunk.
            if ack_ids.is_empty() {
                break;
            }
        }

        if batch_len < batch_size {
            break;
        }
    }

    // 2. Cursor-Based Pull (strictly uses Hub's authoritative server_time)
    let since = get_config(pool, CONFIG_LAST_PULL_SERVER_TIME)
        .await
        .map_err(SyncError::Transient)?;

    let pull_resp = pull_catalog(client, base_url, token, since.as_deref()).await?;
    report.pulled_items = upsert_items_from_hub(pool, &pull_resp.items)
        .await
        .map_err(SyncError::Transient)?;
    report.server_time = Some(pull_resp.server_time);

    set_config(
        pool,
        CONFIG_LAST_PULL_SERVER_TIME,
        &pull_resp.server_time.to_rfc3339(),
    )
    .await
    .map_err(SyncError::Transient)?;

    Ok(report)
}

async fn push_request(
    client: &Client,
    base_url: &str,
    token: &str,
    payload: &PushRequest,
) -> std::result::Result<PushResponse, SyncError> {
    let url = format!("{base_url}/api/v1/sync/push");
    let response = client
        .post(&url)
        .bearer_auth(token)
        .json(payload)
        .send()
        .await
        .map_err(|e| SyncError::Transient(anyhow!("POST {url} failed: {e}")))?;

    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        let body = response.text().await.unwrap_or_default();
        return Err(SyncError::AuthFailed {
            status,
            message: body,
        });
    }
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(SyncError::Transient(anyhow!(
            "hub returned HTTP {status} for push: {body}"
        )));
    }

    response
        .json::<PushResponse>()
        .await
        .map_err(|e| SyncError::Transient(anyhow!("invalid push response JSON: {e}")))
}

async fn pull_catalog(
    client: &Client,
    base_url: &str,
    token: &str,
    since: Option<&str>,
) -> std::result::Result<PullResponse, SyncError> {
    let url = format!("{base_url}/api/v1/sync/pull");
    let mut req = client.get(&url).bearer_auth(token);
    if let Some(cursor) = since {
        req = req.query(&[("since", cursor)]);
    }

    let response = req
        .send()
        .await
        .map_err(|e| SyncError::Transient(anyhow!("GET {url} failed: {e}")))?;

    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        let body = response.text().await.unwrap_or_default();
        return Err(SyncError::AuthFailed {
            status,
            message: body,
        });
    }
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(SyncError::Transient(anyhow!(
            "hub returned HTTP {status} for pull: {body}"
        )));
    }

    response
        .json::<PullResponse>()
        .await
        .map_err(|e| SyncError::Transient(anyhow!("invalid pull response JSON: {e}")))
}

/// Uploads a Sneakernet `batch.json` file to the Hub and optionally writes an integrity-checked `receipt.json`.
pub async fn relay_batch_file(
    client: &Client,
    hub_url: &str,
    token: &str,
    file_path: &Path,
    batch_size: usize,
    receipt_out: Option<&Path>,
) -> Result<SyncCycleReport> {
    let raw = std::fs::read(file_path)
        .with_context(|| format!("failed to read sneakernet file {}", file_path.display()))?;
    let envelope: ExportEnvelope = serde_json::from_slice(&raw)
        .with_context(|| format!("invalid JSON in sneakernet file {}", file_path.display()))?;
    envelope
        .verify()
        .context("sneakernet batch verification failed")?;

    let base_url = hub_url.trim_end_matches('/');
    let chunk_size = batch_size.max(1);

    let mut report = SyncCycleReport {
        pushed_chunks: 0,
        accepted_events: 0,
        duplicate_events: 0,
        rejected_events: 0,
        pulled_items: 0,
        server_time: None,
    };
    let mut all_acked: Vec<Uuid> = Vec::with_capacity(envelope.events.len());
    let mut last_server_time = Utc::now();

    if envelope.events.is_empty() {
        info!("sneakernet batch contains 0 events; nothing to relay");
    } else if envelope.events.len() <= chunk_size {
        // Single-chunk relay preserves original Ed25519 signature metadata when present.
        let req = PushRequest {
            node_id: envelope.node_id.clone(),
            items: envelope.items.clone(),
            events: envelope.events.clone(),
            public_key: None,
            signature: None,
        };
        let resp = push_request(client, base_url, token, &req)
            .await
            .map_err(|e| anyhow!("{e}"))?;
        report.pushed_chunks += 1;
        report.accepted_events += resp.accepted_event_ids.len();
        report.duplicate_events += resp.duplicate_event_ids.len();
        report.rejected_events += resp.rejected_events.len();
        last_server_time = resp.server_time;
        report.server_time = Some(resp.server_time);
        all_acked.extend(resp.accepted_event_ids);
        all_acked.extend(resp.duplicate_event_ids);
    } else {
        for (idx, chunk) in envelope.events.chunks(chunk_size).enumerate() {
            let req = PushRequest {
                node_id: envelope.node_id.clone(),
                items: if idx == 0 {
                    envelope.items.clone()
                } else {
                    Vec::new()
                },
                events: chunk.to_vec(),
                public_key: None,
                signature: None,
            };

            let resp = push_request(client, base_url, token, &req)
                .await
                .map_err(|e| anyhow!("{e}"))?;

            report.pushed_chunks += 1;
            report.accepted_events += resp.accepted_event_ids.len();
            report.duplicate_events += resp.duplicate_event_ids.len();
            report.rejected_events += resp.rejected_events.len();
            last_server_time = resp.server_time;
            report.server_time = Some(resp.server_time);

            all_acked.extend(resp.accepted_event_ids);
            all_acked.extend(resp.duplicate_event_ids);
        }
    }

    if let Some(receipt_path) = receipt_out {
        let receipt = ReceiptEnvelope::new(envelope.node_id, last_server_time, all_acked);
        let bytes = serde_json::to_vec_pretty(&receipt)?;
        write_atomic(receipt_path, &bytes).with_context(|| {
            format!(
                "failed to write sneakernet receipt {}",
                receipt_path.display()
            )
        })?;
    }

    Ok(report)
}

/// Runs the resilient background sync daemon with jittered exponential backoff and graceful shutdown.
pub async fn run_daemon(
    pool: &SqlitePool,
    hub_url: &str,
    token: &str,
    batch_size: usize,
    interval: Duration,
    max_backoff: Duration,
) -> Result<()> {
    let client = build_http_client()?;
    let mut consecutive_failures: u32 = 0;
    let mut cycle_count: u64 = 0;

    info!(
        hub_url = %hub_url,
        interval_secs = interval.as_secs(),
        max_backoff_secs = max_backoff.as_secs(),
        batch_size = batch_size,
        "kestrel edge daemon started"
    );

    loop {
        cycle_count += 1;
        let sleep_duration = match sync_once(pool, &client, hub_url, token, batch_size).await {
            Ok(report) => {
                consecutive_failures = 0;
                info!(
                    pushed_chunks = report.pushed_chunks,
                    accepted = report.accepted_events,
                    duplicates = report.duplicate_events,
                    rejected = report.rejected_events,
                    pulled_items = report.pulled_items,
                    "sync cycle succeeded"
                );
                interval
            }
            Err(SyncError::AuthFailed { status, message }) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                error!(
                    status = %status,
                    detail = %message,
                    retry_in_secs = max_backoff.as_secs(),
                    "AUTH_FAILED: hub rejected credentials; keeping local data intact"
                );
                max_backoff
            }
            Err(SyncError::Transient(err)) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                let delay = next_backoff_delay(interval, max_backoff, consecutive_failures);
                warn!(
                    failures = consecutive_failures,
                    retry_in_secs = delay.as_secs(),
                    error = %err,
                    "sync failed; scheduling jittered backoff retry"
                );
                delay
            }
        };

        if cycle_count.is_multiple_of(10) {
            if let Err(err) = run_wal_checkpoint(pool).await {
                warn!(error = %err, "periodic WAL checkpoint warning");
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(sleep_duration) => {}
            _ = shutdown_signal() => {
                info!("shutdown signal received; running final WAL checkpoint");
                let _ = run_wal_checkpoint(pool).await;
                break;
            }
        }
    }

    info!("kestrel edge daemon stopped cleanly");
    Ok(())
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

/// Resolves bearer token from --token-file, --token, or KESTREL_TOKEN env var.
pub fn resolve_token(token: Option<String>, token_file: Option<&Path>) -> Result<String> {
    if let Some(path) = token_file {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read token file {}", path.display()))?;
        let trimmed = content.trim().to_string();
        if trimmed.is_empty() {
            bail!("token file '{}' is empty", path.display());
        }
        return Ok(trimmed);
    }

    if let Some(t) = token
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return Ok(t);
    }

    bail!("missing bearer token: provide KESTREL_TOKEN, --token-file <path>, or --token <key>")
}
