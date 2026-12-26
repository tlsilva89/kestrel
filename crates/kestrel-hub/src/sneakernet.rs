//! Sneakernet (physical USB transport) ingestion for the Hub.
//!
//! This is the server half of the air-gapped flow: `kestrel export` writes a
//! signed [`ExportEnvelope`] onto a USB stick, a courier carries it to the Hub,
//! `kestrel-hub import` ingests it here, and the resulting [`ReceiptEnvelope`]
//! travels back so the originating node can safely mark its events as synced.
//!
//! It deliberately mirrors `POST /api/v1/sync/push`: the very same
//! [`ingest_push_batch`] transaction, so idempotency and canonical SKU
//! resolution behave identically whether a batch arrived over HTTP or on foot.

use kestrel_core::{ExportEnvelope, PushRequest, PushResponse, ReceiptEnvelope, SignatureStatus};
use sqlx::PgPool;

use crate::db::{get_node_public_key, ingest_push_batch};
use crate::error::HubError;

/// Verifies a Sneakernet batch end-to-end and ingests it idempotently.
///
/// Verification order matters: the SHA-256 envelope digest is checked first (it
/// detects a truncated or corrupted USB write), then the Ed25519 signature
/// against the node's pinned public key (it detects a forged or altered batch).
/// Only then does the batch reach the database.
pub async fn import_envelope(
    pool: &PgPool,
    envelope: ExportEnvelope,
) -> Result<PushResponse, HubError> {
    envelope.verify().map_err(|e| {
        HubError::BadRequest(format!("sneakernet batch SHA-256 verification failed: {e}"))
    })?;

    let pinned_key = get_node_public_key(pool, &envelope.node_id)
        .await
        .map_err(HubError::Internal)?;

    let signature_status = envelope
        .verify_signature(pinned_key.as_deref())
        .map_err(|e| {
            HubError::Forbidden(format!(
                "sneakernet Ed25519 signature verification failed: {e}"
            ))
        })?;
    let signature_verified = matches!(signature_status, SignatureStatus::Verified { .. });

    let request = PushRequest {
        node_id: envelope.node_id,
        items: envelope.items,
        events: envelope.events,
        public_key: envelope.public_key,
        signature: envelope.signature,
    };

    ingest_push_batch(pool, &request, Some(signature_verified)).await
}

/// Builds the receipt that lets an air-gapped node mark events as synced.
///
/// Both accepted and duplicate event ids are acked: a duplicate means the Hub
/// already holds that event durably, so the node is safe to stop resending it.
pub fn build_receipt(response: &PushResponse) -> ReceiptEnvelope {
    let mut acked = response.accepted_event_ids.clone();
    acked.extend(response.duplicate_event_ids.iter().copied());
    ReceiptEnvelope::new(response.node_id.clone(), response.server_time, acked)
}
