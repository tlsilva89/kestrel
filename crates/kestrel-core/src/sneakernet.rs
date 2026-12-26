use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::crypto::{sign_sneakernet_digest, verify_sneakernet_signature, SignatureStatus};
use crate::domain::Item;
use crate::dto::PushEventDto;
use crate::error::KestrelCoreError;

pub const SNEAKERNET_SCHEMA_VERSION: u32 = 1;

/// Computes lowercase hex SHA-256 digest for a bearer token.
pub fn hash_bearer_token(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    hex::encode(hasher.finalize())
}

/// Constant-time comparison of two hex digests / byte slices.
pub fn constant_time_hex_eq(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

#[derive(Serialize)]
struct CanonicalExportBody<'a> {
    schema_version: u32,
    node_id: &'a str,
    items: &'a [Item],
    events: &'a [PushEventDto],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportEnvelope {
    pub schema_version: u32,
    pub exported_at: DateTime<Utc>,
    pub node_id: String,
    pub payload_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub items: Vec<Item>,
    pub events: Vec<PushEventDto>,
}

impl ExportEnvelope {
    pub fn new(node_id: String, items: Vec<Item>, events: Vec<PushEventDto>) -> Self {
        let payload_sha256 =
            Self::compute_digest(SNEAKERNET_SCHEMA_VERSION, &node_id, &items, &events);
        Self {
            schema_version: SNEAKERNET_SCHEMA_VERSION,
            exported_at: Utc::now(),
            node_id,
            payload_sha256,
            public_key: None,
            signature: None,
            items,
            events,
        }
    }

    pub fn sign(&mut self, secret_key_hex: &str) -> Result<(), KestrelCoreError> {
        let (pk, sig) = sign_sneakernet_digest(secret_key_hex, &self.payload_sha256)?;
        self.public_key = Some(pk);
        self.signature = Some(sig);
        Ok(())
    }

    pub fn verify_signature(
        &self,
        pinned_public_key_hex: Option<&str>,
    ) -> Result<SignatureStatus, KestrelCoreError> {
        verify_sneakernet_signature(
            &self.payload_sha256,
            self.public_key.as_deref(),
            self.signature.as_deref(),
            pinned_public_key_hex,
        )
    }

    pub fn verify(&self) -> Result<(), KestrelCoreError> {
        if self.schema_version != SNEAKERNET_SCHEMA_VERSION {
            return Err(KestrelCoreError::UnsupportedSchemaVersion(
                self.schema_version,
                SNEAKERNET_SCHEMA_VERSION,
            ));
        }
        let expected = Self::compute_digest(
            self.schema_version,
            &self.node_id,
            &self.items,
            &self.events,
        );
        if !constant_time_hex_eq(&self.payload_sha256, &expected) {
            return Err(KestrelCoreError::ChecksumMismatch);
        }
        Ok(())
    }

    fn compute_digest(
        schema_version: u32,
        node_id: &str,
        items: &[Item],
        events: &[PushEventDto],
    ) -> String {
        let body = CanonicalExportBody {
            schema_version,
            node_id,
            items,
            events,
        };
        let bytes =
            serde_json::to_vec(&body).expect("serializing canonical export body never fails");
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        hex::encode(hasher.finalize())
    }
}

#[derive(Serialize)]
struct CanonicalReceiptBody<'a> {
    schema_version: u32,
    node_id: &'a str,
    acknowledged_event_ids: &'a [Uuid],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptEnvelope {
    pub schema_version: u32,
    pub hub_server_time: DateTime<Utc>,
    pub node_id: String,
    pub acknowledged_event_ids: Vec<Uuid>,
    pub payload_sha256: String,
}

impl ReceiptEnvelope {
    pub fn new(
        node_id: String,
        hub_server_time: DateTime<Utc>,
        acknowledged_event_ids: Vec<Uuid>,
    ) -> Self {
        let payload_sha256 =
            Self::compute_digest(SNEAKERNET_SCHEMA_VERSION, &node_id, &acknowledged_event_ids);
        Self {
            schema_version: SNEAKERNET_SCHEMA_VERSION,
            hub_server_time,
            node_id,
            acknowledged_event_ids,
            payload_sha256,
        }
    }

    pub fn verify(&self) -> Result<(), KestrelCoreError> {
        if self.schema_version != SNEAKERNET_SCHEMA_VERSION {
            return Err(KestrelCoreError::UnsupportedSchemaVersion(
                self.schema_version,
                SNEAKERNET_SCHEMA_VERSION,
            ));
        }
        let expected = Self::compute_digest(
            self.schema_version,
            &self.node_id,
            &self.acknowledged_event_ids,
        );
        if !constant_time_hex_eq(&self.payload_sha256, &expected) {
            return Err(KestrelCoreError::ChecksumMismatch);
        }
        Ok(())
    }

    fn compute_digest(
        schema_version: u32,
        node_id: &str,
        acknowledged_event_ids: &[Uuid],
    ) -> String {
        let body = CanonicalReceiptBody {
            schema_version,
            node_id,
            acknowledged_event_ids,
        };
        let bytes =
            serde_json::to_vec(&body).expect("serializing canonical receipt body never fails");
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        hex::encode(hasher.finalize())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::StockReason;
    use crate::validation::new_uuid_v7;
    use rust_decimal::Decimal;

    #[test]
    fn export_envelope_verifies_and_detects_tampering() {
        let item_id = new_uuid_v7();
        let now = Utc::now();
        let envelope = ExportEnvelope::new(
            "edge-kharkiv-01".to_string(),
            vec![Item {
                id: item_id,
                sku: "MED-TQ-01".to_string(),
                name: "Турнікет CAT Gen 7".to_string(),
                unit: "unit".to_string(),
                created_at: now,
            }],
            vec![PushEventDto {
                event_id: new_uuid_v7(),
                item_id,
                sku: Some("MED-TQ-01".to_string()),
                delta_qty: Decimal::from(-2),
                reason: StockReason::Consumed,
                note: Some("Бригада Альфа".to_string()),
                created_at: now,
            }],
        );

        assert!(envelope.verify().is_ok());

        let mut tampered = envelope.clone();
        tampered.events[0].delta_qty = Decimal::from(-200);
        assert_eq!(tampered.verify(), Err(KestrelCoreError::ChecksumMismatch));
    }

    #[test]
    fn receipt_envelope_verifies_and_detects_tampering() {
        let receipt = ReceiptEnvelope::new(
            "edge-kharkiv-01".to_string(),
            Utc::now(),
            vec![new_uuid_v7(), new_uuid_v7()],
        );
        assert!(receipt.verify().is_ok());

        let mut tampered = receipt.clone();
        tampered.node_id = "edge-evil".to_string();
        assert_eq!(tampered.verify(), Err(KestrelCoreError::ChecksumMismatch));
    }
}
