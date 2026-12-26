use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::domain::{decimal_serde, Item, StockReason};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushEventDto {
    pub event_id: Uuid,
    pub item_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sku: Option<String>,
    #[serde(with = "decimal_serde")]
    pub delta_qty: Decimal,
    pub reason: StockReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushRequest {
    pub node_id: String,
    #[serde(default)]
    pub items: Vec<Item>,
    pub events: Vec<PushEventDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectedEventDto {
    pub event_id: Uuid,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushResponse {
    pub node_id: String,
    pub server_time: DateTime<Utc>,
    pub accepted_event_ids: Vec<Uuid>,
    pub duplicate_event_ids: Vec<Uuid>,
    pub rejected_events: Vec<RejectedEventDto>,
    #[serde(default)]
    pub canonical_items: Vec<Item>,
    #[serde(default)]
    pub signature_verified: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullResponse {
    pub server_time: DateTime<Utc>,
    pub items: Vec<Item>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeBalanceDto {
    pub node_id: String,
    #[serde(with = "decimal_serde")]
    pub balance: Decimal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryItemDto {
    pub item_id: Uuid,
    pub sku: String,
    pub name: String,
    pub unit: String,
    #[serde(with = "decimal_serde")]
    pub total_balance: Decimal,
    pub has_negative_node: bool,
    pub by_node: Vec<NodeBalanceDto>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryResponse {
    pub generated_at: DateTime<Utc>,
    pub items: Vec<InventoryItemDto>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub database: String,
    pub version: String,
    pub server_time: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn minimal_pdf_push_payload_deserializes_cleanly() {
        let pdf_json = r#"{
            "node_id": "edge-alpha",
            "events": [
                {
                    "event_id": "0194b1a2-7c3d-7000-8000-000000000001",
                    "item_id": "0194b1a0-1111-7000-8000-000000000002",
                    "delta_qty": -2.0,
                    "reason": "CONSUMED",
                    "note": "Equipe de campo B",
                    "created_at": "2026-12-26T15:30:00Z"
                }
            ]
        }"#;

        let req: PushRequest = serde_json::from_str(pdf_json).unwrap();
        assert_eq!(req.node_id, "edge-alpha");
        assert!(req.items.is_empty());
        assert_eq!(req.events.len(), 1);
        assert_eq!(req.events[0].delta_qty, Decimal::from_str("-2").unwrap());
        assert_eq!(req.events[0].reason, StockReason::Consumed);
    }
}
