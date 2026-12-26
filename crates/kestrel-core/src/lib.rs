pub mod domain;
pub mod dto;
pub mod error;
pub mod math;
pub mod sneakernet;
pub mod validation;

pub use domain::{BalanceSummary, Item, NodeRole, StockEvent, StockReason};
pub use dto::{
    HealthResponse, InventoryItemDto, InventoryResponse, NodeBalanceDto, PullResponse,
    PushEventDto, PushRequest, PushResponse, RejectedEventDto,
};
pub use error::KestrelCoreError;
pub use math::{aggregate_balances, calculate_balance};
pub use sneakernet::{
    hash_bearer_token, ExportEnvelope, ReceiptEnvelope, SNEAKERNET_SCHEMA_VERSION,
};
pub use validation::{
    new_uuid_v7, normalize_and_validate_sku, parse_and_validate_qty, validate_delta_qty,
    validate_node_id, validate_non_empty_text,
};
