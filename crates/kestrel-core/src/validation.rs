use rust_decimal::Decimal;
use std::str::FromStr;
use std::sync::{Mutex, OnceLock};
use uuid::{ContextV7, Timestamp, Uuid};

use crate::domain::StockReason;
use crate::error::KestrelCoreError;

const MAX_DECIMAL_SCALE: u32 = 4;

static UUID_V7_CONTEXT: OnceLock<Mutex<ContextV7>> = OnceLock::new();

/// Generates a monotonically ordered UUIDv7 using a process-wide synchronized ContextV7.
pub fn new_uuid_v7() -> Uuid {
    let mutex = UUID_V7_CONTEXT.get_or_init(|| Mutex::new(ContextV7::new()));
    let ctx = mutex.lock().unwrap_or_else(|e| e.into_inner());
    let ts = Timestamp::now(&*ctx);
    Uuid::new_v7(ts)
}

/// Normalizes (trim + uppercase) and validates an item SKU.
pub fn normalize_and_validate_sku(raw: &str) -> Result<String, KestrelCoreError> {
    let normalized = raw.trim().to_ascii_uppercase();
    if normalized.is_empty()
        || normalized.len() > 64
        || !normalized.chars().all(|c| {
            c.is_ascii_uppercase() || c.is_ascii_digit() || matches!(c, '-' | '_' | '.' | '/')
        })
    {
        return Err(KestrelCoreError::InvalidSku(raw.to_string()));
    }
    Ok(normalized)
}

/// Validates a node identifier such as `edge-kharkiv-01`.
pub fn validate_node_id(raw: &str) -> Result<String, KestrelCoreError> {
    let trimmed = raw.trim();
    if trimmed.len() < 2
        || trimmed.len() > 64
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(KestrelCoreError::InvalidNodeId(raw.to_string()));
    }
    Ok(trimmed.to_string())
}

/// Validates a non-empty UTF-8 field (fully supports Ukrainian Cyrillic & Unicode).
pub fn validate_non_empty_text(
    field: &'static str,
    raw: &str,
    max_len: usize,
) -> Result<String, KestrelCoreError> {
    let trimmed = raw.trim();
    let char_count = trimmed.chars().count();
    if char_count == 0 || char_count > max_len {
        return Err(KestrelCoreError::InvalidText { field, max_len });
    }
    Ok(trimmed.to_string())
}

/// Parses a string quantity into a validated Decimal.
pub fn parse_and_validate_qty(raw: &str, reason: StockReason) -> Result<Decimal, KestrelCoreError> {
    let qty = Decimal::from_str(raw.trim())
        .map_err(|_| KestrelCoreError::InvalidQuantity(raw.to_string()))?;
    validate_delta_qty(qty, reason)
}

/// Validates quantity non-zero, max 4 decimal places, and sign coherence with reason.
pub fn validate_delta_qty(qty: Decimal, reason: StockReason) -> Result<Decimal, KestrelCoreError> {
    let normalized = qty.normalize();

    if normalized.is_zero() {
        return Err(KestrelCoreError::ZeroQuantity);
    }

    if normalized.scale() > MAX_DECIMAL_SCALE {
        return Err(KestrelCoreError::PrecisionExceeded(normalized.to_string()));
    }

    match reason {
        StockReason::Resupply if normalized.is_sign_negative() => {
            return Err(KestrelCoreError::InvalidReasonSign {
                reason: "RESUPPLY",
                requirement: "delta_qty must be positive (> 0)",
            });
        }
        StockReason::Consumed if normalized.is_sign_positive() => {
            return Err(KestrelCoreError::InvalidReasonSign {
                reason: "CONSUMED",
                requirement: "delta_qty must be negative (< 0)",
            });
        }
        StockReason::Damaged if normalized.is_sign_positive() => {
            return Err(KestrelCoreError::InvalidReasonSign {
                reason: "DAMAGED",
                requirement: "delta_qty must be negative (< 0)",
            });
        }
        StockReason::Adjust
        | StockReason::Resupply
        | StockReason::Consumed
        | StockReason::Damaged => {}
    }

    Ok(normalized)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sku_normalization_and_validation() {
        assert_eq!(
            normalize_and_validate_sku("  med-tq-01 ").unwrap(),
            "MED-TQ-01"
        );
        assert_eq!(
            normalize_and_validate_sku("fuel/dsl_01.a").unwrap(),
            "FUEL/DSL_01.A"
        );
        assert!(normalize_and_validate_sku("").is_err());
        assert!(normalize_and_validate_sku("BAD SKU").is_err());
    }

    #[test]
    fn node_id_validation() {
        assert_eq!(
            validate_node_id("edge-kharkiv-01").unwrap(),
            "edge-kharkiv-01"
        );
        assert!(validate_node_id("a").is_err());
        assert!(validate_node_id("edge kharkiv").is_err());
    }

    #[test]
    fn utf8_ukrainian_text_supported() {
        let name = validate_non_empty_text("name", "  Турнікет CAT Gen 7  ", 256).unwrap();
        assert_eq!(name, "Турнікет CAT Gen 7");
    }

    #[test]
    fn quantity_and_reason_sign_rules() {
        assert!(parse_and_validate_qty("0", StockReason::Adjust).is_err());
        assert!(parse_and_validate_qty("10.12345", StockReason::Resupply).is_err());
        assert!(parse_and_validate_qty("-5", StockReason::Resupply).is_err());
        assert!(parse_and_validate_qty("5", StockReason::Consumed).is_err());
        assert!(parse_and_validate_qty("1", StockReason::Damaged).is_err());

        assert_eq!(
            parse_and_validate_qty("50.2500", StockReason::Resupply).unwrap(),
            Decimal::from_str("50.25").unwrap()
        );
        assert_eq!(
            parse_and_validate_qty("-2.5", StockReason::Consumed).unwrap(),
            Decimal::from_str("-2.5").unwrap()
        );
        assert_eq!(
            parse_and_validate_qty("-1", StockReason::Adjust).unwrap(),
            Decimal::from_str("-1").unwrap()
        );
        assert_eq!(
            parse_and_validate_qty("3", StockReason::Adjust).unwrap(),
            Decimal::from_str("3").unwrap()
        );
    }

    #[test]
    fn uuidv7_is_monotonic() {
        let a = new_uuid_v7();
        let b = new_uuid_v7();
        let c = new_uuid_v7();
        assert!(a < b);
        assert!(b < c);
    }
}
