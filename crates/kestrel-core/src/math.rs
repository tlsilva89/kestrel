use rust_decimal::Decimal;
use std::collections::HashMap;
use uuid::Uuid;

use crate::domain::{BalanceSummary, Item, StockEvent};
use crate::error::KestrelCoreError;

/// Computes exact decimal balance from a sequence of deltas using checked addition.
pub fn calculate_balance(
    deltas: impl IntoIterator<Item = Decimal>,
) -> Result<Decimal, KestrelCoreError> {
    let mut total = Decimal::ZERO;
    for delta in deltas {
        total = total
            .checked_add(delta)
            .ok_or(KestrelCoreError::ArithmeticOverflow)?;
    }
    Ok(total.normalize())
}

/// Aggregates item balances from immutable stock events (pure domain computation).
pub fn aggregate_balances(
    items: &[Item],
    events: &[StockEvent],
) -> Result<Vec<BalanceSummary>, KestrelCoreError> {
    let mut totals: HashMap<Uuid, Decimal> = HashMap::new();
    for ev in events {
        let entry = totals.entry(ev.item_id).or_insert(Decimal::ZERO);
        *entry = entry
            .checked_add(ev.delta_qty)
            .ok_or(KestrelCoreError::ArithmeticOverflow)?;
    }

    let mut summaries: Vec<BalanceSummary> = items
        .iter()
        .map(|item| {
            let balance = totals
                .get(&item.id)
                .copied()
                .unwrap_or(Decimal::ZERO)
                .normalize();
            BalanceSummary {
                item_id: item.id,
                sku: item.sku.clone(),
                name: item.name.clone(),
                unit: item.unit.clone(),
                balance,
                unsynced_events: 0,
                is_negative: balance.is_sign_negative() && !balance.is_zero(),
            }
        })
        .collect();

    summaries.sort_by(|a, b| a.sku.cmp(&b.sku));
    Ok(summaries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::StockReason;
    use crate::validation::new_uuid_v7;
    use chrono::Utc;
    use std::str::FromStr;

    #[test]
    fn exact_decimal_avoids_ieee754_drift() {
        let deltas = vec![
            Decimal::from_str("0.1").unwrap(),
            Decimal::from_str("0.2").unwrap(),
            Decimal::from_str("-0.3").unwrap(),
        ];
        let balance = calculate_balance(deltas).unwrap();
        assert_eq!(balance, Decimal::ZERO);
    }

    #[test]
    fn aggregate_positive_and_negative_balances() {
        let now = Utc::now();
        let med_id = new_uuid_v7();
        let fuel_id = new_uuid_v7();

        let items = vec![
            Item {
                id: med_id,
                sku: "MED-TQ-01".to_string(),
                name: "Турнікет CAT Gen 7".to_string(),
                unit: "unit".to_string(),
                created_at: now,
            },
            Item {
                id: fuel_id,
                sku: "FUEL-DSL-01".to_string(),
                name: "Дизельне паливо".to_string(),
                unit: "L".to_string(),
                created_at: now,
            },
        ];

        let events = vec![
            StockEvent {
                event_id: new_uuid_v7(),
                node_id: "edge-kharkiv-01".to_string(),
                item_id: med_id,
                sku: Some("MED-TQ-01".to_string()),
                delta_qty: Decimal::from(50),
                reason: StockReason::Resupply,
                note: Some("Конвой №1".to_string()),
                created_at: now,
            },
            StockEvent {
                event_id: new_uuid_v7(),
                node_id: "edge-kharkiv-01".to_string(),
                item_id: med_id,
                sku: Some("MED-TQ-01".to_string()),
                delta_qty: Decimal::from(-12),
                reason: StockReason::Consumed,
                note: None,
                created_at: now,
            },
            StockEvent {
                event_id: new_uuid_v7(),
                node_id: "edge-kharkiv-01".to_string(),
                item_id: fuel_id,
                sku: Some("FUEL-DSL-01".to_string()),
                delta_qty: Decimal::from_str("-5.5").unwrap(),
                reason: StockReason::Consumed,
                note: Some("Генератор".to_string()),
                created_at: now,
            },
        ];

        let balances = aggregate_balances(&items, &events).unwrap();
        assert_eq!(balances.len(), 2);

        // Sorted by SKU: FUEL-DSL-01 then MED-TQ-01
        assert_eq!(balances[0].sku, "FUEL-DSL-01");
        assert_eq!(balances[0].balance, Decimal::from_str("-5.5").unwrap());
        assert!(balances[0].is_negative);

        assert_eq!(balances[1].sku, "MED-TQ-01");
        assert_eq!(balances[1].balance, Decimal::from(38));
        assert!(!balances[1].is_negative);
    }
}
