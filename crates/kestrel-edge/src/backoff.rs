use rand::Rng;
use std::time::Duration;

/// Computes exponential backoff with equal jitter to prevent thundering herd
/// when many field nodes reconnect simultaneously after a link outage.
pub fn next_backoff_delay(base: Duration, max: Duration, consecutive_failures: u32) -> Duration {
    if consecutive_failures == 0 {
        return base;
    }

    let exponent = consecutive_failures.saturating_sub(1).min(10);
    let factor = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
    let capped = base.saturating_mul(factor).min(max);

    let total_ms = capped.as_millis().min(u64::MAX as u128) as u64;
    if total_ms <= 1 {
        return capped;
    }

    let half_ms = total_ms / 2;
    let jitter_ms = rand::thread_rng().gen_range(0..=half_ms.max(1));
    Duration::from_millis(half_ms.saturating_add(jitter_ms).min(total_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_failures_returns_base_interval() {
        let d = next_backoff_delay(Duration::from_secs(30), Duration::from_secs(300), 0);
        assert_eq!(d, Duration::from_secs(30));
    }

    #[test]
    fn backoff_respects_bounds_and_cap() {
        let base = Duration::from_secs(10);
        let max = Duration::from_secs(60);

        for failures in 1..=12 {
            let delay = next_backoff_delay(base, max, failures);
            assert!(delay <= max, "delay {delay:?} exceeded max {max:?}");
            assert!(delay >= Duration::from_secs(5));
        }
    }
}
