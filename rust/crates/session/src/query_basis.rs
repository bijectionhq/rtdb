use std::sync::Arc;

use rtdb_storage_encoding::instant_text::Instant;
use rtdb_storage_encoding::position::{TimeBasis, TransactionKey};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use applied::uncovered;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod applied;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryBasis<C> {
    pub snapshot: TimeBasis,
    pub capture: Option<C>,
    pub resume_token: Option<String>,
    pub await_floor: Option<rtdb_storage_encoding::coord::Cut>,
    pub snapshot_time: Option<Timestamp>,
    pub current_time: Instant,
    pub timezone: String,
    /// The search path of the session when the statement began.
    pub search_path: Vec<String>,
}

impl<C> QueryBasis<C> {
    /// What a statement reads under: its observed clock, time zone and search path, `SNAPSHOT_TIME` cap and
    /// admitted scope, for the account of `principal`, which it was admitted for.
    pub fn read_settings<V>(&self, principal: &rtdb_trust::principal::Principal, reader_scope: V, delivery_guard: Arc<dyn rtdb_query::QueryDeliveryGuard>) -> rtdb_query::ReadSettings<V> {
        rtdb_query::ReadSettings {
            system_time_cap: self.snapshot_time,
            ..rtdb_query::ReadSettings::at(self.current_time, self.timezone.clone(), rtdb_query::Asker::new(principal.user_id(), &self.search_path), reader_scope, rtdb_query::DeliveryGuard::Judged(delivery_guard))
        }
    }

    pub fn require_applied(&self, database: &str, applied: Option<TransactionKey>) -> Result<()> {
        let requested = self.snapshot.databases.get(database).and_then(|partitions| partitions.first()).copied().flatten();
        match uncovered(applied, requested) {
            Some(requested) => Err(unindexed_tx(requested, applied)),
            None => Ok(()),
        }
    }
}

/// The requested system time is after the latest completed transaction. The text names neither: the requested time
/// and the latest transaction's id and system time are the `system-time` and `latest-completed-tx` context fields
/// callers read.
fn unindexed_tx(requested: Instant, latest: Option<TransactionKey>) -> Anomaly {
    let error = Anomaly::from_code(crate::errors::UNINDEXED_TX, "The requested system time is after the latest completed transaction");
    let context = || -> Result<Anomaly> {
        let latest = match latest {
            None => serde_json::Value::Null,
            Some(key) => serde_json::json!({
                "tx-id": key.tx_id.0,
                "system-time": Instant::from(key.system_time).to_iso_string()?,
            }),
        };
        Ok(error
            .clone()
            .with_context("latest-completed-tx", latest)
            .with_context("system-time", serde_json::Value::String(requested.to_iso_string()?)))
    };
    context().unwrap_or(error)
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::position::TxId;

    use super::*;

    #[test]
    fn an_unindexed_read_names_no_position_in_its_text() {
        let requested = Instant::from(Timestamp(1_609_459_200_000_000));
        let latest = TransactionKey { tx_id: TxId(4_242), system_time: Timestamp(1_577_836_800_000_000) };
        let error = unindexed_tx(requested, Some(latest));
        let rendered = error.to_string();
        assert!(!error.message.as_deref().unwrap_or_default().chars().any(|c| c.is_ascii_digit()), "{rendered}");
        assert!(!rendered.contains("4242"), "{rendered}");
        assert_eq!(error.context["latest-completed-tx"]["tx-id"], 4_242);
        assert_eq!(error.context["system-time"], "2021-01-01T00:00:00Z");
    }
}
