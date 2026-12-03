use std::collections::HashMap;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

pub const INSTALL_REFUSED: &str = "rtdb.fold/install-refused";
pub const QUARANTINED: &str = "rtdb.fold/quarantined";

/// The longest a node waits before retrying a poisoned database, whatever it is configured with.
pub const MAX_QUARANTINE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
pub const DEFAULT_QUARANTINE_TTL: Duration = Duration::from_secs(60 * 60);

/// The refusal a record that cannot be folded deterministically produces, so that the caller quarantines the database
/// rather than retrying it at once. Storage that is merely unavailable, an interrupted read and a format this build
/// does not read are not deterministic folds of the record and pass through unchanged.
pub(crate) fn install_refused(position: u64, error: Anomaly) -> Anomaly {
    if matches!(error.category, AnomalyCategory::Unavailable | AnomalyCategory::Busy | AnomalyCategory::Interrupted)
        || matches!(error.code.as_str(), INSTALL_REFUSED | rtdb_format::FORMAT_UNSUPPORTED)
    {
        return error;
    }
    Anomaly::fault(INSTALL_REFUSED, format!("The record at {position} cannot be folded: {}", error.message.as_deref().unwrap_or(&error.code)))
        .with_context("position", position.into())
        .with_context("reason", error.code.clone().into())
}

/// The node's in-memory record of databases a deterministic fold refusal stopped, which it does not retry before their
/// TTL. Nothing is skipped: the retry replays the same record, and a record still poisoned is refused again.
pub struct Quarantines {
    ttl: Duration,
    stopped: Mutex<HashMap<String, Quarantined>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Quarantined { position: u64, attempts: u32, until: Instant }

impl Quarantines {
    pub fn new(ttl: Duration) -> Self { Self { ttl: ttl.min(MAX_QUARANTINE_TTL), stopped: Mutex::default() } }

    /// Refuses to open `database` while a refusal quarantines it.
    pub fn admit(&self, database: &str, now: Instant) -> Result<()> {
        let stopped = self.stopped.lock();
        let Some(quarantined) = stopped.get(database).filter(|quarantined| now < quarantined.until) else { return Ok(()) };
        Err(Anomaly::new(AnomalyCategory::Unavailable, QUARANTINED,
            format!("Database {database} is quarantined after its record at {} could not be folded", quarantined.position))
            .with_context("position", quarantined.position.into())
            .with_context("attempts", quarantined.attempts.into()))
    }

    /// Records how an attempt to open or run `database` ended: an install refusal quarantines it, counting the attempts
    /// against the same record; any other outcome leaves it as it was.
    pub fn observe(&self, database: &str, outcome: &Result<()>, now: Instant) {
        let Err(error) = outcome else { return };
        if error.code != INSTALL_REFUSED { return; }
        let Some(position) = error.context.get("position").and_then(|position| position.as_u64()) else { return };
        let mut stopped = self.stopped.lock();
        let attempts = stopped.get(database).filter(|previous| previous.position == position).map_or(1, |previous| previous.attempts + 1);
        stopped.insert(database.to_owned(), Quarantined { position, attempts, until: now + self.ttl });
    }

    /// Forgets `database`'s quarantine once it opened past the record, or an operator released it.
    pub fn release(&self, database: &str) { self.stopped.lock().remove(database); }
}

impl Default for Quarantines {
    fn default() -> Self { Self::new(DEFAULT_QUARANTINE_TTL) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deterministic_failure_is_refused_with_its_position_and_a_transient_one_passes_through() {
        let refused = install_refused(7, Anomaly::fault("rtdb/journal-regressed", "bad"));
        assert_eq!(refused.code, INSTALL_REFUSED);
        assert_eq!(refused.context.get("position").and_then(|value| value.as_u64()), Some(7));
        assert_eq!(refused.context.get("reason").and_then(|value| value.as_str()), Some("rtdb/journal-regressed"));
        let unavailable = Anomaly::new(AnomalyCategory::Unavailable, "rtdb.storage/unavailable", "later");
        assert_eq!(install_refused(7, unavailable.clone()), unavailable);
        let newer = rtdb_format::require_format(rtdb_format::FORMAT_VERSION + 1).unwrap_err();
        assert_eq!(install_refused(7, newer.clone()), newer);
    }

    #[test]
    fn a_quarantined_database_is_not_retried_before_its_ttl_and_counts_attempts_on_the_same_record() {
        let quarantines = Quarantines::new(Duration::from_secs(60));
        let start = Instant::now();
        let refusal = |position| Err(install_refused(position, Anomaly::fault("rtdb/decode", "bad")));
        quarantines.observe("db", &refusal(5), start);
        let held = quarantines.admit("db", start + Duration::from_secs(59)).unwrap_err();
        assert_eq!((held.code.as_str(), held.context.get("attempts").and_then(|value| value.as_u64())), (QUARANTINED, Some(1)));
        quarantines.admit("other", start).unwrap();
        quarantines.admit("db", start + Duration::from_secs(60)).unwrap();

        quarantines.observe("db", &refusal(5), start + Duration::from_secs(60));
        let again = quarantines.admit("db", start + Duration::from_secs(61)).unwrap_err();
        assert_eq!(again.context.get("attempts").and_then(|value| value.as_u64()), Some(2));
        quarantines.observe("db", &Err(Anomaly::fault("rtdb/other", "not a refusal")), start + Duration::from_secs(200));
        assert!(quarantines.admit("db", start + Duration::from_secs(119)).is_err(), "only a refusal moves the quarantine");
        quarantines.release("db");
        quarantines.admit("db", start + Duration::from_secs(61)).unwrap();
    }

    #[test]
    fn the_ttl_is_capped() {
        assert_eq!(Quarantines::new(Duration::from_secs(u64::MAX / 2)).ttl, MAX_QUARANTINE_TTL);
    }
}
