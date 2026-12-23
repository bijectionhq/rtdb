//! Tells an operator of a database that no writer opens because its history has a gap or this build cannot read it.

use std::collections::BTreeMap;

use logkeeper_contract::effects::Tick;
use parking_lot::Mutex;
use rtdb_observe::Incident;
use rtdb_value::error::Code;

use super::*;

/// Databases that no writer opens, or whose loss cannot be declared, because a part of their log is missing or this build
/// does not read their schemas or folds with another encoder. Counted once
/// when it begins, and again after each [`TOLD_AGAIN_AFTER`] in which somebody tries.
pub const OPEN_REFUSED_TOTAL: &str = "rtdb_open_refused_total";

/// Metric name and anomaly code for each series a host registers at startup. A refusal with another code is not told here.
pub const METRICS: [(&str, Code); 5] = [
    (OPEN_REFUSED_TOTAL, rtdb_writer::errors::GENESIS_MISSING), (OPEN_REFUSED_TOTAL, rtdb_cell_records::errors::LOSS_UNCOVERED),
    (OPEN_REFUSED_TOTAL, rtdb_writer::errors::SEGMENT_FORGOTTEN), (OPEN_REFUSED_TOTAL, rtdb_value::errors::BEHIND_SCHEMA),
    (OPEN_REFUSED_TOTAL, rtdb_fold_persisted::errors::FOLD_ENCODER),
];

/// How long a refusal that lasts stays untold after it was told. The alert looks back twice as long.
const TOLD_AGAIN_AFTER: Duration = Duration::from_secs(30 * 60);

/// Passive: until when each refusal counts as told.
#[derive(Default)]
pub(super) struct RefusedOpens(Mutex<BTreeMap<(Db, &'static str), Tick>>);

impl RefusedOpens {
    /// The incident of `refused`, unless it is of another kind or was told a short time ago.
    fn incident(&self, db: Db, refused: &Anomaly, now: Tick) -> Option<Incident> {
        if !METRICS.iter().any(|(_, code)| *code == refused.code) { return None; }
        let mut told = self.0.lock();
        told.retain(|_, until| *until > now);
        let key = (db, refused.code.name);
        if told.contains_key(&key) { return None; }
        told.insert(key, now.saturating_add(TOLD_AGAIN_AFTER));
        let next = if refused.code == rtdb_value::errors::BEHIND_SCHEMA {
            "Its records are whole. A node of the build that wrote them, or a later one, opens it"
        } else if refused.code == rtdb_fold_persisted::errors::FOLD_ENCODER {
            "Its records are whole. Only a node of a build with the encoder that wrote them opens it"
        } else if refused.code == rtdb_writer::errors::SEGMENT_FORGOTTEN {
            "Keep its head and the disks of its keepers as they are, and contact the developers with this line. No tool repairs this"
        } else {
            "Leave the disks of its keepers as they are. Bring back every keeper that is down"
        };
        let detail = format!("{refused}. Do not declare a loss and do not drop the database. {next}");
        Some(Incident::new(OPEN_REFUSED_TOTAL, refused.code.name, detail).with_database(db.0.to_string()))
    }

    fn opened(&self, db: Db) { self.0.lock().retain(|(refused, _), _| *refused != db); }
}

impl Seats {
    /// Tells an operator when `refused` says that no retry on this node opens `db`.
    pub(in crate::lifecycle) fn report_refused_open(&self, db: Db, refused: &Anomaly) {
        if let Some(incident) = self.refused_opens.incident(db, refused, self.own.monotonic().now()) {
            self.databases.opener().incidents().record(incident);
        }
    }

    /// A writer of `db` opened, so its next refusal is told at once.
    pub(in crate::lifecycle) fn opened(&self, db: Db) { self.refused_opens.opened(db); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_gap_is_told_once_and_again_while_it_lasts() {
        let (opens, now) = (RefusedOpens::default(), Tick::from_std(std::time::Instant::now()));
        let (db, other) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)));
        let gap = Anomaly::from_code(rtdb_writer::errors::GENESIS_MISSING, "gap");
        let uncovered = Anomaly::from_code(rtdb_cell_records::errors::LOSS_UNCOVERED, "uncovered");

        let told = opens.incident(db, &gap, now).expect("the first refusal is told");
        assert_eq!((told.kind, told.code), (OPEN_REFUSED_TOTAL, rtdb_writer::errors::GENESIS_MISSING.name));
        assert_eq!(told.database, Some(db.0.to_string()));
        assert!(opens.incident(db, &gap, now.saturating_add(Duration::from_secs(60))).is_none(), "a retry is not told");
        assert!(opens.incident(db, &uncovered, now).is_some(), "another reason is told");
        assert!(opens.incident(other, &gap, now).is_some(), "another database is told");
        assert!(opens.incident(db, &gap, now.saturating_add(TOLD_AGAIN_AFTER)).is_some(), "it still lasts");
    }

    #[test]
    fn an_open_database_is_told_at_once_when_it_fails_again() {
        let (opens, now) = (RefusedOpens::default(), Tick::from_std(std::time::Instant::now()));
        let (db, other) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)));
        let gap = Anomaly::from_code(rtdb_writer::errors::GENESIS_MISSING, "gap");
        assert!(opens.incident(db, &gap, now).is_some() && opens.incident(other, &gap, now).is_some());
        opens.opened(db);
        assert!(opens.incident(db, &gap, now).is_some());
        assert!(opens.incident(other, &gap, now).is_none(), "the other database did not open");
    }

    #[test]
    fn a_database_of_another_encoder_is_told_as_whole() {
        let (opens, now) = (RefusedOpens::default(), Tick::from_std(std::time::Instant::now()));
        let refused = Anomaly::from_code(rtdb_fold_persisted::errors::FOLD_ENCODER, "encoder 7");
        let told = opens.incident(Db(uuid::Uuid::from_u128(1)), &refused, now).expect("the refusal is told");
        assert_eq!(told.code, rtdb_fold_persisted::errors::FOLD_ENCODER.name);
        assert!(told.detail.contains("Its records are whole"));
    }

    #[test]
    fn a_moved_head_or_a_silent_keeper_is_no_gap() {
        let (opens, now) = (RefusedOpens::default(), Tick::from_std(std::time::Instant::now()));
        for code in [rtdb_log::errors::HEAD_MOVED, rtdb_log::errors::LOG_UNAVAILABLE, rtdb_writer::errors::ROOT_DAMAGED] {
            assert!(opens.incident(Db(uuid::Uuid::from_u128(1)), &Anomaly::from_code(code, "other"), now).is_none());
        }
    }
}
