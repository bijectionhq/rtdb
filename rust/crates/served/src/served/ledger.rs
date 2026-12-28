//! Claims and revocation incidents ordered by the node's durable decision stream.
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod codec;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows;

pub use rows::{RevocationIncident, ServedClaim};
pub(super) use rows::{ServedLedger, ServedRecord, ServedTail};

pub(super) enum TailEnd {
    Through { end: Lsn },
    Lost { frontier: Lsn },
    Unrelated,
}

#[derive(Debug, PartialEq, Eq)]
enum TailSettled {
    Open,
    Kept(Lsn),
    Revoked(Lsn),
}

impl ServedTail {
    fn judge(&self, end: &TailEnd) -> TailSettled {
        match end {
            TailEnd::Through { end } if self.standing().is_some_and(|at| at <= *end) => TailSettled::Kept(*end),
            TailEnd::Lost { frontier } => TailSettled::Revoked(*frontier),
            TailEnd::Through { .. } | TailEnd::Unrelated => TailSettled::Open,
        }
    }
}

impl Default for ServedLedger {
    fn default() -> Self { Self::empty() }
}

impl ServedLedger {
    pub fn open(&self, db: DatabaseId) -> impl Iterator<Item = &ServedTail> {
        self.tails.range((db.0, 0)..=(db.0, u64::MAX)).filter_map(|(_, row)| row.open())
    }

    pub fn open_databases(&self) -> Vec<DatabaseId> {
        let mut databases: Vec<_> = self.tails.iter().filter_map(|((id, _), row)| row.open().map(|_| DatabaseId(*id))).collect();
        databases.dedup();
        databases
    }

    pub fn settlement(db: DatabaseId, tail: &ServedTail, end: &TailEnd) -> Option<ServedRecord> {
        let epoch = tail.epoch();
        match tail.judge(end) {
            TailSettled::Kept(through) => Some(ServedRecord::Kept { db, epoch, through }),
            TailSettled::Revoked(frontier) => Some(ServedRecord::Revoked { db, epoch, frontier }),
            TailSettled::Open => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::codec::SERVED_FORMAT;

    const DB: DatabaseId = DatabaseId([3; 16]);

    fn claim(epoch: u64, position: u64) -> ServedRecord {
        ServedRecord::Claim { db: DB, epoch: WriterEpoch(epoch), base: Lsn(1), position: Lsn(position) }
    }

    fn revoked(epoch: u64, frontier: u64) -> ServedRecord {
        ServedRecord::Revoked { db: DB, epoch: WriterEpoch(epoch), frontier: Lsn(frontier) }
    }

    #[test]
    fn every_record_round_trips_and_no_other_format_decodes() {
        for record in [claim(7, 8), ServedRecord::Kept { db: DB, epoch: WriterEpoch(7), through: Lsn(8) }, revoked(7, 5)] {
            let bytes = record.encode();
            assert_eq!(ServedRecord::decode(&bytes), Some(record));
            let mut other = bytes.clone();
            other[0] = SERVED_FORMAT + 1;
            assert_eq!(ServedRecord::decode(&other), None, "no dual decoding");
            assert_eq!(ServedRecord::decode(&bytes[..bytes.len() - 1]), None);
        }
    }

    #[test]
    fn a_loss_below_the_highest_claim_raises_one_incident_and_none_again() {
        let mut ledger = ServedLedger::replay(&[claim(7, 3), claim(7, 8), claim(7, 6)]);
        let incident =
            RevocationIncident { db: DB, epoch: WriterEpoch(7), claim: ServedClaim { position: Lsn(8) }, frontier: Lsn(5) };
        assert_eq!(ledger.apply(&revoked(7, 5)), Some(incident));
        assert_eq!(ledger.apply(&revoked(7, 5)), None, "a Revoked appended twice raises once (loss_once)");
        assert_eq!(ledger.claim(DB, WriterEpoch(7), Lsn(1), Lsn(9)), None, "a revoked tail takes no claim");
        assert_eq!(ledger.incidents(), &[incident]);
    }

    #[test]
    fn a_revoked_tail_takes_no_claim_yet_its_loss_still_bounds_every_position() {
        let mut ledger = ServedLedger::replay(&[claim(7, 8)]);
        assert_eq!(ledger.above_loss(DB, WriterEpoch(7), Lsn(9)), None, "no loss recorded: nothing bounds a position");
        ledger.apply(&revoked(7, 5));
        assert_eq!(ledger.claim(DB, WriterEpoch(7), Lsn(1), Lsn(9)), None);
        assert_eq!(ledger.above_loss(DB, WriterEpoch(7), Lsn(9)), Some(Lsn(5)), "above the frontier: not to be served");
        assert_eq!(ledger.above_loss(DB, WriterEpoch(7), Lsn(5)), None, "at or below the frontier the store kept it");
        assert_eq!(ledger.above_loss(DB, WriterEpoch(9), Lsn(9)), None, "another epoch has no loss");
    }

    #[test]
    fn first_loss_before_any_claim_already_bounds_service_and_survives_replay() {
        let epoch = WriterEpoch(7);
        let other = DatabaseId([4; 16]);
        let mut ledger = ServedLedger::replay(&[revoked(7, 5), revoked(7, 9)]);
        assert_eq!(ledger.above_loss(DB, epoch, Lsn(8)), Some(Lsn(5)));
        assert_eq!(ledger.above_loss(other, epoch, Lsn(8)), None);
        assert!(ledger.open_databases().is_empty());
        assert_eq!(ledger.apply(&claim(7, 5)), None);
        assert_eq!(ledger.apply(&ServedRecord::Kept { db: DB, epoch, through: Lsn(9) }), None);
        assert!(ledger.open_databases().is_empty());
        let crossing = ledger.claim(DB, epoch, Lsn(1), Lsn(8)).unwrap();
        let incident = RevocationIncident {
            db: DB, epoch, claim: ServedClaim { position: Lsn(8) }, frontier: Lsn(5),
        };
        assert_eq!(ledger.apply(&crossing), Some(incident));
        assert_eq!(ledger.apply(&crossing), None);
        assert_eq!(ledger.incidents(), &[incident]);
        let other_claim = ledger.claim(other, epoch, Lsn(2), Lsn(8)).unwrap();
        assert_eq!(ledger.apply(&other_claim), None);
        assert_eq!(ledger.open_databases(), vec![other]);
        assert_eq!(ledger.open(other).next().unwrap().base(), Lsn(2));
        let other_loss = ServedRecord::Revoked { db: other, epoch, frontier: Lsn(5) };
        let other_incident = RevocationIncident { db: other, ..incident };
        assert_eq!(ledger.apply(&other_loss), Some(other_incident));
        assert_eq!(ledger.incidents(), &[incident, other_incident]);
    }

    #[test]
    fn a_restart_replays_the_feed_and_raises_nothing_new() {
        let log = [claim(7, 8), revoked(7, 5), claim(9, 2)];
        let before = ServedLedger::replay(&log);
        let mut after = ServedLedger::replay(&log);
        assert_eq!(before.incidents(), after.incidents());
        assert_eq!(after.incidents().len(), 1);
        assert_eq!(after.apply(&revoked(7, 5)), None);
        assert_eq!(after.open(DB).map(ServedTail::epoch).collect::<Vec<_>>(), vec![WriterEpoch(9)]);
    }

    #[test]
    fn a_claim_implied_by_the_kept_one_appends_nothing() {
        let ledger = ServedLedger::replay(&[claim(7, 9)]);
        assert_eq!(ledger.claim(DB, WriterEpoch(7), Lsn(1), Lsn(4)), None);
        assert_eq!(ledger.claim(DB, WriterEpoch(7), Lsn(1), Lsn(9)), None);
        assert_eq!(ledger.claim(DB, WriterEpoch(7), Lsn(1), Lsn(10)), Some(claim(7, 10)));
    }

    #[test]
    fn an_end_that_keeps_the_claim_is_final() {
        let mut ledger = ServedLedger::replay(&[claim(7, 9)]);
        let tail = *ledger.open(DB).next().unwrap();
        assert_eq!(tail.judge(&TailEnd::Through { end: Lsn(8) }), TailSettled::Open, "an end below the claim leaves it");
        assert_eq!(tail.judge(&TailEnd::Unrelated), TailSettled::Open);
        let kept = ServedLedger::settlement(DB, &tail, &TailEnd::Through { end: Lsn(9) }).unwrap();
        assert_eq!(kept, ServedRecord::Kept { db: DB, epoch: WriterEpoch(7), through: Lsn(9) });
        assert_eq!(ledger.apply(&kept), None);
        assert_eq!(ledger.open(DB).count(), 0);
    }

    #[test]
    fn a_claim_served_after_its_settlement_was_decided_is_judged_by_the_record() {
        // 09 H11a: settled against claim 6 under a loss at 7, claim 8 appended before the settlement's record.
        let mut ledger = ServedLedger::replay(&[claim(7, 6)]);
        let tail = *ledger.open(DB).next().unwrap();
        let settled = ServedLedger::settlement(DB, &tail, &TailEnd::Lost { frontier: Lsn(7) }).unwrap();
        assert_eq!(settled, revoked(7, 7), "a loss is recorded as its frontier, whatever claim stands");
        assert_eq!(ledger.apply(&claim(7, 8)), None);
        let incident =
            RevocationIncident { db: DB, epoch: WriterEpoch(7), claim: ServedClaim { position: Lsn(8) }, frontier: Lsn(7) };
        assert_eq!(ledger.apply(&settled), Some(incident));
        assert_eq!(ledger.incidents(), &[incident]);
    }

    #[test]
    fn a_claim_above_a_recorded_loss_raises_its_incident_at_once() {
        let mut ledger = ServedLedger::replay(&[claim(7, 6), revoked(7, 7)]);
        assert!(ledger.incidents().is_empty(), "the loss keeps the claim at 6");
        assert_eq!(ledger.apply(&claim(7, 7)), None, "a claim at the frontier stands");
        let above = ledger.claim(DB, WriterEpoch(7), Lsn(1), Lsn(8)).unwrap();
        let incident =
            RevocationIncident { db: DB, epoch: WriterEpoch(7), claim: ServedClaim { position: Lsn(8) }, frontier: Lsn(7) };
        assert_eq!(ledger.apply(&above), Some(incident));
        assert_eq!(ledger.apply(&revoked(7, 7)), None, "a loss is recorded once");
        assert_eq!(ledger.incidents(), &[incident]);
    }

    #[test]
    fn replay_of_the_loss_and_crossing_claim_preserves_one_incident() {
        let prefix = [claim(7, 5), revoked(7, 5), claim(7, 6)];
        let mut ledger = ServedLedger::replay(&prefix);
        let expected = RevocationIncident {
            db: DB, epoch: WriterEpoch(7), claim: ServedClaim { position: Lsn(6) }, frontier: Lsn(5),
        };
        for event in prefix {
            assert_eq!(ledger.apply(&event), None);
        }
        assert_eq!(ledger.incidents(), &[expected]);
        assert_eq!(ledger.above_loss(DB, WriterEpoch(7), Lsn(5)), None);
        assert_eq!(ledger.above_loss(DB, WriterEpoch(7), Lsn(6)), Some(Lsn(5)));
    }

    #[test]
    fn a_kept_position_keeps_only_claims_at_or_below_it() {
        let mut ledger = ServedLedger::replay(&[claim(7, 6), ServedRecord::Kept { db: DB, epoch: WriterEpoch(7), through: Lsn(6) }]);
        assert_eq!(ledger.open(DB).count(), 0);
        ledger.apply(&claim(7, 8));
        assert_eq!(ledger.open(DB).count(), 1, "a claim above the kept position is owed a settlement");
        assert_eq!(ledger.apply(&revoked(7, 7)).map(|incident| incident.claim.position), Some(Lsn(8)));
    }

    #[test]
    fn replay_forgets_only_the_keep_shadowed_by_loss() {
        let keep = ServedRecord::Kept { db: DB, epoch: WriterEpoch(7), through: Lsn(6) };
        let loss = revoked(7, 7);
        let mut left = ServedLedger::replay(&[claim(7, 6), keep, loss]);
        let mut right = ServedLedger::replay(&[claim(7, 6), loss, keep]);
        let stale = ServedRecord::Kept { db: DB, epoch: WriterEpoch(7), through: Lsn(8) };
        for record in [stale, claim(7, 7), claim(7, 8), loss, claim(9, 8)] {
            assert_eq!(left.apply(&record), right.apply(&record));
            for ledger in [&left, &right] {
                assert_eq!(ledger.above_loss(DB, WriterEpoch(7), Lsn(8)), Some(Lsn(7)));
                assert_eq!(ledger.above_loss(DB, WriterEpoch(9), Lsn(8)), None);
                assert!(!ledger.open(DB).any(|tail| tail.epoch() == WriterEpoch(7)));
            }
        }
        assert_eq!(left.incidents().len(), 1);
        assert_eq!(left.incidents(), right.incidents());
        assert_eq!(left.open(DB).next().unwrap().epoch(), WriterEpoch(9));
    }

    #[test]
    fn equal_closed_claims_separate_on_a_late_raise() {
        let keep = ServedRecord::Kept { db: DB, epoch: WriterEpoch(7), through: Lsn(6) };
        let mut kept = ServedLedger::replay(&[claim(7, 6), keep]);
        let mut lost = ServedLedger::replay(&[claim(7, 6), revoked(7, 6)]);
        assert_eq!(kept.open_databases(), lost.open_databases());
        assert_eq!(kept.incidents(), lost.incidents());
        assert_eq!(kept.apply(&claim(7, 7)), None);
        assert_eq!(kept.open_databases(), vec![DB]);
        assert_eq!(lost.apply(&claim(7, 7)).unwrap().frontier, Lsn(6));
        assert!(lost.open_databases().is_empty());
    }

}
