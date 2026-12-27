//! RTDB's durable served claims and revocations, folded in the order each node records them.
//! The loss frontier and the surviving claim follow `RTDB.Log.Served`.
//!
//! A process that reads a segment before its end is recorded counts keepers'
//! answers without the loss certificate, so it may count a store a later
//! declared loss revokes. The claim is the highest position served on the
//! segment. Every lower position is implied by it (`covered_iff`,
//! `Frontier.implied_survives`). The one written line of Lean's settlement
//! writer reduces to the standing position and the end that can still
//! change a future answer. The ordered feed holds revoked claims.
//!
//! **The served log.** The claim cannot live in the segment it is about: the
//! loss that revokes it revokes that segment's stores too. A reader keeps its
//! claims in a Logkeeper database of its own, whose records are
//! [`ServedRecord`]s: a [`ServedRecord::Claim`] is appended before the
//! position is served (write-ahead), a [`ServedRecord::Kept`] when the
//! segment's surviving end keeps every claim through a position, and a
//! [`ServedRecord::Revoked`] whenever a declared loss ends the segment. Each
//! record carries what it decided, so the Fold, not the settler, judges every
//! claim, including one served after the settlement was decided and before
//! its record was appended: a `Kept` keeps only claims at or below its
//! position, and a loss is judged by `lossVerdict` on whatever claim stands,
//! then on every later one (Phase 21 lane 09 H11a). The reader's state is the
//! Fold of those records ([`ServedLedger`], Lean `servedRun` =
//! `Fold.machine step`), and its incidents are that Fold's: one per revoked
//! claim (`served_run_once`), raised by the `Revoked` record over a claim
//! above its frontier, or by a `Claim` above a frontier already recorded
//! (`claim_above_loss`). A process that restarts
//! replays its log and continues; the replay raises exactly the incidents the
//! log holds and the continuation raises only new ones (`served_restart`,
//! from `Fold.machine_checkpoint`). A `Revoked` record appended twice (an
//! ambiguous append sent again) raises nothing the second time
//! (`loss_once`).
//!
//! Format: one record per log record, `SERVED_FORMAT ‖ kind ‖ fields`, fixed
//! width, little endian. It is the only format: there is no earlier durable
//! form to decode.
//!
//! **Where a segment's end is read.** [`TailEnd::of`] judges a checked head,
//! and [`TailEnd::of_predecessor`] a genesis predecessor read while walking
//! the head's lineage back to the served segment
//! ([`TailEnd::Before`]). A loss rewinds positions to its frontier, so a later
//! segment's base says nothing about an earlier segment's end unless it
//! names that segment directly: only the segment's own recorded end (its
//! successor's `Predecessor::Segment`, a park's sealed checkpoint), a loss
//! certificate naming it, or a seal of it judges a claim. Everything else
//! sends the walk one segment further back.
//!
//! A holder of the loss certificate never counts a revoked store
//! (`Append.holder_counts_no_revoked_store`): it reads the lost segment only
//! through the `End` ([`logkeeper_contract::AppendExpectation::settle`]).

use logkeeper_contract::{DbId, Head, Predecessor, SegmentGenesis, SegmentHeader, SegmentId};
#[cfg(test)]
use logkeeper_contract::RootBasis;

#[allow(clippy::indexing_slicing, reason = "The record layout fixes each field's bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod codec;
#[allow(clippy::indexing_slicing, reason = "Each loop stops at the input length.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod rows;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tail_end;

use rows::{each_once, span};
pub use rows::{RevocationIncident, ServedClaim};
pub(super) use rows::{ServedLedger, ServedRecord, ServedTail};
pub(super) use tail_end::{TailEnd, TailSettled};

impl TailEnd {
    /// The end of `segment` as the checked head `head` records it.
    ///
    /// - `Hot` naming `segment`: open.
    /// - any other `Hot`: what its genesis predecessor says
    ///   ([`Self::of_predecessor`]).
    /// - `Cold`, and an `End` by declared loss, split, or a terminal seal of
    ///   a parked head: what its root basis says ([`Self::in_basis`]).
    /// - `End` by a terminal seal of a `Hot` head: the fenced final segment
    ///   recovered every acknowledged position, so a claim on it survives;
    ///   another segment is judged by that segment's predecessor.
    pub fn of(segment: SegmentId, head: &Head) -> Self {
        Self::in_head(segment, head, SegmentGenesis::id, SegmentHeader::id, Vec::clone)
    }

    /// The end of `segment` as a genesis predecessor records it.
    ///
    /// - `Segment` naming `segment`: its recorded end.
    /// - `Segment` naming another: further back, at that segment.
    /// - `Checkpoint` (a wake from a park): the park's checkpoint
    ///   ([`TailEnd::in_checkpoint`]).
    /// - `Root` (a wake from a loss or a fork): its basis.
    /// - `Empty`: the lineage starts here.
    pub fn of_predecessor(segment: SegmentId, predecessor: &Predecessor) -> Self {
        Self::in_predecessor(segment, predecessor, SegmentHeader::id, Vec::clone)
    }

    /// The end of `segment` as a root basis records it.
    ///
    /// - `Lost` with a certificate naming `segment`: that loss's frontier,
    ///   the same frontier [`logkeeper_contract::LostClaim::covered`] is computed over by
    ///   [`logkeeper_contract::claim_survives_loss`].
    /// - `Lost` naming another segment, over a `Sealed` checkpoint of
    ///   `segment`: its recorded end. The lost segment had replaced it, and
    ///   its keepers may all be gone.
    /// - `Lost` naming another segment: further back, at the lost segment.
    /// - `Checkpoint`: [`TailEnd::in_checkpoint`].
    /// - `Empty`, `Fork`: the lineage starts here.
    #[cfg(test)]
    pub fn of_basis(segment: SegmentId, basis: &RootBasis) -> Self {
        Self::in_basis(segment, basis, SegmentHeader::id, Vec::clone)
    }
}

/// The most segments a lineage walk reads back from a head before it leaves
/// the claim open for the next settlement.
pub const MAX_LINEAGE_WALK: usize = 64;

impl ServedTail {
    /// Judges `end` on the standing claim, changing nothing: what the record
    /// to append says. `Before` and `Unrelated` leave it open (the walk is the
    /// caller's I/O). A loss is always recorded as `Revoked { frontier }`,
    /// whatever claim stands now: the Fold judges the claim standing when the
    /// record is applied (`lossVerdict`), not the one judged here.
    pub fn judge(&self, end: &TailEnd) -> TailSettled {
        end.judged_for(self.is_final(), self.standing())
    }
}

impl Default for ServedLedger {
    fn default() -> Self { Self::empty() }
}

impl ServedLedger {
    /// The tails of `db` still owed a settlement.
    pub fn open(&self, db: DbId) -> impl Iterator<Item = &ServedTail> {
        let (first, last) = span(db.0);
        self.tails.range(first..=last).filter_map(|(_, row)| row.open())
    }

    /// Every database with a tail still owed a settlement.
    pub fn open_databases(&self) -> Vec<DbId> {
        let rows: Vec<u128> = self.tails.iter().filter_map(|((db, _), row)| row.open().map(|_| *db)).collect();
        each_once(&rows).into_iter().map(DbId).collect()
    }

    /// The record that settles `tail` of `db` by `end`, if `end` decides it.
    pub fn settlement(db: DbId, tail: &ServedTail, end: &TailEnd) -> Option<ServedRecord> {
        let segment = tail.segment();
        tail.judge(end).recorded(
            |through| ServedRecord::Kept { db, segment, through },
            |frontier| ServedRecord::Revoked { db, segment, frontier },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{DbId, Head, Predecessor, RevocationIncident, RootBasis, SegmentId, ServedClaim, ServedLedger, ServedRecord, ServedTail, TailEnd, TailSettled};
    use logkeeper_contract::Lsn;
    use super::codec::SERVED_FORMAT;

    const DB: DbId = DbId(3);

    fn claim(segment: u128, position: u64) -> ServedRecord {
        ServedRecord::Claim { db: DB, segment: SegmentId(segment), base: Lsn(1), position: Lsn(position) }
    }

    fn revoked(segment: u128, frontier: u64) -> ServedRecord {
        ServedRecord::Revoked { db: DB, segment: SegmentId(segment), frontier: Lsn(frontier) }
    }

    #[test]
    fn every_record_round_trips_and_no_other_format_decodes() {
        for record in [claim(7, 8), ServedRecord::Kept { db: DB, segment: SegmentId(7), through: Lsn(8) }, revoked(7, 5)] {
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
            RevocationIncident { db: DB, segment: SegmentId(7), claim: ServedClaim { position: Lsn(8) }, frontier: Lsn(5) };
        assert_eq!(ledger.apply(&revoked(7, 5)), Some(incident));
        assert_eq!(ledger.apply(&revoked(7, 5)), None, "a Revoked appended twice raises once (loss_once)");
        assert_eq!(ledger.claim(DB, SegmentId(7), Lsn(1), Lsn(9)), None, "a revoked tail takes no claim");
        assert_eq!(ledger.incidents(), &[incident]);
    }

    #[test]
    fn a_revoked_tail_takes_no_claim_yet_its_loss_still_bounds_every_position() {
        let mut ledger = ServedLedger::replay(&[claim(7, 8)]);
        assert_eq!(ledger.above_loss(DB, SegmentId(7), Lsn(9)), None, "no loss recorded: nothing bounds a position");
        ledger.apply(&revoked(7, 5));
        assert_eq!(ledger.claim(DB, SegmentId(7), Lsn(1), Lsn(9)), None);
        assert_eq!(ledger.above_loss(DB, SegmentId(7), Lsn(9)), Some(Lsn(5)), "above the frontier: not to be served");
        assert_eq!(ledger.above_loss(DB, SegmentId(7), Lsn(5)), None, "at or below the frontier the store kept it");
        assert_eq!(ledger.above_loss(DB, SegmentId(9), Lsn(9)), None, "another segment has no loss");
    }

    #[test]
    fn first_loss_before_any_claim_already_bounds_service_and_survives_replay() {
        let segment = SegmentId(7);
        let other = DbId(4);
        let mut ledger = ServedLedger::replay(&[revoked(7, 5), revoked(7, 9)]);
        assert_eq!(ledger.above_loss(DB, segment, Lsn(8)), Some(Lsn(5)));
        assert_eq!(ledger.above_loss(other, segment, Lsn(8)), None);
        assert!(ledger.open_databases().is_empty());
        assert_eq!(ledger.apply(&claim(7, 5)), None);
        assert_eq!(ledger.apply(&ServedRecord::Kept { db: DB, segment, through: Lsn(9) }), None);
        assert!(ledger.open_databases().is_empty());
        let crossing = ledger.claim(DB, segment, Lsn(1), Lsn(8)).unwrap();
        let incident = RevocationIncident {
            db: DB, segment, claim: ServedClaim { position: Lsn(8) }, frontier: Lsn(5),
        };
        assert_eq!(ledger.apply(&crossing), Some(incident));
        assert_eq!(ledger.apply(&crossing), None);
        assert_eq!(ledger.incidents(), &[incident]);
        let other_claim = ledger.claim(other, segment, Lsn(2), Lsn(8)).unwrap();
        assert_eq!(ledger.apply(&other_claim), None);
        assert_eq!(ledger.open_databases(), vec![other]);
        assert_eq!(ledger.open(other).next().unwrap().base(), Lsn(2));
        let other_loss = ServedRecord::Revoked { db: other, segment, frontier: Lsn(5) };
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
        assert_eq!(after.open(DB).map(ServedTail::segment).collect::<Vec<_>>(), vec![SegmentId(9)]);
    }

    #[test]
    fn a_claim_implied_by_the_kept_one_appends_nothing() {
        let ledger = ServedLedger::replay(&[claim(7, 9)]);
        assert_eq!(ledger.claim(DB, SegmentId(7), Lsn(1), Lsn(4)), None);
        assert_eq!(ledger.claim(DB, SegmentId(7), Lsn(1), Lsn(9)), None);
        assert_eq!(ledger.claim(DB, SegmentId(7), Lsn(1), Lsn(10)), Some(claim(7, 10)));
    }

    #[test]
    fn an_end_that_keeps_the_claim_is_final() {
        let mut ledger = ServedLedger::replay(&[claim(7, 9)]);
        let tail = *ledger.open(DB).next().unwrap();
        assert_eq!(tail.judge(&TailEnd::Through { end: Lsn(8) }), TailSettled::Open, "an end below the claim leaves it");
        assert_eq!(tail.judge(&TailEnd::Unrelated), TailSettled::Open);
        let kept = ServedLedger::settlement(DB, &tail, &TailEnd::Through { end: Lsn(9) }).unwrap();
        assert_eq!(kept, ServedRecord::Kept { db: DB, segment: SegmentId(7), through: Lsn(9) });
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
            RevocationIncident { db: DB, segment: SegmentId(7), claim: ServedClaim { position: Lsn(8) }, frontier: Lsn(7) };
        assert_eq!(ledger.apply(&settled), Some(incident));
        assert_eq!(ledger.incidents(), &[incident]);
    }

    #[test]
    fn a_claim_above_a_recorded_loss_raises_its_incident_at_once() {
        let mut ledger = ServedLedger::replay(&[claim(7, 6), revoked(7, 7)]);
        assert!(ledger.incidents().is_empty(), "the loss keeps the claim at 6");
        assert_eq!(ledger.apply(&claim(7, 7)), None, "a claim at the frontier stands");
        let above = ledger.claim(DB, SegmentId(7), Lsn(1), Lsn(8)).unwrap();
        let incident =
            RevocationIncident { db: DB, segment: SegmentId(7), claim: ServedClaim { position: Lsn(8) }, frontier: Lsn(7) };
        assert_eq!(ledger.apply(&above), Some(incident));
        assert_eq!(ledger.apply(&revoked(7, 7)), None, "a loss is recorded once");
        assert_eq!(ledger.incidents(), &[incident]);
    }

    #[test]
    fn replay_of_the_loss_and_crossing_claim_preserves_one_incident() {
        let prefix = [claim(7, 5), revoked(7, 5), claim(7, 6)];
        let mut ledger = ServedLedger::replay(&prefix);
        let expected = RevocationIncident {
            db: DB, segment: SegmentId(7), claim: ServedClaim { position: Lsn(6) }, frontier: Lsn(5),
        };
        for event in prefix {
            assert_eq!(ledger.apply(&event), None);
        }
        assert_eq!(ledger.incidents(), &[expected]);
        assert_eq!(ledger.above_loss(DB, SegmentId(7), Lsn(5)), None);
        assert_eq!(ledger.above_loss(DB, SegmentId(7), Lsn(6)), Some(Lsn(5)));
    }

    #[test]
    fn a_kept_position_keeps_only_claims_at_or_below_it() {
        let mut ledger = ServedLedger::replay(&[claim(7, 6), ServedRecord::Kept { db: DB, segment: SegmentId(7), through: Lsn(6) }]);
        assert_eq!(ledger.open(DB).count(), 0);
        ledger.apply(&claim(7, 8));
        assert_eq!(ledger.open(DB).count(), 1, "a claim above the kept position is owed a settlement");
        assert_eq!(ledger.apply(&revoked(7, 7)).map(|incident| incident.claim.position), Some(Lsn(8)));
    }

    #[test]
    fn replay_forgets_only_the_keep_shadowed_by_loss() {
        let keep = ServedRecord::Kept { db: DB, segment: SegmentId(7), through: Lsn(6) };
        let loss = revoked(7, 7);
        let mut left = ServedLedger::replay(&[claim(7, 6), keep, loss]);
        let mut right = ServedLedger::replay(&[claim(7, 6), loss, keep]);
        let stale = ServedRecord::Kept { db: DB, segment: SegmentId(7), through: Lsn(8) };
        for record in [stale, claim(7, 7), claim(7, 8), loss, claim(9, 8)] {
            assert_eq!(left.apply(&record), right.apply(&record));
            for ledger in [&left, &right] {
                assert_eq!(ledger.above_loss(DB, SegmentId(7), Lsn(8)), Some(Lsn(7)));
                assert_eq!(ledger.above_loss(DB, SegmentId(9), Lsn(8)), None);
                assert!(!ledger.open(DB).any(|tail| tail.segment() == SegmentId(7)));
            }
        }
        assert_eq!(left.incidents().len(), 1);
        assert_eq!(left.incidents(), right.incidents());
        assert_eq!(left.open(DB).next().unwrap().segment(), SegmentId(9));
    }

    #[test]
    fn equal_closed_claims_separate_on_a_late_raise() {
        let keep = ServedRecord::Kept { db: DB, segment: SegmentId(7), through: Lsn(6) };
        let mut kept = ServedLedger::replay(&[claim(7, 6), keep]);
        let mut lost = ServedLedger::replay(&[claim(7, 6), revoked(7, 6)]);
        assert_eq!(kept.open_databases(), lost.open_databases());
        assert_eq!(kept.incidents(), lost.incidents());
        assert_eq!(kept.apply(&claim(7, 7)), None);
        assert_eq!(kept.open_databases(), vec![DB]);
        assert_eq!(lost.apply(&claim(7, 7)).unwrap().frontier, Lsn(6));
        assert!(lost.open_databases().is_empty());
    }

    fn certificate(segment: u128) -> logkeeper_contract::LossCertificate {
        logkeeper_contract::LossCertificate {
            segment: SegmentId(segment),
            round: 1,
            members: Vec::new(),
            evidence: logkeeper_contract::LossEvidence { keepers: Vec::new(), statement: bytes::Bytes::new() },
            fences: logkeeper_contract::FenceCertificate::default(),
        }
    }

    #[test]
    fn a_basis_born_on_a_loss_names_its_frontier_only_for_the_lost_segment() {
        let lost = |segment| RootBasis::Lost { durable: logkeeper_contract::DurablePoint::Empty, certificate: certificate(segment) };
        assert_eq!(TailEnd::of_basis(SegmentId(7), &lost(7)), TailEnd::Lost { frontier: Lsn(0) });
        assert_eq!(
            TailEnd::of_basis(SegmentId(7), &lost(6)),
            TailEnd::Before { segment: SegmentId(6), members: Vec::new() },
            "a loss of another segment sends the walk to that segment",
        );
        assert_eq!(TailEnd::of_basis(SegmentId(7), &RootBasis::Empty), TailEnd::Unrelated);
    }

    #[test]
    fn a_cold_head_born_on_a_loss_settles_by_its_frontier() {
        let cold = Head::Cold(logkeeper_contract::ColdImage {
            root: bytes::Bytes::new(),
            cut: logkeeper_contract::Cut { through: Lsn(0), chain: logkeeper_contract::EMPTY_CHAIN, last_masking: Lsn(0) },
            basis: RootBasis::Lost { durable: logkeeper_contract::DurablePoint::Empty, certificate: certificate(7) },
        });
        assert_eq!(TailEnd::of(SegmentId(7), &cold), TailEnd::Lost { frontier: Lsn(0) });
    }

    #[test]
    fn a_predecessor_names_the_end_only_of_its_own_segment() {
        let predecessor = |id| Predecessor::Segment {
            id: SegmentId(id),
            base: Lsn(1),
            end: Lsn(20),
            members: Vec::new(),
            chain: logkeeper_contract::EMPTY_CHAIN,
            seal: None,
            fence: logkeeper_contract::FenceCertificate::default(),
            checkpoint: None,
            header: Box::new(logkeeper_contract::SegmentHeader {
                format: logkeeper_contract::LOG_FORMAT,
                db: logkeeper_contract::DbRef {
                    cell: logkeeper_contract::CellId::new("c").unwrap(),
                    pool: logkeeper_contract::PoolId::new(
                        logkeeper_contract::DomainId::new("domain").unwrap(), logkeeper_contract::PoolName::new("p").unwrap(),
                    ),
                    db: logkeeper_contract::DbId(7),
                },
                feed_key: logkeeper_contract::FeedKey::default(),
                writer: [1; 32],
                writer_node: logkeeper_contract::NodeId(2),
                writer_binding: [0; 32],
                segment_key: [5; 32],
                base: Lsn(1),
                predecessor_digest: [0; 32],
                members: Vec::new(),
                masking_base: Lsn(0),
                nonce: id,
                last_allowed: Lsn(100),
                admission: 0,
                quiet_ms: 0,
            }),
        };
        assert_eq!(TailEnd::of_predecessor(SegmentId(7), &predecessor(7)), TailEnd::Through { end: Lsn(20) });
        assert_eq!(
            TailEnd::of_predecessor(SegmentId(7), &predecessor(8)),
            TailEnd::Before { segment: SegmentId(8), members: Vec::new() },
            "a later segment's base is no end of an earlier one: a loss rewinds positions",
        );
        assert_eq!(TailEnd::of_predecessor(SegmentId(7), &Predecessor::Empty), TailEnd::Unrelated);
    }
}
