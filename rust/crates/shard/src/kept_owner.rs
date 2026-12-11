//! Authenticated cell-owner evidence for the kept events an inherited mask ends (SHARD-v2 R44, R52, R53).
//!
//! An erase by unit an owner inherits (the family root issued it, no member's resolution is its record) ends counted events
//! the owner's own fold never saw as an erase of rows: each ended version a kept total counts is one
//! [`KeptEvent`](rtdb_index::kept_total::KeptEvent), and it settles into the partial of the shard that owns the row's cell at
//! the erase's cut, exactly once ([`DbHead::settle_kept_event`]). Which shard that is comes from the durable placement alone:
//! [`CellOwnerEvidence`] reads the owner of the cell at the cut, and the owner just before it, from the `Place` records the
//! map folded ([`ShardPlacement::owner_at`]), so a retained owner, a moved owner and a receiver all name the same one, and the
//! evidence survives a handoff because the map does. [`settle_inherited`] authenticates the event against it before it settles
//! anything: the event's database, its ending version and its owner must be the evidence's, and its expiry evidence must show
//! the row unexpired at the cut.

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{head::HeadState, history::{DbHead, MaskedRow, ShardPlacement}};
use rtdb_index::kept_total::KeptEvent;
use rtdb_value::{cell::Cell, coord::{Cut, TimedCut}, error::{Anomaly, Result}, timestamp::Timestamp};

/// Who owns a cell at an erase's cut, and who owned it just before (SHARD-v2 R57 §2, R52): the evidence an inherited mask's
/// kept events settle under. A cell is never owned by two shards at one cut, so the evidence names one owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellOwnerEvidence {
    /// The database the erase's record lives in.
    pub database: [u8; 16],
    /// The version of the erase's record: the cut.
    pub at: u64,
    /// The shard that owns the cell at `at`.
    pub owner: ShardId,
    /// The shard that owned it at `at - 1`, when it was another: the giver of a `Place` at `at`, whose retained cut the
    /// erase also masks.
    pub predecessor: Option<ShardId>,
}

impl CellOwnerEvidence {
    /// The evidence for `cell` at the cut `at` of `database`'s log, from `placement` alone: no shard is woken and no member's
    /// resolution is read. Refused `PLACEMENT_TRIMMED` where the map no
    /// longer holds the cut.
    pub fn at_cut(placement: &ShardPlacement, database: [u8; 16], cell: Cell, at: u64) -> Result<Self> {
        let owner = placement.owner_at(cell, at)?.shard;
        let predecessor = match at.checked_sub(1) {
            Some(before) => Some(placement.owner_at(cell, before)?.shard).filter(|shard| *shard != owner),
            None => None,
        };
        Ok(Self { database, at, owner, predecessor })
    }

    /// The global coordinate the ending applies at, `time` its instant: the version and time every settlement under this
    /// evidence is admitted at (SHARD-v2 V11, R70), whatever the settling owner's own data head.
    pub fn applying(&self, time: Timestamp) -> TimedCut {
        TimedCut { basis: Cut::new(self.database, self.at), system_time: time }
    }

    /// [`Self::authenticates`], and the event's expiry evidence must show the row unexpired at the cut's time `time`: a row
    /// expired there is the expiry fold's to count, never an erase's.
    pub fn authenticates_at(&self, event: &KeptEvent, time: Timestamp) -> Result<()> {
        self.authenticates(event)?;
        if !event.unexpired_at(time.0) {
            return Err(forged("A kept event's expiry evidence shows the row expired at its ending cut"));
        }
        Ok(())
    }

    /// Refuses `event` unless it is the ending this evidence names (SHARD-v2 R44): the record's database and version, and the
    /// owner of the row's cell there. Anything else is a forged identity.
    pub fn authenticates(&self, event: &KeptEvent) -> Result<()> {
        if event.database != self.database || event.ended_at != self.at {
            return Err(forged("A kept event names another ending record than the cell-owner evidence"));
        }
        if event.owner != self.owner.0 {
            return Err(forged("A kept event names another owner than the row's cell has at its cut"));
        }
        Ok(())
    }
}

/// What settling one inherited kept event at `shard` did.

pub enum InheritedSettlement {
    /// The event settled into `shard`'s partial: the head after it.
    Settled(DbHead),
    /// The partial held the event already: nothing changed.
    Held,
    /// Another shard owns the row's cell at the cut: it settles the event, never `shard`.
    Foreign { owner: ShardId },
}

/// Settles `event`, one counted event an inherited mask ended at the cut `evidence` names, into `meta`, the head of `shard`
/// (SHARD-v2 R44, R52, R53), once. The event is authenticated against the cell-owner evidence and against the cut's time
/// `time` (a row expired there is the expiry fold's to count) before anything is settled; an event another shard owns settles
/// nothing here, and one the partial's settle-once ledger holds settles nothing again.
pub fn settle_inherited(
    meta: &DbHead, shard: ShardId, evidence: &CellOwnerEvidence, event: &KeptEvent, time: Timestamp, floor: Timestamp,
) -> Result<InheritedSettlement> {
    evidence.authenticates_at(event, time)?;
    if evidence.owner != shard {
        return Ok(InheritedSettlement::Foreign { owner: evidence.owner });
    }
    if meta.kept_event_settled(event) {
        return Ok(InheritedSettlement::Held);
    }
    // Admitted at the ending's own global coordinate (SHARD-v2 V11, R70): an idle owner's data head can lie below it.
    meta.settle_kept_event_at(event, evidence.applying(time), floor).map(InheritedSettlement::Settled)
}

/// Settles the counted rows an inherited mask's record at the version `at` ends into `shard`'s head (SHARD-v2 R44, R52, R53),
/// from the payload-free evidence the owners captured before the mask applied and the record carries
/// ([`rtdb_fold_persisted::sections::LineageMask::rows`]). Each row's owner is read from the durable placement at the cut
/// ([`CellOwnerEvidence::at_cut`]), and each counted event, one per kept-total projection counting the row, settles through
/// [`settle_inherited`] and so the (event, place) settle-once ledger: a row another shard owns settles there, a row of another
/// table generation is no section's here, and applied again (a replay, a repeated mask, a handoff's carry) it settles nothing.
/// A grouped projection settles the row's payload-free group and coefficients the evidence carries
/// ([`rtdb_fold_persisted::history::MaskedGroup`]) into the owner's grouped residue under the same ledger. A row the mask finds
/// expired is no erase's to count: its expiry-folding projections transfer its expiry contribution once, and the event identity
/// is the expiry sweep's own, so a sweep that already folded it settles nothing again. A record that carries no rows, as one at
/// a database of one shard, leaves the head as it was.
pub fn settle_masked_rows(head: HeadState, shard: ShardId, at: u64, rows: &[MaskedRow]) -> Result<HeadState> {
    if rows.is_empty() {
        return Ok(head);
    }
    let database = head.cut().basis.database_id();
    let time = head.meta.census_fold().moment_time();
    let floor = head.catalog().fold().read_floor();
    let meta = settle_masked_meta(&head.meta, shard, database, at, time, floor, rows)?;
    Ok(head.with_meta(std::sync::Arc::new(meta)))
}

/// [`settle_masked_rows`] over a head's metadata: `database` is the cut's database, `at` the mask record's version and `time`
/// the instant the mask took effect.
pub fn settle_masked_meta(
    meta: &DbHead, shard: ShardId, database: [u8; 16], at: u64, time: Timestamp, floor: Timestamp, rows: &[MaskedRow],
) -> Result<DbHead> {
    let mut meta = DbHead::clone(meta);
    for row in rows {
        if meta.table(&row.table).map(|definition| definition.generation) != Some(row.generation) {
            continue;
        }
        let evidence = CellOwnerEvidence::at_cut(meta.shard_placement(), database, row.cell, at)?;
        if shard != evidence.owner {
            continue;
        }
        for projection in &row.projections {
            let event = row.event(database, at, evidence.owner.0, *projection);
            match row.group(projection) {
                Some(grouped) if event.unexpired_at(time.0) => {
                    evidence.authenticates_at(&event, time)?;
                    meta = meta.settle_erased_contribution_at(&event, &grouped.group.contribution(*projection, false), evidence.applying(time), floor)?;
                }
                Some(grouped) if grouped.expiry_folded => {
                    evidence.authenticates(&event)?;
                    meta = meta.settle_expiry_contribution_at(
                        &event, &grouped.group.contribution(*projection, true), time, evidence.applying(time), floor,
                    )?;
                }
                Some(_) => {}
                None if event.unexpired_at(time.0) => {
                    if let InheritedSettlement::Settled(settled) = settle_inherited(&meta, shard, &evidence, &event, time, floor)? {
                        meta = settled;
                    }
                }
                None => {}
            }
        }
        // The count-only expiry folds of a row the mask finds expired (R44): settled once at the owner of its cell.
        meta = meta.settle_inherited_expiry(shard, at, time, row, TimedCut { basis: Cut::new(database, at), system_time: time }, floor)?;
    }
    Ok(meta)
}

fn forged(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_tx::errors::KEPT_EVENT_FORGED, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::cell::Cell;

    fn event(owner: u32) -> KeptEvent {
        KeptEvent {
            database: [1; 16], ended_at: 9, owner, table: rtdb_value::id::TableRef::new("app", "rows"), generation: 1,
            projection: [7; 32], place: b"eu".to_vec(), row: [5; 16], version: (100, 8, 3), deadline: Some(500),
        }
    }

    /// SHARD-v2 R44, R52, R53 (unrun): the evidence authenticates exactly the ending it names, and an expired row is refused.
    #[test]
    fn cell_owner_evidence_authenticates_only_the_ending_it_names() {
        let evidence = CellOwnerEvidence { database: [1; 16], at: 9, owner: ShardId(2), predecessor: Some(ShardId(1)) };
        evidence.authenticates(&event(2)).unwrap();
        for forged in [
            KeptEvent { database: [2; 16], ..event(2) },
            KeptEvent { ended_at: 8, ..event(2) },
            event(1),
            event(3),
        ] {
            assert_eq!(evidence.authenticates(&forged).unwrap_err().code, rtdb_tx::errors::KEPT_EVENT_FORGED, "{forged:?}");
        }
        let expired = evidence.authenticates_at(&event(2), Timestamp(500));
        assert_eq!(expired.unwrap_err().code, rtdb_tx::errors::KEPT_EVENT_FORGED, "a row expired at the cut is the expiry fold's");
        evidence.authenticates_at(&event(2), Timestamp(499)).unwrap();
    }

    /// SHARD-v2 R44: the rows an inherited mask ends settle from the payload-free evidence captured before it, once per
    /// (event, place): an unexpired row counts once per projection, an expired one is the expiry fold's, a row of another
    /// generation is no section's, another shard's row settles nothing here, and settling again counts nothing. The evidence
    /// carries no content. GUESSED fixture (unrun): a database of one shard, whose placement answers home at every cut.
    #[test]
    fn an_inherited_masks_rows_settle_once_from_evidence_that_carries_no_payload() {
        use rtdb_fold_persisted::meta::BranchTable;
        use rtdb_index::section::SectionKey;
        let table = rtdb_value::id::TableRef::new("app", "rows");
        let base = DbHead::genesis([1; 16]);
        let meta = base
            .advance(rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 5), system_time: Timestamp(100) }).unwrap()
            .record_erase(rtdb_history::erasure_time::legal_erase_by(Timestamp(100))).unwrap()
            .define(table.clone(), BranchTable::default(), Timestamp::MIN).unwrap();
        let generation = meta.table(&table).unwrap().generation;
        let total = |head: &DbHead, projection: u8| head.kept_erased_total(
            &SectionKey { table: table.clone(), generation, identity: [projection; 32] }, b"eu", (Timestamp::MAX, u64::MAX), Timestamp::MAX,
        ).unwrap().count;
        let row = |id: u8, deadline: Option<i64>, generation: u64| MaskedRow {
            table: table.clone(), generation, place: b"eu".to_vec(), cell: Cell::Home, row: [id; 16], version: (90, 4, 1), deadline,
            projections: vec![[7; 32], [8; 32]], groups: Vec::new(),
        };
        // The evidence is owned values: no image, no cell content.
        let evidence = vec![row(1, None, generation), row(2, Some(500), generation), row(3, Some(50), generation), row(4, None, generation + 1)];
        let settle = |head: &DbHead, shard: u32, at: u64| settle_masked_meta(head, ShardId(shard), [1; 16], at, Timestamp(100), Timestamp::MIN, &evidence).unwrap();

        let settled = settle(&meta, 0, 6);
        assert_eq!((total(&settled, 7), total(&settled, 8)), (2, 2), "unexpired rows count once per projection");
        assert!(settled.kept_event_settled(&evidence[1].event([1; 16], 6, 0, [7; 32])));
        assert!(!settled.kept_event_settled(&evidence[2].event([1; 16], 6, 0, [7; 32])), "an expired row is the expiry fold's");
        let again = settle(&settled, 0, 6);
        assert_eq!((total(&again, 7), total(&again, 8)), (2, 2), "a replay counts nothing");
        let remasked = settle(&settled, 0, 9);
        assert_eq!(total(&remasked, 7), 2, "another ending of the same events names the same identities");
        let foreign = settle(&meta, 1, 6);
        assert_eq!(total(&foreign, 7), 0, "another shard owns the cell: nothing settles here");
    }

    /// SHARD-v2 R44, R57 §2: at N > 1 an inherited mask's rows settle at each owner exactly once. Three shards own the cells of
    /// places 1 to 3 and home the rest; every shard's head folds the same record, counts only the rows whose cell it owns at the
    /// cut, the counts add to the rows once (never twice, never lost), and folding the record again, as a replay does, settles
    /// nothing anywhere. GUESSED fixture (unrun): `Place` records at version 10, the mask's record at 12.
    #[test]
    fn an_inherited_masks_rows_settle_once_at_each_of_several_owners_and_a_replay_settles_nothing() {
        use rtdb_fold_persisted::meta::BranchTable;
        use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
        use rtdb_index::section::SectionKey;
        let table = rtdb_value::id::TableRef::new("app", "rows");
        let place = |number: u64, shard: u32| ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: (number << 32).to_be_bytes(), end: Some(((number + 1) << 32).to_be_bytes()) }],
            shard: ShardId(shard), epoch: 1, seat: None,
        };
        let base = DbHead::genesis([1; 16])
            .advance(rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 5), system_time: Timestamp(100) }).unwrap()
            .record_erase(rtdb_history::erasure_time::legal_erase_by(Timestamp(100))).unwrap()
            .define(table.clone(), BranchTable::default(), Timestamp::MIN).unwrap()
            .fold_shard_record(&place(1, 1), 10).unwrap()
            .fold_shard_record(&place(2, 2), 10).unwrap()
            .fold_shard_record(&place(3, 3), 10).unwrap();
        let generation = base.table(&table).unwrap().generation;
        let total = |head: &DbHead| head.kept_erased_total(
            &SectionKey { table: table.clone(), generation, identity: [7; 32] }, b"eu", (Timestamp::MAX, u64::MAX), Timestamp::MAX,
        ).unwrap().count;
        let row = |id: u8, cell: Cell| MaskedRow {
            table: table.clone(), generation, place: b"eu".to_vec(), cell, row: [id; 16], version: (90, 4, 1), deadline: None,
            projections: vec![[7; 32]], groups: Vec::new(),
        };
        let cell = |number: u32, coordinate: u32| Cell::in_place(rtdb_value::id::Place::At(number.to_be_bytes()), coordinate);
        // One row at home, two at shard 1, one at shard 2 and three at shard 3.
        let evidence = vec![
            row(1, Cell::Home), row(2, cell(1, 1)), row(3, cell(1, 2)), row(4, cell(2, 1)), row(5, cell(3, 1)), row(6, cell(3, 2)),
            row(7, cell(3, 3)),
        ];
        let owned = [(0u32, 1u64), (1, 2), (2, 1), (3, 3)];
        assert_eq!(owned.iter().map(|(_, rows)| rows).sum::<u64>(), evidence.len() as u64,"the fixture's owners cover every row once");

        for (shard, expected) in owned {
            let settled = settle_masked_meta(&base, ShardId(shard), [1; 16], 12, Timestamp(100), Timestamp::MIN, &evidence).unwrap();
            assert_eq!(total(&settled), expected, "shard {shard} counts the rows of the cells it owns at the cut, and only those");
            let again = settle_masked_meta(&settled, ShardId(shard), [1; 16], 12, Timestamp(100), Timestamp::MIN, &evidence).unwrap();
            assert_eq!(total(&again), expected, "a replay of the record at shard {shard} settles nothing");
        }
        let none = settle_masked_meta(&base, ShardId(4), [1; 16], 12, Timestamp(100), Timestamp::MIN, &evidence).unwrap();
        assert_eq!(total(&none), 0, "a shard that owns none of the cells settles none");
    }

    /// SHARD-v2 R44, R57 §2 (unrun): an inherited mask's grouped evidence settles at the owner of the row's cell, once. An
    /// unexpired row's payload-free group and coefficients join the owner's live-erase residue, a row the mask finds expired
    /// joins the expiry residue of an expiry-folding total, a shard that does not own the cell settles nothing, and folding the
    /// record again settles nothing. GUESSED fixture (unrun): `Place` at 10 moves place 1's cells to shard 1, the mask's record
    /// is at 12, the mask takes effect at 100.
    #[test]
    fn an_inherited_masks_grouped_rows_settle_their_groups_once_at_the_cell_owner() {
        use rtdb_fold_persisted::{history::MaskedGroup, meta::BranchTable};
        use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
        use rtdb_index::{kept_total::KeptGroup, section::SectionKey};
        use rtdb_value::index_key::{FieldValue, ordered_field, ordered_place};
        let table = rtdb_value::id::TableRef::new("app", "rows");
        let base = DbHead::genesis([1; 16])
            .advance(rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 5), system_time: Timestamp(100) }).unwrap()
            .record_erase(rtdb_history::erasure_time::legal_erase_by(Timestamp(100))).unwrap()
            .define(table.clone(), BranchTable::default(), Timestamp::MIN).unwrap()
            .fold_shard_record(&ShardRecord::Place {
                places: vec![PlaceRange::Cells { start: (1u64 << 32).to_be_bytes(), end: Some((2u64 << 32).to_be_bytes()) }],
                shard: ShardId(1), epoch: 1, seat: None,
            }, 10).unwrap();
        let generation = base.table(&table).unwrap().generation;
        let (kept, folded) = ([7; 32], [9; 32]);
        let group = |amount: i128| {
            let mut key = ordered_place(b"eu");
            assert!(ordered_field(&FieldValue::Int64(3), &mut key));
            KeptGroup::new(key, vec![amount]).unwrap()
        };
        let cell = Cell::in_place(rtdb_value::id::Place::At(1u32.to_be_bytes()), 1);
        let row = |id: u8, deadline: Option<i64>, amount: i128| MaskedRow {
            table: table.clone(), generation, place: b"eu".to_vec(), cell, row: [id; 16], version: (90, 4, 1), deadline,
            projections: vec![kept, folded],
            groups: vec![
                MaskedGroup { projection: kept, expiry_folded: false, group: group(amount) },
                MaskedGroup { projection: folded, expiry_folded: true, group: group(amount) },
            ],
        };
        // Row 1 is live at the mask, row 2 expired at 50, before it.
        let evidence = vec![row(1, None, 5), row(2, Some(50), 11)];
        let read = |head: &DbHead, identity: [u8; 32]| head.grouped_carries_at(
            &SectionKey { table: table.clone(), generation, identity }, &group(0).key()[..], head.head(), Timestamp::MAX, 1,
        ).unwrap().0;
        let settle = |head: &DbHead, shard: u32| settle_masked_meta(head, ShardId(shard), [1; 16], 12, Timestamp(100), Timestamp::MIN, &evidence).unwrap();

        let owner = settle(&base, 1);
        let wide = |rows: i64, sum: i128| rtdb_index::section::Summary { rows, length: 0, sums: vec![sum] }.widen();
        assert_eq!(read(&owner, kept), wide(1, 5),
            "the live row's group joins the kept total's erase residue; the expired one is no erase's");
        assert_eq!(read(&owner, folded), wide(2, 16),
            "the folding total keeps the live row's erase and the expired row's expiry, each once");
        let again = settle(&owner, 1);
        assert_eq!((read(&again, kept), read(&again, folded)), (read(&owner, kept), read(&owner, folded)), "a replay settles nothing");
        let home = settle(&base, 0);
        assert_eq!((read(&home, kept).rows, read(&home, folded).rows), (0, 0), "a shard that does not own the cell settles nothing");
    }
}
