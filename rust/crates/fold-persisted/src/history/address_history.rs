#[path = "address_history_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod address_history_step;

use std::{ops::{Bound, RangeBounds, RangeInclusive}, sync::Arc};

use prost::Message;
use rtdb_history::change_positions::HashRangeIndex;
use rtdb_typed::changes::{KeySelector, WriterChangeCursor, lanes::Lane};
use rtdb_value::{ coord::{Cut, Version}, error::Result, id::{Iid, TableRef}, schema::{Schema, SchemaId},
};
use rtdb_domain::{
    cell::KeyHashRange,
};

use crate::{
    meta::Map, proto,
    schemas::{ROW_ADDRESS_HISTORY_ID, ROW_ADDRESS_HISTORY_NAME},
    sections::{KeyedRowAddress, RowAddresses},
};

use super::{signed_line, signers::{self, Continuation}};

type Position = (Version, [u8; 32]);
type PlacePostings = Map<Iid, HashRangeIndex<Position>>;

/// Signed addresses on this owner's version line, independent of its row images and retained log entries.
#[derive(Clone, Debug, Default)]
pub(crate) struct RowAddressHistory {
    /// The first version from which every commit signed its addresses. None before the schema is admitted.
    signed_from: Option<Version>,
    /// The databases this line continues, oldest first. A record keeps the id of the database whose log signed it.
    continued: Vec<Continuation>,
    commits: Map<Version, Arc<RowAddresses>>,
    keyed: Map<TableRef, Map<KeySelector, PlacePostings>>,
    /// The address of each erase of a row, by the row's table and place. It can leave a column out, and then no posting of the
    /// column names the erase.
    erases: Map<TableRef, Map<Iid, Map<(Version, [u8; 32]), ()>>>,
}

impl RowAddressHistory {
    /// The history of a line whose writer signs every commit after `head` and after the cut at `birth` that it inherits.
    pub(crate) fn begun(head: Version, birth: Version) -> Result<Self> {
        let from = signed_line::begun(head.0, birth.0)
            .ok_or_else(|| super::invalid("The version line has no version left to sign"))?;
        Ok(Self { signed_from: Some(Version(from)), ..Self::default() })
    }

    /// What a fork inherits at `birth`: that its writer signs. The addresses are the parent's, and none is carried.
    pub(crate) fn born(&self, birth: Version) -> Result<Self> {
        match address_history_step::fork_line(self.signed_from.is_some(), birth.0) {
            Some((head, inherited)) => Self::begun(Version(head), Version(inherited)),
            None => Ok(Self::default()),
        }
    }

    /// The same line continued by another database after `cut`, which `previous` signed until then.
    pub(crate) fn continued_after(&mut self, previous: [u8; 16], cut: Version) -> Result<()> {
        let possible = self.signed_from.map(|from| signed_line::possible(from.0, cut.0, 0, 0));
        if !address_history_step::can_continue(possible) {
            return Err(super::invalid("The continued line signs from a version past its cut"));
        }
        // A replacement that committed nothing signed nothing.
        if address_history_step::add_turn(self.signed_from.is_some(), signers::takes_turn(&self.continued, cut)) {
            self.continued.push(Continuation { database: previous, through: cut });
        }
        Ok(())
    }

    pub(crate) fn signed_from(&self) -> Option<Version> { self.signed_from }

    /// Whether every commit at or after `first` signed its addresses. A record that is no commit signs none:
    /// `IndexHead::address_coverage` counts those too.
    pub(crate) fn covers(&self, first: Version) -> bool {
        signed_line::covers(self.signed_from.map(|from| from.0), first.0)
    }

    /// The database whose log signed the commit at `version` of the line that `current` holds now.
    fn signer(&self, version: Version, current: [u8; 16]) -> [u8; 16] {
        signers::signer(&self.continued, version, current)
    }

    pub(crate) fn record(&mut self, addresses: RowAddresses) {
        let version = addresses.version();
        self.remove(version);
        for (table, row) in addresses.keyed_rows() {
            if row.erases_in(table) {
                self.erases.entry(table.clone()).or_default().entry(row.place_digest).or_default().insert((version, row.writer_receipt), ());
            }
            let keys = self.keyed.entry(table.clone()).or_default();
            for (key, hash) in row.coordinates() {
                keys.entry(key).or_default().entry(row.place_digest).or_default()
                    .insert(hash, (version, row.writer_receipt));
            }
        }
        self.commits.insert(version, Arc::new(addresses));
    }

    pub(crate) fn range(&self, versions: RangeInclusive<Version>) -> impl Iterator<Item = &RowAddresses> {
        self.commits.range(versions).map(|(_, addresses)| addresses.as_ref())
    }

    pub(crate) fn keyed(
        &self, table: &TableRef, place: Iid, key: &KeySelector, range: KeyHashRange, first: Bound<Position>, through: Version,
    ) -> impl Iterator<Item = (Version, &KeyedRowAddress)> {
        self.keyed_windows(table, place, key, [(range, first)], WriterChangeCursor::commit(through))
    }

    pub(crate) fn keyed_windows(
        &self, table: &TableRef, place: Iid, key: &KeySelector,
        windows: impl IntoIterator<Item = (KeyHashRange, Bound<Position>)>, through: WriterChangeCursor,
    ) -> impl Iterator<Item = (Version, &KeyedRowAddress)> {
        let last = (through.version(), through.receipt().unwrap_or([u8::MAX; 32]));
        self.keyed.get(table).and_then(|keys| keys.get(key)).and_then(|places| places.get(&place))
            .map(|postings| postings.read_windows(windows, last)).into_iter().flatten()
            .map(move |(version, receipt)| (version, self.posted(version, receipt)))
    }

    #[allow(clippy::expect_used, clippy::indexing_slicing, reason = "`record` posts a row only together with its commit, and `remove` takes both.")]
    fn posted(&self, version: Version, receipt: [u8; 32]) -> &KeyedRowAddress {
        self.commits[&version].keyed_row(receipt).expect("a keyed posting keeps its signed address")
    }

    pub(crate) fn contains_firing_cursor(
        &self, table: &TableRef, place: Iid, key: &KeySelector, lane: &Lane<WriterChangeCursor>,
        through: WriterChangeCursor,
    ) -> bool {
        let last = through.receipt().map(|receipt| (through.version(), receipt));
        let windows = lane.windows().filter(|(_, after)| *after < through).map(|(range, after)| {
            let first = last.map_or_else(|| after.unconsumed(), Bound::Included);
            (range, first)
        });
        self.keyed_windows(table, place, key, windows, through).next().is_some()
    }

    /// The newest posting in `windows` through `through` that `retired` does not name: a retired source never wakes a
    /// lane again.
    pub(crate) fn newest_keyed(
        &self, table: &TableRef, place: Iid, key: &KeySelector,
        windows: impl IntoIterator<Item = (KeyHashRange, Bound<Position>)>, through: Version,
        retired: impl Fn(Version, [u8; 32]) -> bool,
    ) -> Option<(Version, &KeyedRowAddress)> {
        let postings = self.keyed.get(table)?.get(key)?.get(&place)?;
        let (version, receipt) = postings.newest_in_windows(windows, (through, address_history_step::last_receipt()),
            |(version, receipt)| address_history_step::can_wake(retired(version, receipt)))?;
        Some((version, self.posted(version, receipt)))
    }

    /// The newest commit in `(after, through]` that erased a row of `place` and signed no lane of `key` for it.
    pub(crate) fn newest_unnamed_erase(
        &self, table: &TableRef, place: Iid, key: &KeySelector, after: Version, through: Version,
    ) -> Option<Version> {
        if !address_history_step::search_erases(after.0, through.0, *key == KeySelector::RowId) { return None; }
        let erases = self.erases.get(table)?.get(&place)?;
        let last = address_history_step::last_receipt();
        let window = (Bound::Excluded((after, last)), Bound::Included((through, last)));
        erases.range(window).rev().find_map(|(position, ())| {
            let (version, receipt) = *position;
            let named = self.posted(version, receipt).coordinate(key).is_some();
            address_history_step::unnamed_erase(version.0, named).map(Version)
        })
    }

    #[allow(clippy::expect_used, reason = "`record` posts every coordinate of a commit's rows, and an entry goes only with its last posting. A posting left behind would wake a lane for a commit that is gone.")]
    fn remove(&mut self, version: Version) {
        let Some(addresses) = self.commits.remove(&version) else { return; };
        for (table, row) in addresses.keyed_rows() {
            let keys = self.keyed.get_mut(table).expect("the commit registered its keyed table");
            for (key, hash) in row.coordinates() {
                let places = keys.get_mut(&key).expect("the commit registered its key selector");
                let postings = places.get_mut(&row.place_digest).expect("the commit registered its keyed place");
                postings.remove(hash, (version, row.writer_receipt));
                if postings.is_empty() { places.remove(&row.place_digest); }
                if places.is_empty() { keys.remove(&key); }
            }
            if keys.is_empty() { self.keyed.remove(table); }
            if let Some(places) = self.erases.get_mut(table) {
                if let Some(erases) = places.get_mut(&row.place_digest) {
                    erases.remove(&(version, row.writer_receipt));
                    if erases.is_empty() { places.remove(&row.place_digest); }
                }
                if places.is_empty() { self.erases.remove(table); }
            }
        }
    }

    pub(crate) fn trim_below(&mut self, floor: Version) {
        self.signed_from = self.signed_from.map(|from| Version(signed_line::trimmed(from.0, floor.0)));
        self.continued.retain(|held| address_history_step::keep_turn(held.through.0, floor.0));
        self.remove_all(..floor);
    }

    /// Drops what a restore to `cap` undid. The start stays: the versions between the cap and the marker have no commit.
    pub(crate) fn rewind(&mut self, cap: Version) {
        self.remove_all((Bound::Excluded(cap), Bound::Unbounded));
    }

    fn remove_all(&mut self, versions: impl RangeBounds<Version>) {
        let gone: Vec<_> = self.commits.range(versions).map(|(version, _)| *version).collect();
        for version in gone {
            self.remove(version);
        }
    }

    /// Checks a stored history against the head it was stored with. `birth` is the version the line inherits, and
    /// `admitted` whether the head admits the schema of the addresses. A start that is missing, or that no step of the
    /// line could have set, is refused.
    pub(crate) fn validate(
        &self, cut: Cut, birth: Version, floor: Version, placement: Version, admitted: bool,
    ) -> Result<()> {
        let empty = self.commits.is_empty() && self.continued.is_empty();
        if !signed_line::started(self.signed_from.map(|from| from.0), admitted, empty, cut.version().0, birth.0, floor.0) {
            return Err(super::invalid("The row address checkpoint does not say from which version the line is signed"));
        }
        if !signers::turns_within(&self.continued, floor, cut.version()) {
            return Err(super::invalid("The row address checkpoint continues a line past its own cut"));
        }
        if self.commits.iter().any(|(version, record)| {
            !signers::on_line(*version, floor, cut.version(), placement, record.local_slots().is_some())
                || !self.covers(*version) || record.database() != self.signer(*version, cut.database_id())
        }) {
            return Err(super::invalid("The row address checkpoint lies outside its retained version line"));
        }
        Ok(())
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::RowAddressHistory::decode(bytes).map_err(|_| super::invalid("Invalid row address checkpoint"))?;
        let from = frame.signed_from.ok_or_else(|| super::invalid("The row address checkpoint names no first signed version"))?;
        let continued = frame.continued.into_iter().map(|held| {
            let database = held.database.and_then(|database| <[u8; 16]>::try_from(database).ok());
            database.zip(held.through).map(|(database, through)| Continuation { database, through: Version(through) })
        }).collect::<Option<Vec<_>>>().ok_or_else(|| super::invalid("Invalid row address checkpoint"))?;
        let mut history = Self { signed_from: Some(Version(from)), continued, ..Self::default() };
        let mut previous = Version(0);
        for commit in frame.commits {
            let addresses = RowAddresses::from_proto(commit)?;
            let version = addresses.version();
            if version <= previous {
                return Err(super::invalid("The row address checkpoint is out of version order"));
            }
            history.record(addresses);
            previous = version;
        }
        Ok(history)
    }
}

impl Schema for RowAddressHistory {
    const NAME: &'static str = ROW_ADDRESS_HISTORY_NAME;
    const ID: SchemaId = ROW_ADDRESS_HISTORY_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let commits = self.commits.values().map(|record| record.to_proto()).collect::<Result<_>>()?;
        let continued = self.continued.iter().map(|held| proto::Continuation {
            database: Some(held.database.to_vec()), through: Some(held.through.0),
        }).collect();
        Ok(proto::RowAddressHistory { commits, signed_from: self.signed_from.map(|from| from.0), continued }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sections::{RowAddress, RowSlot};
    use rtdb_domain::cell::Cell;

    #[test]
    fn address_checkpoint_preserves_local_slots_and_positioned_routes() -> Result<()> {
        let table = TableRef::new("app", "jobs");
        let local = RowAddresses::from_local_slots([7; 16], Version(3), vec![
            RowSlot { table: table.clone(), writer_receipt: [1; 32] },
        ])?;
        let routed = RowAddresses::from_writer([7; 16], Version(4), vec![
            (RowAddress { table, cell: Cell::Home, owner: 0, governed: true }, [2; 32]),
        ])?;
        let mut history = RowAddressHistory::begun(Version(0), Version(0)).unwrap();
        history.record(local.clone());
        history.record(routed.clone());
        let restored = RowAddressHistory::try_decode(&history.encode()?)?;
        assert_eq!(restored.range(Version(3)..=Version(4)).collect::<Vec<_>>(), [&local, &routed]);
        Ok(())
    }

    #[test]
    fn a_checkpoint_says_from_which_version_its_line_is_signed() -> Result<()> {
        const SOURCE: [u8; 16] = [7; 16];
        const REPLACEMENT: [u8; 16] = [8; 16];
        let commit = |database, at| RowAddresses::from_local_slots(database, Version(at), vec![
            RowSlot { table: TableRef::new("app", "jobs"), writer_receipt: [at as u8; 32] },
        ]);
        let check = |history: &RowAddressHistory, database, at, admitted| {
            history.validate(Cut::new(database, at), Version(0), Version(0), Version(0), admitted)
        };

        let mut history = RowAddressHistory::begun(Version(2), Version(0))?;
        history.record(commit(SOURCE, 3)?);
        history.record(commit(SOURCE, 5)?);
        check(&history, SOURCE, 5, true)?;
        assert!(!history.covers(Version(2)) && history.covers(Version(3)));
        let stored = proto::RowAddressHistory::decode(history.encode()?.as_slice()).unwrap();
        let missing = proto::RowAddressHistory { signed_from: None, ..stored.clone() };
        assert!(RowAddressHistory::try_decode(&missing.encode_to_vec()).is_err(), "a missing start is not guessed");
        for impossible in [0, 4, 7] {
            let stored = proto::RowAddressHistory { signed_from: Some(impossible), ..stored.clone() };
            let history = RowAddressHistory::try_decode(&stored.encode_to_vec())?;
            assert!(check(&history, SOURCE, 5, true).is_err(), "the line cannot be signed from {impossible}");
        }
        assert!(check(&history, SOURCE, 5, false).is_err(), "no line signs before its schema is admitted");
        assert!(check(&RowAddressHistory::default(), SOURCE, 5, true).is_err(), "an admitted schema names a start");
        check(&RowAddressHistory::default(), SOURCE, 5, false)?;

        assert!(check(&history, REPLACEMENT, 5, true).is_err(), "another database signed these");
        history.continued_after(SOURCE, Version(5))?;
        history.record(commit(REPLACEMENT, 6)?);
        let reopened = RowAddressHistory::try_decode(&history.encode()?)?;
        check(&reopened, REPLACEMENT, 6, true)?;
        assert_eq!(reopened.range(Version(1)..=Version(6)).map(|held| (held.database(), held.version().0)).collect::<Vec<_>>(),
            [(SOURCE, 3), (SOURCE, 5), (REPLACEMENT, 6)]);
        let mut claimed = reopened.clone();
        claimed.record(commit(REPLACEMENT, 5)?);
        assert!(check(&claimed, REPLACEMENT, 6, true).is_err(), "the replacement signed nothing its source committed");
        let mut disowned = reopened.clone();
        disowned.record(commit(SOURCE, 6)?);
        assert!(check(&disowned, REPLACEMENT, 6, true).is_err(), "nor does its source vouch for what it commits");

        let mut trimmed = reopened;
        trimmed.trim_below(Version(6));
        assert!(trimmed.continued.is_empty() && trimmed.signed_from() == Some(Version(6)));
        trimmed.validate(Cut::new(REPLACEMENT, 6), Version(0), Version(6), Version(0), true)
    }

    #[test]
    fn keyed_address_checkpoint_rebuilds_postings_and_trims_with_history() {
        let table = TableRef::new("app", "jobs");
        let mut history = RowAddressHistory::begun(Version(0), Version(0)).unwrap();
        let place = Iid([8; 16]);
        let commit = |version, receipt: u8, hash| {
            RowAddresses::from_local_slots([7; 16], Version(version), vec![
                RowSlot { table: table.clone(), writer_receipt: [receipt; 32] },
            ]).unwrap().with_keyed_rows(vec![KeyedRowAddress {
                writer_receipt: [receipt; 32], iid: Iid([receipt; 16]), place_digest: place, row_hash: hash,
                column_coordinates: [("tenant".into(), u32::from(receipt))].into(),
            }]).unwrap()
        };
        history.record(commit(3, 9, 1));
        history.record(commit(4, 3, 16));
        history.record(commit(5, 1, 1));
        let mut history = RowAddressHistory::try_decode(&history.encode().unwrap()).unwrap();
        let ids = |history: &RowAddressHistory, first| {
            history.keyed(&table, place, &KeySelector::RowId, KeyHashRange::new(1, 2).unwrap(), first, Version(8))
                .map(|(version, row)| (version, row.writer_receipt[0])).collect::<Vec<_>>()
        };
        assert_eq!(ids(&history, Bound::Unbounded), [(Version(3), 9), (Version(5), 1)]);
        assert_eq!(ids(&history, Bound::Excluded((Version(3), [9; 32]))), [(Version(5), 1)]);
        let merged = history.keyed_windows(&table, place, &KeySelector::RowId, [
            (KeyHashRange::new(1, 2).unwrap(), Bound::Excluded((Version(3), [9; 32]))),
            (KeyHashRange::new(16, 17).unwrap(), Bound::Unbounded),
        ], WriterChangeCursor::commit(Version(8))).map(|(at, row)| (at, row.writer_receipt[0])).collect::<Vec<_>>();
        assert_eq!(merged, [(Version(4), 3), (Version(5), 1)]);
        let windows = [
            (KeyHashRange::new(1, 2).unwrap(), Bound::Excluded((Version(5), [1; 32]))),
            (KeyHashRange::new(16, 17).unwrap(), Bound::Unbounded),
        ];
        let (_, newest) = history.newest_keyed(&table, place, &KeySelector::RowId, windows, Version(8), |_, _| false).unwrap();
        assert_eq!((newest.row_hash, newest.writer_receipt), (16, [3; 32]));
        let unretired = history.newest_keyed(&table, place, &KeySelector::RowId, windows, Version(8),
            |at, receipt| (at, receipt) == (Version(4), [3; 32]));
        assert!(unretired.is_none(), "a retired posting never wakes its lane");
        let by_tenant = |history: &RowAddressHistory| {
            history.keyed(&table, place, &KeySelector::DeclaredColumn("tenant".into()),
                KeyHashRange::new(3, 10).unwrap(), Bound::Unbounded, Version(8))
                .map(|(at, row)| (at, row.writer_receipt[0])).collect::<Vec<_>>()
        };
        assert_eq!(by_tenant(&history), [(Version(3), 9), (Version(4), 3)]);
        history.trim_below(Version(4));
        assert_eq!(by_tenant(&history), [(Version(4), 3)]);
        assert_eq!(ids(&history, Bound::Unbounded), [(Version(5), 1)]);
        history.rewind(Version(4));
        assert!(ids(&history, Bound::Unbounded).is_empty());
    }

    #[test]
    fn a_keyed_prefix_stops_at_its_exact_receipt_inside_the_commit() -> Result<()> {
        let table = TableRef::new("app", "jobs");
        let place = Iid([8; 16]);
        let at = Version(4);
        let receipts = [(3, 1), (4, 17), (5, 1)];
        let slots = receipts.into_iter().map(|(receipt, _)| RowSlot {
            table: table.clone(), writer_receipt: [receipt; 32],
        }).collect();
        let rows = receipts.into_iter().map(|(receipt, hash)| KeyedRowAddress {
            writer_receipt: [receipt; 32], iid: Iid([receipt; 16]), place_digest: place,
            row_hash: hash, column_coordinates: Default::default(),
        }).collect();
        let mut history = RowAddressHistory::begun(Version(0), Version(0)).unwrap();
        history.record(RowAddresses::from_local_slots([7; 16], at, slots)?.with_keyed_rows(rows)?);
        let windows = [
            (KeyHashRange::new(1, 2).unwrap(), Bound::Excluded((at, [3; 32]))),
            (KeyHashRange::new(17, 18).unwrap(), Bound::Unbounded),
        ];
        let read = |through| history.keyed_windows(&table, place, &KeySelector::RowId, windows, through)
            .map(|(version, row)| (version, row.writer_receipt)).collect::<Vec<_>>();
        assert_eq!(read(WriterChangeCursor::event(at, [4; 32])), [(at, [4; 32])]);
        assert_eq!(read(WriterChangeCursor::commit(at)), [(at, [4; 32]), (at, [5; 32])]);
        Ok(())
    }

    #[test]
    fn a_firing_cursor_cannot_end_on_an_already_consumed_receipt_in_a_merged_lane() -> Result<()> {
        use rtdb_typed::changes::lanes::{LaneCount, LaneProgress, Layout};

        let table = TableRef::new("app", "jobs");
        let place = Iid([8; 16]);
        let at = Version(4);
        let receipts = [(3, 1), (5, u32::MAX)];
        let slots = receipts.into_iter().map(|(receipt, _)| RowSlot {
            table: table.clone(), writer_receipt: [receipt; 32],
        }).collect();
        let rows = receipts.into_iter().map(|(receipt, hash)| KeyedRowAddress {
            writer_receipt: [receipt; 32], iid: Iid([receipt; 16]), place_digest: place,
            row_hash: hash, column_coordinates: Default::default(),
        }).collect();
        let mut history = RowAddressHistory::begun(Version(0), Version(0)).unwrap();
        history.record(RowAddresses::from_local_slots([7; 16], at, slots)?.with_keyed_rows(rows)?);

        let split = Layout { generation: Version(2), count: LaneCount::try_from(2)? };
        let progress = LaneProgress::new(WriterChangeCursor::commit(Version(1)));
        let owed = WriterChangeCursor::event(at, [3; 32]);
        let settled = WriterChangeCursor::event(at, [5; 32]);
        let upper = progress.lane(split, split.count.covering(u32::MAX).start()).unwrap();
        let progress = progress.advance(split, &upper, settled, Version(5))?;
        let merged = Layout { generation: Version(6), count: LaneCount::ONE };
        let lane = progress.lane(merged, 0).unwrap();
        let accepts = |through| history.contains_firing_cursor(&table, place, &KeySelector::RowId, &lane, through);
        assert!(accepts(owed));
        assert!(accepts(WriterChangeCursor::commit(at)));
        assert!(!accepts(settled));
        assert!(!accepts(WriterChangeCursor::event(at, [4; 32])));
        assert!(!accepts(WriterChangeCursor::commit(Version(3))));
        Ok(())
    }
}
