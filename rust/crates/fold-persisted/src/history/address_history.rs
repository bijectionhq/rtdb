use std::{ops::{Bound, RangeInclusive}, sync::Arc};

use prost::Message;
use rtdb_history::change_positions::HashRangeIndex;
use rtdb_typed::changes::{KeySelector, WriterChangeCursor, lanes::Lane};
use rtdb_value::{ coord::{Cut, Version}, error::Result, id::{Iid, TableRef}, schema::{Schema, SchemaId},
};
use rtdb_domain::{
    cell::{CellMask, KeyHashRange},
};

use crate::{
    meta::Map, proto,
    schemas::{ROW_ADDRESS_HISTORY_ID, ROW_ADDRESS_HISTORY_NAME},
    sections::{KeyedRowAddress, RowAddresses},
};

type Position = (Version, [u8; 32]);
type PlacePostings = Map<Iid, HashRangeIndex<Position>>;

/// Signed addresses on this owner's version line, independent of its row images and retained log entries.
#[derive(Clone, Debug, Default)]
pub(crate) struct RowAddressHistory {
    commits: Map<Version, Arc<RowAddresses>>,
    keyed: Map<TableRef, Map<KeySelector, PlacePostings>>,
}

impl RowAddressHistory {
    pub(crate) fn is_empty(&self) -> bool { self.commits.is_empty() }

    pub(crate) fn record(&mut self, addresses: RowAddresses) {
        let version = addresses.version();
        self.remove(version);
        for (table, row) in addresses.keyed_rows() {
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

    /// Re-admits the signed checkpoint shares of the moved cells, preserving the receiver's shares of the same decisions.
    pub(crate) fn readmit(
        &mut self, giver: &Self, database: [u8; 16], moved: &CellMask, floor: Version, place: Version,
    ) -> Result<()> {
        if floor >= place { return Ok(()); }
        for (_, addresses) in giver.commits.range(floor..place) {
            let Some(carried) = addresses.retaining(|row| moved.holds(row.cell)) else { continue; };
            if carried.database() != database {
                return Err(super::invalid("A merge carries row addresses from another database"));
            }
            let joined = match self.commits.get(&carried.version()) {
                Some(held) => held.join_routed(&carried)?,
                None => carried,
            };
            self.record(joined);
        }
        Ok(())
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
            .map(move |(version, receipt)| {
                let addresses = &self.commits[&version];
                (version, addresses.keyed_row(receipt).expect("a keyed posting keeps its signed address"))
            })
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
        let windows = windows.into_iter().collect::<Vec<_>>();
        let mut last = (through, [u8::MAX; 32]);
        loop {
            let (version, receipt) = postings.newest_in_windows(windows.iter().copied(), last)?;
            if !retired(version, receipt) {
                let address = self.commits[&version].keyed_row(receipt).expect("a keyed posting keeps its signed address");
                return Some((version, address));
            }
            last = before((version, receipt))?;
        }
    }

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
        }
    }

    pub(crate) fn trim_below(&mut self, floor: Version) {
        while let Some((version, _)) = self.commits.get_min() {
            if *version >= floor { break; }
            self.remove(*version);
        }
    }

    pub(crate) fn rewind(&mut self, cap: Version) {
        while let Some((version, _)) = self.commits.get_max() {
            if *version <= cap { break; }
            self.remove(*version);
        }
    }

    pub(crate) fn validate(&self, cut: Cut, floor: Version, placement: Version) -> Result<()> {
        if self.is_empty() || self.commits.iter().any(|(version, record)| {
            // A merge can carry a routed receipt later than the receiver's last transaction but below its Place.
            let past_head = *version > cut.version() && (*version >= placement || record.local_slots().is_some());
            *version < floor || past_head || record.database() != cut.database_id()
        }) {
            return Err(super::invalid("The row address checkpoint lies outside its retained version line"));
        }
        Ok(())
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::RowAddressHistory::decode(bytes).map_err(|_| super::invalid("Invalid row address checkpoint"))?;
        let mut history = Self::default();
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
        Ok(proto::RowAddressHistory { commits }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode(bytes)
    }
}

/// The position immediately before `position` in posting order: the receipt as a 256-bit big-endian number, then the
/// version.
fn before((version, mut receipt): Position) -> Option<Position> {
    for byte in receipt.iter_mut().rev() {
        if *byte > 0 {
            *byte -= 1;
            return Some((version, receipt));
        }
        *byte = u8::MAX;
    }
    version.0.checked_sub(1).map(|version| (Version(version), [u8::MAX; 32]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sections::{RowAddress, RowSlot};
    use rtdb_value::cell::Cell;

    #[test]
    fn address_checkpoint_preserves_local_slots_and_positioned_routes() -> Result<()> {
        let table = TableRef::new("app", "jobs");
        let local = RowAddresses::from_local_slots([7; 16], Version(3), vec![
            RowSlot { table: table.clone(), writer_receipt: [1; 32] },
        ])?;
        let routed = RowAddresses::from_writer([7; 16], Version(4), vec![
            (RowAddress { table, cell: Cell::Home, owner: 0, governed: true }, [2; 32]),
        ])?;
        let mut history = RowAddressHistory::default();
        history.record(local.clone());
        history.record(routed.clone());
        let restored = RowAddressHistory::try_decode(&history.encode()?)?;
        assert_eq!(restored.range(Version(3)..=Version(4)).collect::<Vec<_>>(), [&local, &routed]);
        Ok(())
    }

    #[test]
    fn keyed_address_checkpoint_rebuilds_postings_and_trims_with_history() {
        let table = TableRef::new("app", "jobs");
        let mut history = RowAddressHistory::default();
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
        assert!(unretired.is_none_or(|(at, row)| (at, row.writer_receipt) != (Version(4), [3; 32])),
            "a retired posting never wakes its lane");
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
        let mut history = RowAddressHistory::default();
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
        let mut history = RowAddressHistory::default();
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
