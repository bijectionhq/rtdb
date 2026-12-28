#[path = "address_history_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod address_history_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod address_history_w42_step;

use std::{ops::{Bound, RangeBounds, RangeInclusive}, sync::Arc};

use prost::Message;
use rtdb_history::change_positions::HashRangeIndex;
use rtdb_storage_encoding::{coord::{Cut, Version}, id::Iid, schema::{Schema, SchemaId}};
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};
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
    keyed: Map<TableRef, PlacePostings>,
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
            self.keyed.entry(table.clone()).or_default().entry(row.place_digest).or_default()
                .insert(row.row_hash, (version, row.writer_receipt));
        }
        self.commits.insert(version, Arc::new(addresses));
    }

    pub(crate) fn range(&self, versions: RangeInclusive<Version>) -> impl Iterator<Item = &RowAddresses> {
        self.commits.range(versions).map(|(_, addresses)| addresses.as_ref())
    }

    pub(crate) fn keyed(
        &self, table: &TableRef, place: Iid, range: KeyHashRange, first: Bound<Position>, through: Version,
    ) -> impl Iterator<Item = (Version, &KeyedRowAddress)> {
        self.keyed.get(table).and_then(|places| places.get(&place))
            .map(|postings| postings.read(range, first, (through, address_history_step::last_receipt()))).into_iter().flatten()
            .map(move |(version, receipt)| (version, self.posted(version, receipt)))
    }

    #[allow(clippy::expect_used, clippy::indexing_slicing, reason = "`record` posts a row only together with its commit, and `remove` takes both.")]
    fn posted(&self, version: Version, receipt: [u8; 32]) -> &KeyedRowAddress {
        self.commits[&version].keyed_row(receipt).expect("a keyed posting keeps its signed address")
    }

    #[allow(clippy::expect_used, reason = "`record` posts the hash of a commit's rows, and an entry goes only with its last posting. A posting left behind would name a row of a commit that is gone.")]
    fn remove(&mut self, version: Version) {
        let Some(addresses) = self.commits.remove(&version) else { return; };
        for (table, row) in addresses.keyed_rows() {
            let places = self.keyed.get_mut(table).expect("the commit registered its keyed table");
            let postings = places.get_mut(&row.place_digest).expect("the commit registered its keyed place");
            postings.remove(row.row_hash, (version, row.writer_receipt));
            let empty = postings.is_empty();
            match address_history_w42_step::prune(empty, places.len()) {
                address_history_w42_step::Prune::Nothing => {}
                address_history_w42_step::Prune::Place => { places.remove(&row.place_digest); }
                address_history_w42_step::Prune::Table => { self.keyed.remove(table); }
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
            }]).unwrap()
        };
        history.record(commit(3, 9, 1));
        history.record(commit(4, 3, 16));
        history.record(commit(5, 1, 1));
        let mut history = RowAddressHistory::try_decode(&history.encode().unwrap()).unwrap();
        let ids = |history: &RowAddressHistory, first| {
            history.keyed(&table, place, KeyHashRange::new(1, 2).unwrap(), first, Version(8))
                .map(|(version, row)| (version, row.writer_receipt[0])).collect::<Vec<_>>()
        };
        assert_eq!(ids(&history, Bound::Unbounded), [(Version(3), 9), (Version(5), 1)]);
        assert_eq!(ids(&history, Bound::Excluded((Version(3), [9; 32]))), [(Version(5), 1)]);
        history.trim_below(Version(4));
        assert_eq!(ids(&history, Bound::Unbounded), [(Version(5), 1)]);
        history.rewind(Version(4));
        assert!(ids(&history, Bound::Unbounded).is_empty());
    }
}
