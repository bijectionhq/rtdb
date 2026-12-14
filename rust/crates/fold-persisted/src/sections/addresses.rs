//! Payload-free row event addresses (SHARD-v2 R61).

use std::collections::BTreeMap;

use prost::Message;
use rtdb_typed::{changes::KeySelector, model::declared_identifier};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    schema::{Schema, SchemaId},
};
use rtdb_value::cell::{Cell};

use crate::{proto, schemas::{ROW_ADDRESSES_ID, ROW_ADDRESSES_NAME}};

/// One row event's address: which table, where it lies, who owned it at the commit's cut, and whether the table governs visibility.
/// It holds no cell value, no image, no row key and no label, so nothing erasable survives in it (SHARD-v2 R61: positions are
/// stable across erasure without retaining erased key material). The cell derives from the row's iid and stays internal to routing.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RowAddress {
    pub table: TableRef,
    pub cell: Cell,
    /// The shard that owned `cell` at the commit's cut.
    pub owner: u32,
    /// Whether the table governs visibility by label at the commit: only a reader whose visibility covers the whole table is shown
    /// the marker of an event of a governed table.
    pub governed: bool,
}

/// A durable slot from a single-owner write. Its commit is the enclosing section's version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowSlot {
    pub table: TableRef,
    pub writer_receipt: [u8; 32],
}

/// A point seek for the same retained receipt in a keyed Changes interest.
/// The place namespace and the row's storage identity are lineage-keyed digests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyedRowAddress {
    pub writer_receipt: [u8; 32],
    pub iid: Iid,
    pub place_digest: Iid,
    pub row_hash: u32,
    pub column_coordinates: BTreeMap<String, u32>,
}

impl KeyedRowAddress {
    pub fn coordinate(&self, key: &KeySelector) -> Option<u32> {
        match key {
            KeySelector::RowId => Some(self.row_hash),
            KeySelector::DeclaredColumn(column) => self.column_coordinates.get(column).copied(),
        }
    }

    pub(crate) fn coordinates(&self) -> impl Iterator<Item = (KeySelector, u32)> + '_ {
        std::iter::once((KeySelector::RowId, self.row_hash)).chain(
            self.column_coordinates.iter().map(|(column, hash)| (KeySelector::DeclaredColumn(column.clone()), *hash)),
        )
    }
}

/// The addresses of the row events of the commit at `version`, in the order the commit wrote them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowAddresses {
    database: [u8; 16],
    version: Version,
    events: Events,
    keyed_rows: BTreeMap<[u8; 32], KeyedRowAddress>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Events {
    Routed(Routed),
    Local(Vec<RowSlot>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Routed {
    rows: Vec<RowAddress>,
    writer_receipts: Vec<[u8; 32]>,
}

impl RowAddresses {
    /// Addresses signed with their writer event identities in writer order.
    pub fn from_writer(database: [u8; 16], version: Version, events: Vec<(RowAddress, [u8; 32])>) -> Result<Self> {
        let (rows, receipts) = events.into_iter().unzip();
        Self::from_positioned(database, version, rows, receipts)
    }

    fn from_positioned(database: [u8; 16], version: Version, rows: Vec<RowAddress>, receipts: Vec<[u8; 32]>) -> Result<Self> {
        if version.0 == 0 || rows.is_empty() || receipts.len() != rows.len() || !receipts.is_sorted_by(|left, right| left < right) {
            return Err(invalid());
        }
        Ok(Self { database, version, events: Events::Routed(Routed { rows, writer_receipts: receipts }), keyed_rows: BTreeMap::new() })
    }

    pub fn from_local_slots(database: [u8; 16], version: Version, slots: Vec<RowSlot>) -> Result<Self> {
        if version.0 == 0 || slots.is_empty() || !slots.is_sorted_by(|left, right| left.writer_receipt < right.writer_receipt) {
            return Err(invalid());
        }
        Ok(Self { database, version, events: Events::Local(slots), keyed_rows: BTreeMap::new() })
    }

    pub fn database(&self) -> [u8; 16] { self.database }

    /// The commit these are the addresses of.
    pub fn version(&self) -> Version { self.version }

    pub fn rows(&self) -> &[RowAddress] {
        match &self.events {
            Events::Routed(routed) => &routed.rows,
            Events::Local(_) => &[],
        }
    }

    /// The original writer positions that have routing evidence.
    pub fn positioned_rows(&self) -> Option<impl ExactSizeIterator<Item = (&RowAddress, [u8; 32])>> {
        self.positioned_rows_from(None)
    }

    /// Seek to the inclusive receipt without re-examining the consumed prefix of a wide commit.
    pub fn positioned_rows_from(&self, first: Option<[u8; 32]>) -> Option<impl ExactSizeIterator<Item = (&RowAddress, [u8; 32])>> {
        let Events::Routed(routed) = &self.events else { return None; };
        let receipts = &routed.writer_receipts;
        let start = first.map_or(0, |first| receipts.partition_point(|receipt| *receipt < first));
        Some(routed.rows[start..].iter().zip(receipts[start..].iter().copied()))
    }

    /// Physical writer positions. The ordinary feed projects ledger entries and repairs from its erase history.
    pub fn positioned_writer_rows_from(&self, first: Option<[u8; 32]>) -> Option<impl ExactSizeIterator<Item = (&RowAddress, [u8; 32])>> {
        let Events::Routed(routed) = &self.events else { return None; };
        let receipts = &routed.writer_receipts;
        let lower = receipts.partition_point(|receipt| receipt[0] == 0);
        let upper = lower + receipts[lower..].partition_point(rtdb_format::event::is_writer_change_key);
        let start = first.map_or(lower, |key| lower + receipts[lower..upper].partition_point(|receipt| *receipt < key));
        Some(routed.rows[start..upper].iter().zip(receipts[start..upper].iter().copied()))
    }

    pub fn local_slots(&self) -> Option<&[RowSlot]> {
        match &self.events {
            Events::Local(slots) => Some(slots),
            Events::Routed(_) => None,
        }
    }

    /// The physical writer slots used by ordinary Changes, excluding synthetic keyed erase routes.
    pub fn local_writer_slots(&self) -> Option<&[RowSlot]> {
        let slots = self.local_slots()?;
        let after_ledger = slots.partition_point(|slot| slot.writer_receipt[0] == 0);
        let writers = &slots[after_ledger..];
        let end = writers.partition_point(|slot| rtdb_format::event::is_writer_change_key(&slot.writer_receipt));
        Some(&writers[..end])
    }

    pub fn with_keyed_rows(mut self, rows: Vec<KeyedRowAddress>) -> Result<Self> {
        let mut keyed_rows = BTreeMap::new();
        for row in rows {
            let receipt = row.writer_receipt;
            if self.table_for_receipt(receipt).is_none() || row.column_coordinates.keys().any(|name| !declared_identifier(name))
                || keyed_rows.insert(receipt, row).is_some()
            {
                return Err(invalid());
            }
        }
        self.keyed_rows = keyed_rows;
        Ok(self)
    }

    fn table_for_receipt(&self, receipt: [u8; 32]) -> Option<&TableRef> {
        match &self.events {
            Events::Routed(routed) => {
                let index = routed.writer_receipts.binary_search(&receipt).ok()?;
                Some(&routed.rows[index].table)
            }
            Events::Local(slots) => {
                let index = slots.binary_search_by_key(&receipt, |slot| slot.writer_receipt).ok()?;
                Some(&slots[index].table)
            }
        }
    }

    /// The writer's touched tables and, when retained in its signed routes, their exact place digests.
    pub fn touches(&self) -> impl Iterator<Item = (&TableRef, Option<Iid>)> {
        let local = self.local_slots().into_iter().flatten().map(|slot| (&slot.table, slot.writer_receipt));
        let routed = self.positioned_rows().into_iter().flatten().map(|(row, receipt)| (&row.table, receipt));
        local.chain(routed).map(|(table, receipt)| (table, self.keyed_row(receipt).map(|row| row.place_digest)))
    }

    /// The signed point routes that belong to this exact record.
    pub fn keyed_rows(&self) -> impl Iterator<Item = (&TableRef, &KeyedRowAddress)> {
        self.keyed_rows.values().map(|row| {
            (self.table_for_receipt(row.writer_receipt).expect("a keyed route has a signed address or slot"), row)
        })
    }

    /// Whether a row event was authored at this exact storage IID.
    pub fn has_keyed_iid(&self, table: &TableRef, iid: Iid) -> bool {
        self.keyed_rows().any(|(held, row)| held == table && row.iid == iid
            && rtdb_format::event::is_writer_change_key(&row.writer_receipt))
    }

    /// The point route signed at this exact writer receipt.
    pub fn keyed_row(&self, receipt: [u8; 32]) -> Option<&KeyedRowAddress> { self.keyed_rows.get(&receipt) }

    /// These addresses, keeping the rows `keep` holds; `None` where it keeps none.
    pub fn retaining(&self, mut keep: impl FnMut(&RowAddress) -> bool) -> Option<Self> {
        let Events::Routed(routed) = &self.events else { return None; };
        let mut rows = Vec::new();
        let mut writer_receipts = Vec::new();
        for (index, row) in routed.rows.iter().enumerate() {
            if keep(row) {
                rows.push(row.clone());
                writer_receipts.push(routed.writer_receipts[index]);
            }
        }
        let keyed_rows = writer_receipts.iter().filter_map(|receipt| {
            self.keyed_rows.get(receipt).map(|row| (*receipt, row.clone()))
        }).collect();
        (!rows.is_empty()).then_some(Self { events: Events::Routed(Routed { rows, writer_receipts }), keyed_rows, ..*self })
    }

    /// Two owners' signed shares of one decision. Repeated copies must agree on every common receipt.
    pub(crate) fn join_routed(&self, other: &Self) -> Result<Self> {
        if self.database != other.database || self.version != other.version {
            return Err(invalid());
        }
        let rows = self.positioned_rows().ok_or_else(invalid)?;
        let given = other.positioned_rows().ok_or_else(invalid)?;
        let mut routes = BTreeMap::new();
        for (commit, rows) in [(self, rows), (other, given)] {
            for (row, receipt) in rows {
                let route = (row, commit.keyed_row(receipt));
                if routes.insert(receipt, route).is_some_and(|held| held != route) {
                    return Err(invalid());
                }
            }
        }
        let events = routes.iter().map(|(receipt, (row, _))| ((**row).clone(), *receipt)).collect();
        let keyed = routes.into_values().filter_map(|(_, row)| row.cloned()).collect();
        Self::from_writer(self.database, self.version, events)?.with_keyed_rows(keyed)
    }

    fn decode_rows(rows: Vec<proto::RowAddress>) -> Result<Vec<RowAddress>> {
        rows.into_iter().map(|row| Ok(RowAddress {
            table: TableRef::new(row.table_schema.ok_or_else(invalid)?, row.table_name.ok_or_else(invalid)?),
            cell: row.cell.map_or(Cell::Home, Cell::At),
            owner: row.owner.ok_or_else(invalid)?,
            governed: row.governed.ok_or_else(invalid)?,
        })).collect()
    }

    pub(crate) fn to_proto(&self) -> Result<proto::RowAddresses> {
        let (rows, writer_receipts, slots) = match &self.events {
            Events::Routed(routed) => (
                routed.rows.iter().map(|row| proto::RowAddress {
                    table_schema: Some(row.table.schema.clone()),
                    table_name: Some(row.table.table.clone()),
                    cell: match row.cell { Cell::Home => None, Cell::At(cell) => Some(cell) },
                    owner: Some(row.owner),
                    governed: Some(row.governed),
                }).collect(),
                routed.writer_receipts.iter().map(|receipt| receipt.to_vec()).collect(),
                Vec::new(),
            ),
            Events::Local(slots) => (Vec::new(), Vec::new(), slots.iter().map(|slot| proto::RowSlot {
                table_schema: Some(slot.table.schema.clone()),
                table_name: Some(slot.table.table.clone()),
                writer_receipt: Some(slot.writer_receipt.to_vec()),
            }).collect()),
        };
        Ok(proto::RowAddresses {
            database: Some(self.database.to_vec()),
            version: Some(self.version.0),
            rows, writer_receipts, slots,
            keyed_rows: self.keyed_rows.values().map(|row| proto::KeyedRowAddress {
                writer_receipt: Some(row.writer_receipt.to_vec()),
                iid: Some(row.iid.0.to_vec()),
                place_digest: Some(row.place_digest.0.to_vec()),
                row_hash: Some(row.row_hash),
                column_coordinates: row.column_coordinates.iter().map(|(column, hash)| proto::keyed_row_address::ColumnCoordinate {
                    column: Some(column.clone()), hash: Some(*hash),
                }).collect(),
            }).collect(),
        })
    }

    pub(crate) fn from_proto(frame: proto::RowAddresses) -> Result<Self> {
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let version = Version(frame.version.ok_or_else(invalid)?);
        let keyed_rows = frame.keyed_rows.into_iter().map(|row| Ok(KeyedRowAddress {
            writer_receipt: row.writer_receipt.and_then(|value| value.try_into().ok()).ok_or_else(invalid)?,
            iid: Iid(row.iid.and_then(|value| value.try_into().ok()).ok_or_else(invalid)?),
            place_digest: Iid(row.place_digest.and_then(|value| value.try_into().ok()).ok_or_else(invalid)?),
            row_hash: row.row_hash.ok_or_else(invalid)?,
            column_coordinates: Self::decode_column_coordinates(row.column_coordinates)?,
        })).collect::<Result<Vec<_>>>()?;
        let addresses = if !frame.slots.is_empty() {
            if !frame.rows.is_empty() || !frame.writer_receipts.is_empty() {
                return Err(invalid());
            }
            let slots = frame.slots.into_iter().map(|slot| Ok(RowSlot {
                table: TableRef::new(slot.table_schema.ok_or_else(invalid)?, slot.table_name.ok_or_else(invalid)?),
                writer_receipt: slot.writer_receipt.and_then(|receipt| receipt.try_into().ok()).ok_or_else(invalid)?,
            })).collect::<Result<Vec<_>>>()?;
            Self::from_local_slots(database, version, slots)?
        } else {
            let receipts = frame.writer_receipts.into_iter()
                .map(|receipt| receipt.try_into().map_err(|_| invalid())).collect::<Result<Vec<_>>>()?;
            Self::from_positioned(database, version, Self::decode_rows(frame.rows)?, receipts)?
        };
        addresses.with_keyed_rows(keyed_rows)
    }

    fn decode_column_coordinates(wire: Vec<proto::keyed_row_address::ColumnCoordinate>) -> Result<BTreeMap<String, u32>> {
        let mut coordinates = BTreeMap::new();
        for entry in wire {
            let column = entry.column.ok_or_else(invalid)?;
            if !declared_identifier(&column) || coordinates.last_key_value().is_some_and(|(previous, _)| previous >= &column) {
                return Err(invalid());
            }
            coordinates.insert(column, entry.hash.ok_or_else(invalid)?);
        }
        Ok(coordinates)
    }
}

impl Schema for RowAddresses {
    const NAME: &'static str = ROW_ADDRESSES_NAME;
    const ID: SchemaId = ROW_ADDRESSES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.to_proto()?.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::from_proto(proto::RowAddresses::decode(bytes).map_err(|_| invalid())?)
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid row addresses section")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address(cell: Cell, governed: bool) -> RowAddress {
        RowAddress { table: TableRef::new("public", "notes"), cell, owner: 2, governed }
    }

    #[test]
    fn row_addresses_survive_the_codec_whole_and_carry_no_payload() {
        let rows = vec![(address(Cell::At(7 << 32 | 3), true), [1; 32]), (address(Cell::Home, false), [2; 32])];
        let addresses = RowAddresses::from_writer([4; 16], Version(9), rows).unwrap();
        assert_eq!(RowAddresses::try_decode(&addresses.encode().unwrap()).unwrap(), addresses);
    }

    #[test]
    fn keyed_routes_carry_only_the_receipts_selected_by_the_owner_share() {
        let route = |receipt, hash| KeyedRowAddress {
            writer_receipt: [receipt; 32], iid: Iid([receipt; 16]), place_digest: Iid([5; 16]), row_hash: hash,
            column_coordinates: BTreeMap::from([("tenant".into(), u32::from(receipt))]),
        };
        let addresses = RowAddresses::from_writer([4; 16], Version(9), vec![
            (address(Cell::At(7 << 32 | 3), true), [1; 32]),
            (address(Cell::Home, false), [2; 32]),
        ]).unwrap();
        assert!(addresses.clone().with_keyed_rows(vec![route(3, 0)]).is_err());
        assert!(addresses.clone().with_keyed_rows(vec![route(1, 0), route(1, 1)]).is_err());
        let addresses = addresses.with_keyed_rows(vec![route(1, 3), route(2, 4)]).unwrap();
        assert_eq!(RowAddresses::try_decode(&addresses.encode().unwrap()).unwrap(), addresses);
        let kept = addresses.retaining(|row| row.cell.is_home()).unwrap();
        assert!(kept.keyed_row([1; 32]).is_none());
        assert_eq!(kept.keyed_row([2; 32]), Some(&route(2, 4)));
    }

    #[test]
    fn keyed_erase_slots_round_trip_without_entering_the_ordinary_writer_slots() {
        use rtdb_format::event::{ChangeEventOrder, change_event_key};

        let table = TableRef::new("app", "jobs");
        let iid = Iid([7; 16]);
        let ledger = change_event_key(&table, ChangeEventOrder::Ledger, &[&iid.0]);
        let writer = change_event_key(&table, ChangeEventOrder::Writer(1), &[&iid.0]);
        let repair = change_event_key(&table, ChangeEventOrder::ExactImage, &[&iid.0]);
        let slots = [ledger, writer, repair].map(|receipt| RowSlot { table: table.clone(), writer_receipt: receipt });
        let routes = [ledger, repair].map(|receipt| KeyedRowAddress {
            writer_receipt: receipt, iid, row_hash: 3, place_digest: Iid([5; 16]), column_coordinates: BTreeMap::new(),
        });
        let addresses = RowAddresses::from_local_slots([4; 16], Version(9), slots.to_vec()).unwrap()
            .with_keyed_rows(routes.to_vec()).unwrap();
        let reopened = RowAddresses::try_decode(&addresses.encode().unwrap()).unwrap();
        assert_eq!(reopened.local_writer_slots().unwrap(), &slots[1..2]);
        assert_eq!(reopened.keyed_rows().map(|(_, route)| route.clone()).collect::<Vec<_>>(), routes);
        assert!(!reopened.has_keyed_iid(&table, iid));
    }

    #[test]
    fn an_address_decoded_after_an_erase_carries_no_key_even_if_legacy_bytes_name_one() {
        // R61: no erased key material. A row whose bytes still carry reserved field 3 (a key) decodes without it, and re-encodes without it.
        let addresses = RowAddresses::from_writer([4; 16], Version(9), vec![(address(Cell::At(1), true), [1; 32])]).unwrap();
        let mut frame = proto::RowAddresses::decode(addresses.encode().unwrap().as_slice()).unwrap();
        let mut row = frame.rows.remove(0).encode_to_vec();
        row.extend_from_slice(&[0x1a, 6, b's', b'e', b'c', b'r', b'e', b't']);
        let tainted = proto::RowAddresses { rows: vec![proto::RowAddress::decode(row.as_slice()).unwrap()], ..frame };
        let decoded = RowAddresses::try_decode(&tainted.encode_to_vec()).unwrap();
        assert!(!decoded.encode().unwrap().windows(6).any(|window| window == b"secret"));
        assert_eq!(decoded, addresses);
    }

    #[test]
    fn an_empty_commit_or_a_zero_version_is_refused() {
        assert!(RowAddresses::from_writer([4; 16], Version(9), Vec::new()).is_err());
        assert!(RowAddresses::from_writer([4; 16], Version(0), vec![(address(Cell::Home, false), [1; 32])]).is_err());
    }

    #[test]
    fn retaining_keeps_the_addresses_a_shard_owns_and_none_of_the_rest() {
        let addresses = RowAddresses::from_writer([4; 16], Version(9), vec![
            (address(Cell::At(1), false), [1; 32]), (address(Cell::At(2), false), [2; 32]),
        ]).unwrap();
        let retained = addresses.retaining(|row| row.cell == Cell::At(2)).unwrap();
        assert_eq!(retained.positioned_rows().unwrap().map(|(row, receipt)| (row.cell, receipt)).collect::<Vec<_>>(),
            vec![(Cell::At(2), [2; 32])]);
        assert!(addresses.retaining(|_| false).is_none());
    }

    #[test]
    fn row_addresses_reject_missing_duplicate_or_reordered_receipts() {
        let addresses = RowAddresses::from_writer([4; 16], Version(9), vec![
            (address(Cell::At(1), false), [1; 32]), (address(Cell::At(2), false), [2; 32]),
        ]).unwrap();
        let mut frame = proto::RowAddresses::decode(addresses.encode().unwrap().as_slice()).unwrap();
        for receipts in [vec![vec![1; 32]], vec![vec![1; 31], vec![2; 32]], vec![vec![1; 32]; 2], vec![vec![2; 32], vec![1; 32]]] {
            frame.writer_receipts = receipts;
            assert!(RowAddresses::try_decode(&frame.encode_to_vec()).is_err());
        }
    }

    #[test]
    fn routing_without_writer_receipts_is_refused_under_the_current_schema() -> Result<()> {
        use rtdb_value::schema::Framed;

        let addresses = RowAddresses::from_writer([4; 16], Version(9), vec![(address(Cell::Home, false), [1; 32])])?;
        let mut routing_only = addresses.to_proto()?;
        routing_only.writer_receipts.clear();
        let section = Framed::from_parts(RowAddresses::NAME.into(), RowAddresses::ID, routing_only.encode_to_vec());
        assert_eq!(section.decode::<RowAddresses>().unwrap_err().code, crate::errors::FOLD_INVALID_SECTION);
        Ok(())
    }

    #[test]
    fn local_slots_require_a_signed_strict_order_and_cannot_mix_with_routing() {
        let slot = |key| RowSlot { table: TableRef::new("public", "notes"), writer_receipt: [key; 32] };
        assert!(RowAddresses::from_local_slots([4; 16], Version(9), vec![slot(3), slot(3)]).is_err());
        let local = RowAddresses::from_local_slots([4; 16], Version(9), vec![slot(2), slot(9)]).unwrap();
        let frame = local.to_proto().unwrap();
        assert!(frame.rows.is_empty() && frame.writer_receipts.is_empty());
        assert_eq!(RowAddresses::try_decode(&frame.encode_to_vec()).unwrap(), local);
        let routed = RowAddresses::from_writer([4; 16], Version(9), vec![(address(Cell::At(1), true), [2; 32])]).unwrap();
        let mixed = proto::RowAddresses { slots: frame.slots, ..routed.to_proto().unwrap() };
        assert!(RowAddresses::try_decode(&mixed.encode_to_vec()).is_err());
    }
}
