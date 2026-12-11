//! Payload-free row event addresses (SHARD-v2 R61).

use prost::Message;
use rtdb_value::{
    cell::Cell,
    coord::Version,
    error::{Anomaly, Result},
    id::TableRef,
    schema::{Ancestor, Schema, SchemaId},
};

use crate::{proto, schemas::{POSITIONED_ROW_ADDRESSES_ID, ROUTING_ROW_ADDRESSES_ID, ROW_ADDRESSES_ID, ROW_ADDRESSES_NAME}};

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

/// The addresses of the row events of the commit at `version`, in the order the commit wrote them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowAddresses {
    database: [u8; 16],
    version: Version,
    events: Events,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Events {
    Routed(Routed),
    Local(Vec<RowSlot>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Routed {
    rows: Vec<RowAddress>,
    writer_receipts: Option<Vec<[u8; 32]>>,
}

impl RowAddresses {
    /// Routing evidence from before writer receipts were recorded.
    pub fn new(database: [u8; 16], version: Version, rows: Vec<RowAddress>) -> Result<Self> {
        if version.0 == 0 || rows.is_empty() {
            return Err(invalid());
        }
        Ok(Self { database, version, events: Events::Routed(Routed { rows, writer_receipts: None }) })
    }

    /// Addresses signed with their writer event identities in writer order.
    pub fn from_writer(database: [u8; 16], version: Version, events: Vec<(RowAddress, [u8; 32])>) -> Result<Self> {
        let (rows, receipts) = events.into_iter().unzip();
        Self::from_positioned(database, version, rows, receipts)
    }

    fn from_positioned(database: [u8; 16], version: Version, rows: Vec<RowAddress>, receipts: Vec<[u8; 32]>) -> Result<Self> {
        if version.0 == 0 || rows.is_empty() || receipts.len() != rows.len() || !receipts.is_sorted_by(|left, right| left < right) {
            return Err(invalid());
        }
        Ok(Self { database, version, events: Events::Routed(Routed { rows, writer_receipts: Some(receipts) }) })
    }

    pub fn from_local_slots(database: [u8; 16], version: Version, slots: Vec<RowSlot>) -> Result<Self> {
        if version.0 == 0 || slots.is_empty() || !slots.is_sorted_by(|left, right| left.writer_receipt < right.writer_receipt) {
            return Err(invalid());
        }
        Ok(Self { database, version, events: Events::Local(slots) })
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
        let receipts = routed.writer_receipts.as_ref()?;
        let start = first.map_or(0, |first| receipts.partition_point(|receipt| *receipt < first));
        Some(routed.rows[start..].iter().zip(receipts[start..].iter().copied()))
    }

    pub fn local_slots(&self) -> Option<&[RowSlot]> {
        match &self.events {
            Events::Local(slots) => Some(slots),
            Events::Routed(_) => None,
        }
    }

    /// These addresses, keeping the rows `keep` holds; `None` where it keeps none.
    pub fn retaining(&self, mut keep: impl FnMut(&RowAddress) -> bool) -> Option<Self> {
        let Events::Routed(routed) = &self.events else { return None; };
        let mut rows = Vec::new();
        let mut writer_receipts = routed.writer_receipts.as_ref().map(|_| Vec::new());
        for (index, row) in routed.rows.iter().enumerate() {
            if keep(row) {
                rows.push(row.clone());
                if let (Some(kept), Some(receipts)) = (&mut writer_receipts, &routed.writer_receipts) {
                    kept.push(receipts[index]);
                }
            }
        }
        (!rows.is_empty()).then_some(Self { events: Events::Routed(Routed { rows, writer_receipts }), ..*self })
    }

    fn decode_routing(bytes: &[u8]) -> Result<Self> {
        let frame = proto::RowAddresses::decode(bytes).map_err(|_| invalid())?;
        if !frame.writer_receipts.is_empty() || !frame.slots.is_empty() {
            return Err(invalid());
        }
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let version = Version(frame.version.ok_or_else(invalid)?);
        Self::new(database, version, Self::decode_rows(frame.rows)?)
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
                routed.writer_receipts.as_ref().ok_or_else(invalid)?.iter().map(|receipt| receipt.to_vec()).collect(),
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
        })
    }

    pub(crate) fn from_proto(frame: proto::RowAddresses, admits_slots: bool) -> Result<Self> {
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let version = Version(frame.version.ok_or_else(invalid)?);
        if !frame.slots.is_empty() {
            if !admits_slots || !frame.rows.is_empty() || !frame.writer_receipts.is_empty() {
                return Err(invalid());
            }
            let slots = frame.slots.into_iter().map(|slot| Ok(RowSlot {
                table: TableRef::new(slot.table_schema.ok_or_else(invalid)?, slot.table_name.ok_or_else(invalid)?),
                writer_receipt: slot.writer_receipt.and_then(|receipt| receipt.try_into().ok()).ok_or_else(invalid)?,
            })).collect::<Result<Vec<_>>>()?;
            return Self::from_local_slots(database, version, slots);
        }
        let receipts = frame.writer_receipts.into_iter()
            .map(|receipt| receipt.try_into().map_err(|_| invalid())).collect::<Result<Vec<_>>>()?;
        Self::from_positioned(database, version, Self::decode_rows(frame.rows)?, receipts)
    }
}

impl Schema for RowAddresses {
    const NAME: &'static str = ROW_ADDRESSES_NAME;
    const ID: SchemaId = ROW_ADDRESSES_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor { id: POSITIONED_ROW_ADDRESSES_ID, decode_and_upgrade: |bytes| {
            Self::from_proto(proto::RowAddresses::decode(bytes).map_err(|_| invalid())?, false)
        } },
        Ancestor { id: ROUTING_ROW_ADDRESSES_ID, decode_and_upgrade: Self::decode_routing },
    ];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.to_proto()?.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::from_proto(proto::RowAddresses::decode(bytes).map_err(|_| invalid())?, true)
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
        assert!(RowAddresses::new([4; 16], Version(9), Vec::new()).is_err());
        assert!(RowAddresses::new([4; 16], Version(0), vec![address(Cell::Home, false)]).is_err());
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
    fn local_slots_require_a_signed_strict_order_and_cannot_mix_with_routing() {
        use rtdb_value::schema::Framed;

        let slot = |key| RowSlot { table: TableRef::new("public", "notes"), writer_receipt: [key; 32] };
        assert!(RowAddresses::from_local_slots([4; 16], Version(9), vec![slot(3), slot(3)]).is_err());
        let local = RowAddresses::from_local_slots([4; 16], Version(9), vec![slot(2), slot(9)]).unwrap();
        let frame = local.to_proto().unwrap();
        assert!(frame.rows.is_empty() && frame.writer_receipts.is_empty());
        assert_eq!(RowAddresses::try_decode(&frame.encode_to_vec()).unwrap(), local);
        assert!(Framed::from_parts(
            RowAddresses::NAME.to_owned(), POSITIONED_ROW_ADDRESSES_ID, frame.encode_to_vec(),
        ).decode::<RowAddresses>().is_err());
        let routed = RowAddresses::from_writer([4; 16], Version(9), vec![(address(Cell::At(1), true), [2; 32])]).unwrap();
        let mixed = proto::RowAddresses { slots: frame.slots, ..routed.to_proto().unwrap() };
        assert!(RowAddresses::try_decode(&mixed.encode_to_vec()).is_err());
    }

    #[test]
    fn a_routing_only_address_decodes_under_its_signed_schema_without_inventing_receipts() {
        use rtdb_value::schema::Framed;

        let addresses = RowAddresses::from_writer([4; 16], Version(9), vec![(address(Cell::Home, true), [1; 32])]).unwrap();
        let mut frame = proto::RowAddresses::decode(addresses.encode().unwrap().as_slice()).unwrap();
        let old = |frame: &proto::RowAddresses| Framed::from_parts(
            RowAddresses::NAME.to_owned(), ROUTING_ROW_ADDRESSES_ID, frame.encode_to_vec(),
        ).decode::<RowAddresses>();
        assert!(old(&frame).is_err());
        frame.writer_receipts.clear();
        let read = old(&frame).unwrap();
        assert_eq!(read.rows(), addresses.rows());
        assert!(read.positioned_rows().is_none());
        assert!(read.local_slots().is_none());
        assert!(read.encode().is_err());
        frame.slots.push(proto::RowSlot {
            table_schema: Some("public".into()), table_name: Some("notes".into()), writer_receipt: Some(vec![1; 32]),
        });
        assert!(old(&frame).is_err());
    }
}
