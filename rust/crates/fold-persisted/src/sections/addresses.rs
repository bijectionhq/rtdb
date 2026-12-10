//! The payload-free address of each row event a commit of a database of shards wrote (SHARD-v2 R61).

use prost::Message;
use rtdb_value::{
    cell::Cell,
    coord::Version,
    error::{Anomaly, Result},
    id::TableRef,
    schema::{Schema, SchemaId},
};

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

/// The addresses of the row events of the commit at `version`, in the order the commit wrote them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowAddresses {
    database: [u8; 16],
    version: Version,
    rows: Vec<RowAddress>,
}

impl RowAddresses {
    /// The addresses `rows` of the commit at `version` of `database`: at least one, and a commit's own version.
    pub fn new(database: [u8; 16], version: Version, rows: Vec<RowAddress>) -> Result<Self> {
        if version.0 == 0 || rows.is_empty() {
            return Err(invalid());
        }
        Ok(Self { database, version, rows })
    }

    pub fn database(&self) -> [u8; 16] { self.database }

    /// The commit these are the addresses of.
    pub fn version(&self) -> Version { self.version }

    pub fn rows(&self) -> &[RowAddress] { &self.rows }

    /// These addresses, keeping the rows `keep` holds; `None` where it keeps none.
    pub fn retaining(&self, mut keep: impl FnMut(&RowAddress) -> bool) -> Option<Self> {
        let rows: Vec<_> = self.rows.iter().filter(|row| keep(row)).cloned().collect();
        (!rows.is_empty()).then(|| Self { rows, ..self.clone() })
    }
}

impl Schema for RowAddresses {
    const NAME: &'static str = ROW_ADDRESSES_NAME;
    const ID: SchemaId = ROW_ADDRESSES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::RowAddresses {
            database: Some(self.database.to_vec()),
            version: Some(self.version.0),
            rows: self.rows.iter().map(|row| proto::RowAddress {
                table_schema: Some(row.table.schema.clone()),
                table_name: Some(row.table.table.clone()),
                cell: match row.cell { Cell::Home => None, Cell::At(cell) => Some(cell) },
                owner: Some(row.owner),
                governed: Some(row.governed),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::RowAddresses::decode(bytes).map_err(|_| invalid())?;
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let version = Version(frame.version.ok_or_else(invalid)?);
        let rows = frame.rows.into_iter().map(|row| Ok(RowAddress {
            table: TableRef::new(row.table_schema.ok_or_else(invalid)?, row.table_name.ok_or_else(invalid)?),
            cell: row.cell.map_or(Cell::Home, Cell::At),
            owner: row.owner.ok_or_else(invalid)?,
            governed: row.governed.ok_or_else(invalid)?,
        })).collect::<Result<Vec<_>>>()?;
        Self::new(database, version, rows)
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid row addresses section")
}

#[cfg(test)]
mod tests {
    use super::*;

    // Fixtures are guesses (unrun).
    fn address(cell: Cell, governed: bool) -> RowAddress {
        RowAddress { table: TableRef::new("public", "notes"), cell, owner: 2, governed }
    }

    #[test]
    fn row_addresses_survive_the_codec_whole_and_carry_no_payload() {
        let rows = vec![address(Cell::At(7 << 32 | 3), true), address(Cell::Home, false)];
        let addresses = RowAddresses::new([4; 16], Version(9), rows).unwrap();
        assert_eq!(RowAddresses::try_decode(&addresses.encode().unwrap()).unwrap(), addresses);
    }

    #[test]
    fn an_address_decoded_after_an_erase_carries_no_key_even_if_legacy_bytes_name_one() {
        // R61: no erased key material. A row whose bytes still carry reserved field 3 (a key) decodes without it, and re-encodes without it.
        let addresses = RowAddresses::new([4; 16], Version(9), vec![address(Cell::At(1), true)]).unwrap();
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
        let addresses = RowAddresses::new([4; 16], Version(9), vec![address(Cell::At(1), false), address(Cell::At(2), false)]).unwrap();
        assert_eq!(addresses.retaining(|row| row.cell == Cell::At(2)).unwrap().rows().len(), 1);
        assert!(addresses.retaining(|_| false).is_none());
    }
}
