//! Logical byte balances of the ordered store, one row of [`store_sizes_table`] per bucket, rewritten by each
//! transaction whose writes move it.

use ::store::derive;
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, ordered::StructFields, value::Value, position::WireBasis as Basis};
use serde::{Deserialize, Serialize};

use crate::meta::store_rows::STORE_SCHEMA;

pub fn store_sizes_table() -> TableRef { TableRef::new(STORE_SCHEMA, "sizes") }

const KEY_BYTES: &str = "key_bytes";
const VALUE_BYTES: &str = "value_bytes";
const PRESENCES: &str = "presences";

pub const SIZE_COLUMNS: [&str; 4] = ["_id", KEY_BYTES, VALUE_BYTES, PRESENCES];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum SizeFamily {
    Row = 16,
    Index = 17,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SizeBucket {
    pub family: SizeFamily,
    pub tablet: [u8; 16],
}

impl SizeBucket {
    /// The bucket's row `_id`: its family byte, then its tablet.
    pub fn id(&self) -> EntityId {
        let mut id = vec![self.family as u8];
        id.extend_from_slice(&self.tablet);
        EntityId::Binary(id)
    }

    fn from_id(id: &[u8]) -> Option<Self> {
        let (&family, tablet) = id.split_first()?;
        let family = match family {
            byte if byte == SizeFamily::Row as u8 => SizeFamily::Row,
            byte if byte == SizeFamily::Index as u8 => SizeFamily::Index,
            _ => return None,
        };
        Some(Self { family, tablet: tablet.try_into().ok()? })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SizeBalance {
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub presences: u64,
}

/// What one write did to its bucket's balance.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SizeDelta {
    pub key_bytes: i64,
    pub value_bytes: i64,
    pub presences: i64,
}

impl SizeDelta {
    pub fn is_zero(&self) -> bool { *self == Self::default() }

    pub fn plus(self, other: Self) -> Result<Self> {
        Ok(Self {
            key_bytes: self.key_bytes.checked_add(other.key_bytes).ok_or_else(out_of_range)?,
            value_bytes: self.value_bytes.checked_add(other.value_bytes).ok_or_else(out_of_range)?,
            presences: self.presences.checked_add(other.presences).ok_or_else(out_of_range)?,
        })
    }
}

impl SizeBalance {
    /// A balance that would go negative is a fold fault: every removal follows the write it removes.
    pub fn apply(self, delta: SizeDelta) -> Result<Self> {
        let add = |balance: u64, delta: i64| balance.checked_add_signed(delta).ok_or_else(out_of_range);
        Ok(Self {
            key_bytes: add(self.key_bytes, delta.key_bytes)?,
            value_bytes: add(self.value_bytes, delta.value_bytes)?,
            presences: add(self.presences, delta.presences)?,
        })
    }

    pub fn is_empty(&self) -> bool { *self == Self::default() }

    /// The bucket's row.
    pub fn cells(&self, bucket: &SizeBucket) -> Result<StructFields<Value>> {
        let EntityId::Binary(id) = bucket.id() else { unreachable!("a size row is keyed by bytes") };
        let signed = |bytes: u64| i64::try_from(bytes).map(Value::I64).map_err(|_| out_of_range());
        Ok(StructFields::from([
            ("_id".into(), Value::Binary(id)),
            (KEY_BYTES.into(), signed(self.key_bytes)?),
            (VALUE_BYTES.into(), signed(self.value_bytes)?),
            (PRESENCES.into(), signed(self.presences)?),
        ]))
    }

    /// The balance a row holds; no cells, as for a deleted row, is an empty balance.
    pub fn from_cells(cells: Option<&StructFields<Value>>) -> Result<Self> {
        let Some(cells) = cells else { return Ok(Self::default()); };
        let column = |name| match cells.get(name) {
            Some(Value::I64(bytes)) => u64::try_from(*bytes).map_err(|_| malformed()),
            _ => Err(malformed()),
        };
        Ok(Self { key_bytes: column(KEY_BYTES)?, value_bytes: column(VALUE_BYTES)?, presences: column(PRESENCES)? })
    }
}

fn malformed() -> Anomaly {
    Anomaly::fault("rtdb.store/size-row", "A store size row is malformed")
}

pub struct StorageSizes {
    pub at: Basis,
    buckets: Vec<(SizeBucket, SizeBalance)>,
}

impl StorageSizes {
    /// The balances at `at`, from every entity of [`store_sizes_table`] as read there, newest version first.
    pub fn from_rows(at: Basis, entities: &[(Vec<u8>, Vec<StoredEvent>)], system_time: rtdb_value::timestamp::Timestamp) -> Result<Self> {
        let mut buckets = Vec::new();
        for (_, events) in entities {
            let Some(current) = events.iter().find(|event| event.valid_time.contains(system_time)) else { continue; };
            let StoredOperation::Put(cells) = &current.operation else { continue; };
            let Some(Value::Binary(id)) = cells.get("_id") else { return Err(malformed()); };
            let bucket = SizeBucket::from_id(id).ok_or_else(malformed)?;
            let balance = SizeBalance::from_cells(Some(cells))?;
            if !balance.is_empty() { buckets.push((bucket, balance)); }
        }
        buckets.sort_by_key(|(bucket, _)| *bucket);
        Ok(Self { at, buckets })
    }

    pub fn buckets(&self) -> impl Iterator<Item = (&SizeBucket, &SizeBalance)> {
        self.buckets.iter().map(|(bucket, balance)| (bucket, balance))
    }
}

/// The change to the store's balances when the live value of `key` goes from `before` to `after` bytes, or `None`
/// for a key outside the sized families.
pub fn size_change(key: &[u8], before: Option<usize>, after: Option<usize>) -> Result<Option<(SizeBucket, SizeDelta)>> {
    let Some(sized) = sized_key(key) else { return Ok(None); };
    let signed = |bytes: usize| i64::try_from(bytes).map_err(|_| out_of_range());
    let side = |value: Option<usize>| -> Result<SizeDelta> {
        let Some(value) = value else { return Ok(SizeDelta::default()); };
        Ok(SizeDelta { key_bytes: signed(sized.bytes)?, value_bytes: signed(value)?, presences: i64::from(sized.presence) })
    };
    let (before, after) = (side(before)?, side(after)?);
    let delta = SizeDelta {
        key_bytes: after.key_bytes - before.key_bytes,
        value_bytes: after.value_bytes - before.value_bytes,
        presences: after.presences - before.presences,
    };
    Ok(Some((sized.bucket, delta)))
}

fn out_of_range() -> Anomaly {
    Anomaly::fault("rtdb.store/size-balance", "Storage size balance is out of range")
}

#[derive(Clone, Copy)]
struct SizedKey {
    bucket: SizeBucket,
    bytes: usize,
    presence: bool,
}

fn sized_key(key: &[u8]) -> Option<SizedKey> {
    let prefix = derive::partition_prefix_len(key)?;
    if &key[2..prefix] == b"host" { return None; }
    let family = match *key.get(prefix)? {
        byte if byte == SizeFamily::Row as u8 => SizeFamily::Row,
        byte if byte == SizeFamily::Index as u8 => SizeFamily::Index,
        _ => return None,
    };
    let (_, world_end) = derive::place_bounds(key)?;
    decode_id(&key[prefix + 1..world_end - 2])?;
    let tablet_end = derive::segment_end(key, world_end)?;
    let tablet = decode_id(&key[world_end..tablet_end - 2])?;
    let address_end = derive::segment_end(key, tablet_end)?;
    Some(SizedKey {
        bucket: SizeBucket { family, tablet },
        bytes: key.len(),
        presence: family == SizeFamily::Row && key[address_end..] == [0],
    })
}

fn decode_id(mut encoded: &[u8]) -> Option<[u8; 16]> {
    let mut id = [0; 16];
    for byte in &mut id {
        let (&next, rest) = encoded.split_first()?;
        *byte = next;
        encoded = if next == 0 { rest.strip_prefix(&[0xff])? } else { rest };
    }
    encoded.is_empty().then_some(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLET: [u8; 16] = [0; 16];

    fn key(partition: &[u8], family: SizeFamily, world: u8, tail: &[u8]) -> Vec<u8> {
        let mut key = (partition.len() as u16).to_be_bytes().to_vec();
        key.extend_from_slice(partition);
        key.push(family as u8);
        key.extend_from_slice(&[world; 16]);
        key.extend_from_slice(&[0, 1]);
        for _ in TABLET {
            key.extend_from_slice(&[0, 0xff]);
        }
        key.extend_from_slice(&[0, 1, b'a', 0, 1]);
        key.extend_from_slice(tail);
        key
    }

    #[test]
    fn only_well_formed_row_and_index_keys_outside_the_host_partition_are_sized() -> Result<()> {
        let presence = key(b"p", SizeFamily::Row, b'w', &[0]);
        let posting = key(b"p", SizeFamily::Index, b'z', &[0]);
        let host = key(b"host", SizeFamily::Row, b'w', &[0]);
        let mut malformed = presence.clone();
        malformed.truncate(malformed.len() - 2);
        assert!(size_change(&host, None, Some(2))?.is_none());
        assert!(size_change(&malformed, None, Some(2))?.is_none());
        assert_eq!(size_change(&presence, None, Some(2))?.map(|(bucket, _)| bucket.family), Some(SizeFamily::Row));
        assert_eq!(size_change(&posting, None, Some(2))?.map(|(bucket, _)| bucket.family), Some(SizeFamily::Index));
        Ok(())
    }

    #[test]
    fn a_balance_row_reads_back_as_the_balance_and_bucket_it_was_written_from() -> Result<()> {
        let bucket = SizeBucket { family: SizeFamily::Index, tablet: [9; 16] };
        let balance = SizeBalance { key_bytes: 30, value_bytes: 4, presences: 0 };
        let cells = balance.cells(&bucket)?;
        assert_eq!(SizeBalance::from_cells(Some(&cells))?, balance);
        let Some(Value::Binary(id)) = cells.get("_id") else { panic!("a size row has a binary id") };
        assert_eq!(SizeBucket::from_id(id), Some(bucket));
        Ok(())
    }

    #[test]
    fn a_removal_without_its_write_is_a_fault() {
        let presence = key(b"p", SizeFamily::Row, b'w', &[0]);
        let (_, delta) = size_change(&presence, Some(2), None).unwrap().unwrap();
        assert!(SizeBalance::default().apply(delta).is_err());
    }
}
