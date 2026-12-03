//! Logical byte balances of the ordered store at a cut.

use std::collections::BTreeMap;

use ::store::derive;
use rtdb_types::{Anomaly, Result, rtdb_v1::Basis};

use super::{KeyRange, StoreView, value_of};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum SizeFamily {
    Row = 16,
    Index = 17,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SizeBucket {
    pub family: SizeFamily,
    pub tablet: [u8; 16],
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SizeBalance {
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub presences: u64,
}

pub struct StorageSizes {
    pub at: Basis,
    buckets: BTreeMap<SizeBucket, SizeBalance>,
}

impl StorageSizes {
    pub fn buckets(&self) -> impl Iterator<Item = (&SizeBucket, &SizeBalance)> {
        self.buckets.iter()
    }
}

impl StoreView<'_> {
    /// The byte balances of the live keys in `range` at this view's cut. The read is bounded by what the request
    /// prefetched for `range`; a census of the whole store is the caller's paged loop.
    pub fn storage_sizes(&self, range: &KeyRange) -> Result<StorageSizes> {
        range.check()?;
        let mut buckets = BTreeMap::new();
        for (bytes, events) in self.entries(range, None, false)? {
            let Some(key) = sized_key(bytes) else { continue; };
            let Some(event) = self.visible(events) else { continue; };
            let value = u64::try_from(value_of(event)?.len()).map_err(|_| out_of_range())?;
            add(&mut buckets, key, value)?;
        }
        Ok(StorageSizes { at: self.cut().basis, buckets })
    }
}

fn out_of_range() -> Anomaly {
    Anomaly::fault("rtdb.store/size-balance", "Storage size balance is out of range")
}

fn add(buckets: &mut BTreeMap<SizeBucket, SizeBalance>, key: SizedKey, value: u64) -> Result<()> {
    let balance = buckets.entry(key.bucket).or_default();
    *balance = SizeBalance {
        key_bytes: balance.key_bytes.checked_add(key.bytes).ok_or_else(out_of_range)?,
        value_bytes: balance.value_bytes.checked_add(value).ok_or_else(out_of_range)?,
        presences: balance.presences + u64::from(key.presence),
    };
    Ok(())
}

#[derive(Clone, Copy)]
struct SizedKey {
    bucket: SizeBucket,
    bytes: u64,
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
        bytes: u64::try_from(key.len()).ok()?,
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
    use rtdb_format::data::{StoredEvent, StoredOperation};
    use rtdb_types::{Iid, Interval, StructFields, TableRef, Timestamp, Value};

    use super::*;
    use crate::{fold_meta::{Cut, FoldMeta}, store::{StoreReads, VALUE_COLUMN}, visibility::WRITTEN_BASIS_COLUMN};

    const INCARNATION: [u8; 16] = [7; 16];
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

    struct Rows(Vec<(Vec<u8>, Vec<StoredEvent>)>);

    impl StoreReads for Rows {
        fn point(&self, _table: &TableRef, _iid: Iid) -> Result<&[StoredEvent]> { Ok(&[]) }

        fn range(&self, _table: &TableRef, _lo: &[u8], _hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> { Ok(&self.0) }
    }

    fn row(cut: Cut, key: Vec<u8>, bytes: usize) -> (Vec<u8>, Vec<StoredEvent>) {
        let event = StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: cut.system_time,
            commit_position: 0, valid_time: Interval::new(cut.system_time, Timestamp::MAX).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                (VALUE_COLUMN.into(), Value::Binary(vec![0; bytes])),
                (WRITTEN_BASIS_COLUMN.into(), Value::Binary(cut.basis.to_bytes().to_vec())),
            ])),
            recency: None,
        };
        (key, vec![event])
    }

    #[test]
    fn sizes_count_only_well_formed_row_and_index_keys_outside_the_host_partition() -> Result<()> {
        let cut = Cut { basis: Basis::new(INCARNATION, 1), system_time: Timestamp(10) };
        let meta = FoldMeta::new(INCARNATION).advance(cut)?;
        let presence = key(b"p", SizeFamily::Row, b'w', &[0]);
        let history = key(b"q", SizeFamily::Row, b'z', &[0, 1]);
        let posting = key(b"p", SizeFamily::Index, b'z', &[0]);
        let host = key(b"host", SizeFamily::Row, b'w', &[0]);
        let mut malformed = presence.clone();
        malformed.truncate(malformed.len() - 2);
        let mut rows = [&presence, &history, &posting, &host, &malformed].map(|key| row(cut, key.clone(), 2)).to_vec();
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        let rows = Rows(rows);
        let sizes = StoreView::new(&rows, &meta, cut).storage_sizes(&KeyRange { start: Vec::new(), end: None })?;
        assert_eq!(sizes.at, cut.basis);
        assert_eq!(sizes.buckets().count(), 2);
        let balance = |family| sizes.buckets.get(&SizeBucket { family, tablet: TABLET }).copied();
        assert_eq!(balance(SizeFamily::Row), Some(SizeBalance {
            key_bytes: (presence.len() + history.len()) as u64, value_bytes: 4, presences: 1,
        }));
        assert_eq!(balance(SizeFamily::Index), Some(SizeBalance { key_bytes: posting.len() as u64, value_bytes: 2, presences: 0 }));
        Ok(())
    }
}
