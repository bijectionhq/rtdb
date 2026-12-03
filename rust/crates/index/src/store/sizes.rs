//! Logical byte balances of the ordered store, kept by the fold as each write lands.

use ::store::derive;
use rtdb_types::{Anomaly, Result, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

use crate::fold_meta::FoldMeta;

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
}

pub struct StorageSizes {
    pub at: Basis,
    buckets: Vec<(SizeBucket, SizeBalance)>,
}

impl StorageSizes {
    /// The balances the fold holds at `meta`'s head.
    pub fn of(meta: &FoldMeta) -> Self {
        Self { at: meta.head().basis, buckets: meta.store_sizes().map(|(bucket, balance)| (*bucket, *balance)).collect() }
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
    use crate::fold_meta::{Cut, FoldMetaEffect};
    use rtdb_types::Timestamp;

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

    fn fold(meta: FoldMeta, position: u64, key: &[u8], before: Option<usize>, after: Option<usize>) -> Result<FoldMeta> {
        let meta = meta.advance(Cut { basis: Basis::new(INCARNATION, position), system_time: Timestamp(position as i64) })?;
        match size_change(key, before, after)? {
            Some((bucket, delta)) => meta.apply(FoldMetaEffect::StoreSize { bucket, delta }),
            None => Ok(meta),
        }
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
    fn folded_writes_keep_the_balances_a_point_read_returns() -> Result<()> {
        let presence = key(b"p", SizeFamily::Row, b'w', &[0]);
        let history = key(b"q", SizeFamily::Row, b'z', &[0, 1]);
        let posting = key(b"p", SizeFamily::Index, b'z', &[0]);
        let mut meta = FoldMeta::new(INCARNATION);
        meta = fold(meta, 1, &presence, None, Some(2))?;
        meta = fold(meta, 2, &history, None, Some(5))?;
        meta = fold(meta, 3, &history, Some(5), Some(2))?;
        meta = fold(meta, 4, &posting, None, Some(2))?;
        meta = fold(meta, 5, &posting, Some(2), None)?;
        let sizes = StorageSizes::of(&meta);
        assert_eq!(sizes.at, Basis::new(INCARNATION, 5));
        let buckets = sizes.buckets().map(|(bucket, balance)| (*bucket, *balance)).collect::<Vec<_>>();
        assert_eq!(buckets, [(SizeBucket { family: SizeFamily::Row, tablet: TABLET }, SizeBalance {
            key_bytes: (presence.len() + history.len()) as u64, value_bytes: 4, presences: 1,
        })], "an emptied bucket leaves the fold");
        Ok(())
    }

    #[test]
    fn a_removal_without_its_write_is_a_fold_fault() {
        let presence = key(b"p", SizeFamily::Row, b'w', &[0]);
        assert!(fold(FoldMeta::new(INCARNATION), 1, &presence, Some(2), None).is_err());
    }
}
