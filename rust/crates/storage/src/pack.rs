//! The pack encoding: immutable objects back to back, a JSON index of each object's offset and length, and the index's length as eight big-endian bytes.

use std::collections::BTreeMap;
use std::ops::Range;

use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use crate::{Error, ObjectKey};

mod extent;
pub use extent::entry_fits;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackEntry { pub offset: u64, pub length: u64 }

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackIndex {
    pub entries: BTreeMap<String, PackEntry>,
    /// Every pack its writer knew of when writing this one; set on a block's pack.
    #[serde(default)]
    pub previous: Vec<String>,
    /// When the pack was written, in milliseconds since the epoch: by it a fork at a past block tells which releases came after the block.
    #[serde(default)]
    pub written_at_ms: Option<i64>,
}

/// Encodes a pack: the objects back to back, the index as JSON, and the index's length as eight big-endian bytes.
pub fn encode_pack(objects: &BTreeMap<String, Bytes>, previous: Vec<String>, written_at_ms: i64) -> (Bytes, PackIndex) {
    let mut bytes = BytesMut::new();
    let mut index = PackIndex { entries: BTreeMap::new(), previous, written_at_ms: Some(written_at_ms) };
    for (key, object) in objects {
        index.entries.insert(key.clone(), PackEntry { offset: bytes.len() as u64, length: object.len() as u64 });
        bytes.extend_from_slice(object);
    }
    let encoded = serde_json::to_vec(&index).expect("an index serializes");
    bytes.extend_from_slice(&encoded);
    bytes.put_u64(encoded.len() as u64);
    (bytes.freeze(), index)
}

/// Reads and checks a pack's index through `read`, refusing an entry outside the payload.
pub async fn read_pack_index_with<F, E>(
    pack: &ObjectKey, size: u64, maximum_index_bytes: usize, read: impl Fn(Range<u64>) -> F,
) -> std::result::Result<PackIndex, E>
where
    F: std::future::Future<Output = std::result::Result<Bytes, E>>,
    E: From<Error>,
{
    if size < 8 { return Err(Error::Task(format!("{pack} is too short to be a pack")).into()); }
    let trailer = read(size - 8..size).await?;
    let trailer = trailer.as_ref().try_into().map_err(|_| Error::Task(format!("{pack} has an incomplete trailer")))?;
    let length = u64::from_be_bytes(trailer);
    let payload_end = (size - 8).checked_sub(length).ok_or_else(|| Error::Task(format!("{pack} has a malformed trailer")))?;
    if length > maximum_index_bytes as u64 {
        return Err(Error::MessageTooLarge { size: usize::try_from(length).unwrap_or(usize::MAX), maximum: maximum_index_bytes }.into());
    }
    let encoded = read(payload_end..size - 8).await?;
    let index: PackIndex = serde_json::from_slice(&encoded).map_err(|error| Error::Task(format!("{pack} has a malformed index: {error}")))?;
    if index.entries.values().any(|entry| !entry_fits(entry.offset, entry.length, payload_end)) {
        return Err(Error::Task(format!("{pack} has an entry outside its payload")).into());
    }
    Ok(index)
}

