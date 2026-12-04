//! The pack encoding: immutable objects back to back, a JSON index of each object's offset and length, and the index's length as eight big-endian bytes.

use std::collections::BTreeMap;
use std::io::{self, IoSlice, Write};
use std::ops::Range;

use bytes::{Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use rtdb_types::store::{Error, ObjectKey};
use crate::storage::write_vectored::write_all_vectored;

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
    let (encoded, length) = pack_trailer(&index);
    bytes.extend_from_slice(&encoded);
    bytes.extend_from_slice(&length);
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


/// Writes a pack incrementally: each member is copied in as it is appended, and the index follows the last one.
pub struct PackWriter<W> { writer: W, position: u64, index: PackIndex }

impl<W: Write> PackWriter<W> {
    pub fn new(writer: W) -> Self {
        Self { writer, position: 0, index: PackIndex { entries: BTreeMap::new(), previous: Vec::new(), written_at_ms: None } }
    }

    /// Copies `member` in under `key`; a key appended twice is refused.
    pub fn append(&mut self, key: &str, member: &mut impl std::io::Read) -> std::io::Result<()> {
        if self.index.entries.contains_key(key) {
            return Err(duplicate_member(key));
        }
        let length = std::io::copy(member, &mut self.writer)?;
        self.index.entries.insert(key.to_owned(), PackEntry { offset: self.position, length });
        self.position += length;
        Ok(())
    }

    /// Writes the index and its length, returning the writer and the index.
    pub fn finish(mut self) -> std::io::Result<(W, PackIndex)> {
        let (encoded, length) = pack_trailer(&self.index);
        self.writer.write_all(&encoded)?;
        self.writer.write_all(&length)?;
        Ok((self.writer, self.index))
    }
}

pub fn write_buffered_pack(writer: &mut impl Write, members: &[(&str, &[u8])]) -> io::Result<PackIndex> {
    let mut index = PackIndex::default();
    let mut position = 0_u64;
    let mut slices = Vec::with_capacity(members.len() + 2);
    for &(key, bytes) in members {
        let length = bytes.len() as u64;
        if index.entries.insert(key.to_owned(), PackEntry { offset: position, length }).is_some() {
            return Err(duplicate_member(key));
        }
        position = position.checked_add(length).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "pack payload is too long"))?;
        if !bytes.is_empty() { slices.push(IoSlice::new(bytes)); }
    }
    let (encoded, length) = pack_trailer(&index);
    slices.push(IoSlice::new(&encoded));
    slices.push(IoSlice::new(&length));
    write_all_vectored(writer, &mut slices)?;
    Ok(index)
}

fn pack_trailer(index: &PackIndex) -> (Vec<u8>, [u8; 8]) {
    let encoded = serde_json::to_vec(index).expect("an index serializes");
    let length = (encoded.len() as u64).to_be_bytes();
    (encoded, length)
}

fn duplicate_member(key: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, format!("{key} is already in the pack"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffered_pack_preserves_streamed_bytes_and_offsets() {
        let large = vec![3; 80 * 1024];
        let members = [("z/large", large.as_slice()), ("a/empty", &b""[..]), ("m/small", &b"small"[..])];
        let mut streamed = PackWriter::new(Vec::new());
        for (key, mut bytes) in members { streamed.append(key, &mut bytes).unwrap(); }
        let (expected, expected_index) = streamed.finish().unwrap();

        let mut actual = Vec::new();
        let index = write_buffered_pack(&mut actual, &members).unwrap();
        assert_eq!(index, expected_index);
        assert_eq!(actual, expected);
        assert_eq!(index.entries["a/empty"], PackEntry { offset: large.len() as u64, length: 0 });
    }

    #[test]
    fn buffered_pack_rejects_duplicate_keys_before_writing() {
        let mut bytes = Vec::new();
        let error = write_buffered_pack(&mut bytes, &[("a", b"first"), ("a", b"again")]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(bytes.is_empty());
    }

    #[test]
    fn a_streamed_pack_decodes_like_an_encoded_one() {
        let objects: BTreeMap<String, Bytes> = [("a", &b"first"[..]), ("b/c", b"second")].into_iter()
            .map(|(key, bytes)| (key.to_owned(), Bytes::from_static(bytes))).collect();
        let mut writer = PackWriter::new(Vec::new());
        for (key, bytes) in &objects { writer.append(key, &mut bytes.as_ref()).unwrap(); }
        assert!(writer.append("a", &mut &b"again"[..]).is_err());
        let (streamed, index) = writer.finish().unwrap();
        let (encoded, _) = encode_pack(&objects, Vec::new(), 0);
        assert_eq!(&streamed[..streamed.len() - 8 - serde_json::to_vec(&index).unwrap().len()], &encoded[..11]);
        let name = ObjectKey::new("pack").unwrap();
        let size = streamed.len() as u64;
        let read = std::pin::pin!(read_pack_index_with(&name, size, usize::MAX, |range: Range<u64>| {
            std::future::ready(Ok::<_, Error>(Bytes::copy_from_slice(&streamed[range.start as usize..range.end as usize])))
        }));
        let std::task::Poll::Ready(decoded) = std::future::Future::poll(read, &mut std::task::Context::from_waker(std::task::Waker::noop())) else { unreachable!() };
        assert_eq!(decoded.unwrap().entries, index.entries);
    }
}
