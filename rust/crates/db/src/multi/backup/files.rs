use std::{collections::{BTreeMap, BTreeSet}, ops::Range};

use rtdb_crypt::Plaintext;
use rtdb_format::journal::{ObjectId, ObjectKind};
use rtdb_index::branches::BranchCut;
use rtdb_tx::transact::TransactState;
use rtdb_types::{PhysicalObjectVersion, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{backup_too_large, invalid_backup, prestage::MAX_RECEIPT_BYTES};

const MAX_FILES: usize = 4_096;
const FILE_ID_BYTES: usize = 16 + 8 + 8 + 32;
const INDEX_HEADER: &[u8] = b"RTDBBFI\x02";
pub(super) const MAX_INDEX_BYTES: usize = INDEX_HEADER.len() + 4 + (2 * FILE_ID_BYTES + 33) * MAX_FILES + 4096;

pub(super) struct ArchivedFiles {
    plaintext: Plaintext,
    entries: Vec<(ObjectId, Attachment<Range<usize>>)>,
}

pub(super) enum Attachment<T> {
    Inline(T),
    Prepared(T),
}

impl ArchivedFiles {
    pub(super) fn decode(plaintext: Plaintext, cut: BranchCut) -> Result<(TransactState, Self)> {
        let (checkpoint, files) = Self::parse(plaintext, Uuid::from_bytes(cut.basis.incarnation()))?;
        if files.is_empty() { return Err(invalid_backup()); }
        let transactions = TransactState::decode_binary_checkpoint(&files.plaintext.bytes[checkpoint], cut)?;
        Ok((transactions, files))
    }

    pub(super) fn parse(plaintext: Plaintext, source_database: Uuid) -> Result<(Range<usize>, Self)> {
        let mut input: &[u8] = &plaintext.bytes;
        let payload_len = read_len(&mut input)?;
        let count = read_len(&mut input)?;
        if count > MAX_FILES { return Err(invalid_backup()); }
        let start = plaintext.bytes.len() - input.len();
        take(&mut input, payload_len)?;
        let payload = start..start + payload_len;
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let source = read_id(&mut input)?;
            if source.database != source_database || entries.last().is_some_and(|(prior, _)| *prior >= source) {
                return Err(invalid_backup());
            }
            let kind = take(&mut input, 1)?[0];
            let length = read_len(&mut input)?;
            let start = plaintext.bytes.len() - input.len();
            take(&mut input, length)?;
            let range = start..start + length;
            let attachment = match kind {
                0 => Attachment::Inline(range),
                1 if length <= MAX_RECEIPT_BYTES => Attachment::Prepared(range),
                _ => return Err(invalid_backup()),
            };
            entries.push((source, attachment));
        }
        if !input.is_empty() {
            return Err(invalid_backup());
        }
        Ok((payload, Self { plaintext, entries }))
    }

    pub(super) fn as_bytes(&self) -> &[u8] {
        &self.plaintext.bytes
    }

    pub(super) fn is_empty(&self) -> bool { self.entries.is_empty() }

    pub(super) fn entries(&self) -> impl ExactSizeIterator<Item = (ObjectId, Attachment<&[u8]>)> + '_ {
        self.entries.iter().map(|(id, attachment)| {
            (*id, match attachment {
                Attachment::Inline(range) => Attachment::Inline(&self.plaintext.bytes[range.clone()]),
                Attachment::Prepared(range) => Attachment::Prepared(&self.plaintext.bytes[range.clone()]),
            })
        })
    }
}

pub(super) fn archive_prefix(checkpoint: &[u8], count: usize) -> Result<Vec<u8>> {
    let mut output = Vec::with_capacity(8 + checkpoint.len());
    write_len(&mut output, checkpoint.len())?;
    if count > MAX_FILES { return Err(backup_too_large()); }
    write_len(&mut output, count)?;
    output.extend_from_slice(checkpoint);
    Ok(output)
}

pub(super) fn append_archive_file(output: &mut Vec<u8>, id: ObjectId, attachment: Attachment<&[u8]>) -> Result<()> {
    let (kind, data) = match attachment { Attachment::Inline(data) => (0, data), Attachment::Prepared(data) => (1, data) };
    write_id(output, id);
    output.push(kind);
    write_len(output, data.len())?;
    output.extend_from_slice(data);
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackupFileRelocation {
    pub source_file: ObjectId,
    pub destination_file: ObjectId,
}

#[derive(Default)]
pub(super) struct RelocationIndex {
    pub relocations: Vec<BackupFileRelocation>,
    pub prepared_versions: BTreeMap<ObjectId, [u8; 32]>,
}

pub(super) fn encode_relocations(index: &RelocationIndex) -> Result<Vec<u8>> {
    let mut output = INDEX_HEADER.to_vec();
    let relocations = &index.relocations;
    write_count(&mut output, relocations.len())?;
    for relocation in relocations {
        write_id(&mut output, relocation.source_file);
        write_id(&mut output, relocation.destination_file);
        if let Some(version) = index.prepared_versions.get(&relocation.destination_file) {
            output.push(1);
            output.extend_from_slice(version);
        } else {
            output.push(0);
        }
    }
    Ok(output)
}

pub(super) fn decode_relocations(
    input: &[u8], source_database: Uuid, index_id: ObjectId,
) -> Result<RelocationIndex> {
    let mut input = input.strip_prefix(INDEX_HEADER).ok_or_else(invalid_backup)?;
    let count = read_count(&mut input)?;
    let mut relocations: Vec<BackupFileRelocation> = Vec::with_capacity(count);
    let mut destinations = BTreeSet::new();
    let mut prepared_versions = BTreeMap::new();
    for _ in 0..count {
        let source_file = read_id(&mut input)?;
        let destination_file = read_id(&mut input)?;
        if source_file.database != source_database
            || destination_file.database != index_id.database
            || (destination_file.epoch, destination_file.seq) >= (index_id.epoch, index_id.seq)
            || relocations.last().is_some_and(|prior| prior.source_file >= source_file)
            || !destinations.insert(destination_file)
        {
            return Err(invalid_backup());
        }
        relocations.push(BackupFileRelocation { source_file, destination_file });
        match take(&mut input, 1)?[0] {
            0 => (),
            1 => { prepared_versions.insert(destination_file, take(&mut input, 32)?.try_into().unwrap()); }
            _ => return Err(invalid_backup()),
        }
    }
    if !input.is_empty() {
        return Err(invalid_backup());
    }
    Ok(RelocationIndex { relocations, prepared_versions })
}

pub(super) fn version_digest(version: &PhysicalObjectVersion) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.recovery.prepared-version/v1\0");
    for field in [
        Some(version.namespace.bucket.as_str()), version.namespace.endpoint.as_deref(),
        version.namespace.region.as_deref(), Some(version.key.as_str()), Some(version.version.as_str()),
    ] {
        if let Some(value) = field {
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        } else {
            digest.update(u64::MAX.to_be_bytes());
        }
    }
    digest.finalize().into()
}

fn write_id(output: &mut Vec<u8>, id: ObjectId) {
    output.extend_from_slice(id.database.as_bytes());
    output.extend_from_slice(&id.epoch.to_be_bytes());
    output.extend_from_slice(&id.seq.to_be_bytes());
    output.extend_from_slice(&id.digest);
}

fn read_id(input: &mut &[u8]) -> Result<ObjectId> {
    let (id, rest) = input.split_first_chunk::<FILE_ID_BYTES>().ok_or_else(invalid_backup)?;
    *input = rest;
    Ok(ObjectId {
        database: Uuid::from_bytes(id[..16].try_into().unwrap()),
        kind: ObjectKind::File,
        epoch: u64::from_be_bytes(id[16..24].try_into().unwrap()),
        seq: u64::from_be_bytes(id[24..32].try_into().unwrap()),
        digest: id[32..].try_into().unwrap(),
    })
}

fn write_len(output: &mut Vec<u8>, length: usize) -> Result<()> {
    let length = u32::try_from(length).map_err(|_| backup_too_large())?;
    output.extend_from_slice(&length.to_be_bytes());
    Ok(())
}

fn read_len(input: &mut &[u8]) -> Result<usize> {
    let (length, rest) = input.split_first_chunk::<4>().ok_or_else(invalid_backup)?;
    *input = rest;
    Ok(u32::from_be_bytes(*length) as usize)
}

fn write_count(output: &mut Vec<u8>, count: usize) -> Result<()> {
    if !(1..=MAX_FILES).contains(&count) {
        return Err(backup_too_large());
    }
    write_len(output, count)
}

fn read_count(input: &mut &[u8]) -> Result<usize> {
    let count = read_len(input)?;
    if !(1..=MAX_FILES).contains(&count) {
        return Err(invalid_backup());
    }
    Ok(count)
}

fn take<'a>(input: &mut &'a [u8], length: usize) -> Result<&'a [u8]> {
    let (value, rest) = input.split_at_checked(length).ok_or_else(invalid_backup)?;
    *input = rest;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relocation_index_uses_the_same_encoding_with_or_without_prepared_versions() {
        let source_database = Uuid::from_u128(1);
        let source = ObjectId { database: source_database, kind: ObjectKind::File, epoch: 1, seq: 1, digest: [1; 32] };
        let destination = ObjectId { database: Uuid::from_u128(2), digest: [2; 32], ..source };
        let index_id = ObjectId { seq: 2, digest: [3; 32], ..destination };
        let mut index = RelocationIndex {
            relocations: vec![BackupFileRelocation { source_file: source, destination_file: destination }],
            prepared_versions: BTreeMap::new(),
        };
        let encoded = encode_relocations(&index).unwrap();
        assert_eq!(encoded.last(), Some(&0));
        let stored = decode_relocations(&encoded, source_database, index_id).unwrap();
        assert_eq!(stored.relocations, index.relocations);
        assert!(stored.prepared_versions.is_empty());

        index.prepared_versions.insert(destination, [4; 32]);
        let with_version = encode_relocations(&index).unwrap();
        assert_eq!(&encoded[..INDEX_HEADER.len()], &with_version[..INDEX_HEADER.len()]);
        let stored = decode_relocations(&with_version, source_database, index_id).unwrap();
        assert_eq!(stored.relocations, index.relocations);
        assert_eq!(stored.prepared_versions, index.prepared_versions);
    }
}
