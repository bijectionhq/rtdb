//! The ordered index's derived files.
//!
//! A maintenance step publishes the pages it wrote, with the checkpoint it reached, as one pack: a derived file the
//! writer records on the table's newest live tries, sealed, erased, collected and forked as every derived file is.
//! A pack covers the source positions after its predecessor's through its own, and its pages name earlier pages of
//! the same rebuild by generation, so a checkpoint reads through the chain of packs from its rebuild to itself.

use rtdb_store::ObjectRead;
use std::{collections::BTreeMap, io::Write, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::log::proto::ArtefactRecord;
use rtdb_columnar::object_keys::{ArtefactId, ORDERED_INDEX_ARTEFACT_KIND};
use rtdb_fold_persisted::inventory::TrieCatalog;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use {rtdb_value::error::Result, rtdb_budget::kernel::ObjectName};

use super::{CacheSynchronization, Definition, Exclusive, Memo, format_error};

const SPAN_VERSION: u8 = 2;
const SPAN_BYTES: usize = 1 + 4 * 8 + 32;
const MAGIC: &[u8; 8] = b"RTDBOIX1";
const FOOTER_BYTES: u64 = 4 * 8 + 8;
const DIGEST_BYTES: usize = 64;
const ENTRY_BYTES: usize = 8 + DIGEST_BYTES + 8 + 8;

/// Where one pack sits in its chain: the source positions after `after` through `through` it covers, the rebuild
/// (`scope`) it extends, and the source rows its checkpoint has replayed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PackSpan {
    pub scope: u64,
    pub after: i64,
    pub through: i64,
    pub source_rows: i64,
    pub erase_mask: [u8; 32],
}

impl PackSpan {
    pub fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(SPAN_BYTES);
        bytes.push(SPAN_VERSION);
        bytes.extend_from_slice(&self.scope.to_le_bytes());
        bytes.extend_from_slice(&self.after.to_le_bytes());
        bytes.extend_from_slice(&self.through.to_le_bytes());
        bytes.extend_from_slice(&self.source_rows.to_le_bytes());
        bytes.extend_from_slice(&self.erase_mask);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || format_error("Invalid ordered index pack record");
        if bytes.len() != SPAN_BYTES || bytes[0] != SPAN_VERSION {
            return Err(invalid());
        }
        let word = |at: usize| -> [u8; 8] { bytes[1 + at * 8..9 + at * 8].try_into().expect("eight bytes") };
        let span = Self {
            scope: u64::from_le_bytes(word(0)),
            after: i64::from_le_bytes(word(1)),
            through: i64::from_le_bytes(word(2)),
            source_rows: i64::from_le_bytes(word(3)),
            erase_mask: bytes[33..].try_into().expect("a 32-byte erase mask"),
        };
        if span.after < -1 || span.after >= span.through || span.source_rows < 0 || span.scope > span.through as u64 + 1 {
            return Err(invalid());
        }
        Ok(span)
    }
}

/// The record a pack of `definition` covering `span` is published under.
pub(super) fn record(definition: &Definition, span: PackSpan, length: u64) -> Result<ArtefactRecord> {
    let id = definition.artefact_id()?;
    Ok(ArtefactRecord {
        kind: Some(ORDERED_INDEX_ARTEFACT_KIND.into()),
        definition_ordinal: Some(id.ordinal),
        encoding: Some(id.encoding),
        definition_version: Some(definition.version),
        stats: Some(span.encode()),
        file_size: Some(i64::try_from(length).map_err(format_error)?),
        ..Default::default()
    })
}

/// One stored pack, and its page directory once a read has needed it.
pub(super) struct Pack {
    pub span: PackSpan,
    pub name: ObjectName,
    pub key: ObjectKey,
    length: u64,
    directory: Memo<Directory>,
}

struct Directory {
    pages: BTreeMap<(i64, String), (u64, u64)>,
    manifest: (u64, u64),
    _charge: Arc<MemoryReservation>,
}

/// Every pack of `definition`'s version the table's live tries record, by object name, whatever its rebuild.
fn recorded(catalog: &TrieCatalog, definition: &Definition, caches: &dyn CacheSynchronization) -> Result<BTreeMap<ObjectName, Arc<Pack>>> {
    let id = definition.artefact_id()?;
    let mut packs = BTreeMap::new();
    for trie in catalog.iter_tries(&definition.table) {
        for (record, object) in trie.derived_files() {
            if !names(record, &id, definition.version) || packs.contains_key(&object.name) { continue; }
            let length = record.file_size.and_then(|size| u64::try_from(size).ok())
                .ok_or_else(|| format_error("An ordered index pack records no length"))?;
            packs.insert(object.name, Arc::new(Pack {
                span: PackSpan::decode(record.stats())?, name: object.name, key: object.key.clone(), length,
                directory: Memo::new(caches),
            }));
        }
    }
    Ok(packs)
}

/// Whether `record` is a pack of the definition `id` names at `version`.
pub(super) fn names(record: &ArtefactRecord, id: &ArtefactId, version: i64) -> bool {
    record.kind() == ORDERED_INDEX_ARTEFACT_KIND && record.names(id) && record.definition_version() == version
}

/// The packs of one complete chain, from its rebuild to its newest, oldest first.
pub(super) struct Chain {
    packs: Vec<Arc<Pack>>,
}

impl Chain {
    pub fn head(&self) -> PackSpan {
        self.packs.last().expect("a chain holds its rebuild").span
    }
}

/// `definition`'s newest chain through at most `through` whose every pack a live trie still records.
/// A pack whose trie compaction replaced, or whose file an erase punctured, breaks every chain through it.
pub(super) fn chain(catalog: &TrieCatalog, definition: &Definition, through: i64, erase_mask: [u8; 32], caches: &dyn CacheSynchronization) -> Result<Option<Chain>> {
    let mut packs = recorded(catalog, definition, caches)?;
    packs.retain(|_, pack| pack.span.erase_mask == erase_mask);
    let by_end: BTreeMap<(u64, i64), &Arc<Pack>> = packs.values().map(|pack| ((pack.span.scope, pack.span.through), pack)).collect();
    let mut heads: Vec<&Arc<Pack>> = packs.values().filter(|pack| pack.span.through <= through).collect();
    heads.sort_by_key(|pack| std::cmp::Reverse((pack.span.through, pack.span.scope)));
    'heads: for head in heads {
        let mut chain = vec![Arc::clone(head)];
        let mut after = head.span.after;
        while after >= 0 {
            let Some(previous) = by_end.get(&(head.span.scope, after)) else { continue 'heads; };
            chain.push(Arc::clone(previous));
            after = previous.span.after;
        }
        chain.reverse();
        return Ok(Some(Chain { packs: chain }));
    }
    Ok(None)
}

/// Where a tree reads and writes its pages: the packs of the chain it extends, and the pages it has written since.
pub(super) struct PackPages {
    store: Option<Arc<dyn ObjectStore>>,
    packs: Vec<Arc<Pack>>,
    staged: Exclusive<BTreeMap<(i64, String), (Bytes, Arc<MemoryReservation>)>>,
}

impl PackPages {
    /// Pages with no stored pack behind them.
    #[cfg(test)]
    pub fn empty() -> Arc<Self> {
        Arc::new(Self {
            store: None,
            packs: Vec::new(),
            staged: Exclusive::new(crate::effects::test::RUNTIME.caches, BTreeMap::new()),
        })
    }

    /// Pages over `chain`'s packs, read from `store`, or over none.
    pub fn over(store: &Arc<dyn ObjectStore>, chain: Option<&Chain>, caches: &dyn CacheSynchronization) -> Arc<Self> {
        Arc::new(Self {
            store: Some(Arc::clone(store)),
            packs: chain.map_or_else(Vec::new, |chain| chain.packs.clone()),
            staged: Exclusive::new(caches, BTreeMap::new()),
        })
    }

    pub fn has_staged(&self) -> bool {
        self.staged.with(|staged| !staged.is_empty())
    }

    pub fn stage(&self, generation: i64, digest: String, bytes: Bytes, charge: Arc<MemoryReservation>) {
        self.staged.with(|staged| {
            staged.entry((generation, digest)).or_insert((bytes, charge));
        });
    }

    /// The page written at `generation` with SHA-256 `digest`, from this tree's writes or the pack covering its generation.
    pub async fn read(&self, generation: i64, digest: &str, size: usize, memory: &Arc<MemoryBudget>) -> Result<Bytes> {
        if let Some(bytes) = self.staged.with(|staged| staged.get(&(generation, digest.to_owned())).map(|(bytes, _)| bytes.clone())) {
            return Ok(bytes);
        }
        let missing = || format_error("An ordered index page is in no pack of its chain");
        let pack = self.packs.iter().find(|pack| pack.span.after < generation && generation <= pack.span.through).ok_or_else(missing)?;
        let directory = self.directory(pack, memory).await?;
        let &(offset, length) = directory.pages.get(&(generation, digest.to_owned())).ok_or_else(missing)?;
        if length != size as u64 {
            return Err(format_error("Ordered index page length differs from its reference"));
        }
        self.range(pack, offset, length).await
    }

    /// The checkpoint the chain's newest pack records, or `None` over no pack.
    pub async fn manifest(&self, memory: &Arc<MemoryBudget>) -> Result<Option<Bytes>> {
        let Some(head) = self.packs.last() else { return Ok(None) };
        let directory = self.directory(head, memory).await?;
        let (offset, length) = directory.manifest;
        self.range(head, offset, length).await.map(Some)
    }

    async fn range(&self, pack: &Pack, offset: u64, length: u64) -> Result<Bytes> {
        let store = self.store.as_ref().ok_or_else(|| format_error("Ordered index pages have no store"))?;
        let end = offset.checked_add(length).filter(|end| *end <= pack.length)
            .ok_or_else(|| format_error("An ordered index pack range exceeds its file"))?;
        let bytes = store.read_object(&pack.key, ObjectRead::Range(offset..end)).await?;
        if bytes.len() as u64 != length {
            return Err(format_error("An ordered index pack range changed length"));
        }
        Ok(bytes)
    }

    async fn directory(&self, pack: &Pack, memory: &Arc<MemoryBudget>) -> Result<Arc<Directory>> {
        pack.directory.get_or_try_init(async {
            let footer = pack.length.checked_sub(FOOTER_BYTES).ok_or_else(|| format_error("An ordered index pack is shorter than its footer"))?;
            let tail = self.range(pack, footer, FOOTER_BYTES).await?;
            let word = |at: usize| u64::from_le_bytes(tail[at * 8..at * 8 + 8].try_into().expect("eight bytes"));
            if &tail[32..40] != MAGIC {
                return Err(format_error("An ordered index pack has no footer"));
            }
            let (manifest_offset, manifest_length, directory_offset, count) = (word(0), word(1), word(2), word(3));
            let directory_length = count.checked_mul(ENTRY_BYTES as u64)
                .filter(|length| directory_offset.checked_add(*length) == Some(footer))
                .ok_or_else(|| format_error("An ordered index pack directory is malformed"))?;
            let charge = memory.reserve(usize::try_from(directory_length).map_err(format_error)?.saturating_mul(2).saturating_add(256))?;
            let entries = self.range(pack, directory_offset, directory_length).await?;
            let mut pages = BTreeMap::new();
            for entry in entries.chunks_exact(ENTRY_BYTES) {
                let generation = i64::from_le_bytes(entry[..8].try_into().expect("eight bytes"));
                let digest = std::str::from_utf8(&entry[8..8 + DIGEST_BYTES]).map_err(format_error)?.to_owned();
                let at = 8 + DIGEST_BYTES;
                let offset = u64::from_le_bytes(entry[at..at + 8].try_into().expect("eight bytes"));
                let length = u64::from_le_bytes(entry[at + 8..at + 16].try_into().expect("eight bytes"));
                if offset.checked_add(length).is_none_or(|end| end > manifest_offset) {
                    return Err(format_error("An ordered index pack page exceeds its pages"));
                }
                pages.insert((generation, digest), (offset, length));
            }
            if manifest_offset.checked_add(manifest_length) != Some(directory_offset) {
                return Err(format_error("An ordered index pack manifest is malformed"));
            }
            Ok(Directory { pages, manifest: (manifest_offset, manifest_length), _charge: charge })
        }).await
    }

    /// Writes the staged pages, manifest, directory and footer to the supplied output and returns their total length.
    pub fn write_pack(&self, mut output: impl Write, manifest: &[u8]) -> Result<u64> {
        self.staged.with(|staged| {
            let mut directory = Vec::with_capacity(staged.len().saturating_mul(ENTRY_BYTES));
            let mut offset = 0u64;
            for ((generation, digest), (bytes, _)) in staged.iter() {
                if digest.len() != DIGEST_BYTES {
                    return Err(format_error("Invalid ordered index page address"));
                }
                output.write_all(bytes).map_err(format_error)?;
                directory.extend_from_slice(&generation.to_le_bytes());
                directory.extend_from_slice(digest.as_bytes());
                directory.extend_from_slice(&offset.to_le_bytes());
                directory.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                offset += bytes.len() as u64;
            }
            let manifest_offset = offset;
            output.write_all(manifest).map_err(format_error)?;
            let directory_offset = manifest_offset + manifest.len() as u64;
            output.write_all(&directory).map_err(format_error)?;
            for word in [manifest_offset, manifest.len() as u64, directory_offset, staged.len() as u64] {
                output.write_all(&word.to_le_bytes()).map_err(format_error)?;
            }
            output.write_all(MAGIC).map_err(format_error)?;
            output.flush().map_err(format_error)?;
            Ok(directory_offset + directory.len() as u64 + FOOTER_BYTES)
        })
    }

    #[cfg(test)]
    pub fn replace_staged(&self, generation: i64, digest: &str, bytes: Bytes) {
        self.staged.with(|staged| {
            if let Some((held, _)) = staged.get_mut(&(generation, digest.to_owned())) {
                *held = bytes;
            }
        });
    }

    #[cfg(test)]
    pub fn staged_bytes(&self, generation: i64, digest: &str) -> Option<Bytes> {
        self.staged.with(|staged| staged.get(&(generation, digest.to_owned())).map(|(bytes, _)| bytes.clone()))
    }

    #[cfg(test)]
    pub fn of_packs(store: &Arc<dyn ObjectStore>, packs: Vec<(PackSpan, ObjectKey, u64)>) -> Arc<Self> {
        let caches = crate::effects::test::RUNTIME.caches;
        let packs = packs.into_iter().enumerate().map(|(sequence, (span, key, length))| Arc::new(Pack {
            span, key, length, name: test_name(sequence as u64), directory: Memo::new(caches),
        })).collect();
        Arc::new(Self { store: Some(Arc::clone(store)), packs, staged: Exclusive::new(caches, BTreeMap::new()) })
    }
}

#[cfg(test)]
fn test_name(sequence: u64) -> ObjectName {
    let producer: rtdb_columnar::object_keys::PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().expect("a producer name");
    rtdb_columnar::object_keys::PhysicalObjectName { sequence, ..producer }.history_name()
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use rtdb_testkit::memory_store::MemoryStore;

    use super::*;

    fn digest(byte: u8) -> String { format!("{byte:02x}").repeat(32) }

    #[test]
    fn a_pack_span_round_trips_and_refuses_an_empty_range() -> Result<()> {
        let span = PackSpan { scope: 4, after: 3, through: 9, source_rows: 12, erase_mask: [0; 32] };
        assert_eq!(PackSpan::decode(&span.encode())?, span);
        assert!(PackSpan::decode(&PackSpan { after: 9, ..span }.encode()).is_err());
        assert!(PackSpan::decode(&PackSpan { scope: 11, ..span }.encode()).is_err());
        Ok(())
    }

    #[test]
    fn a_pack_span_refuses_the_format_without_an_erase_mask() {
        let mut old = vec![0; 1 + 4 * 8];
        old[0] = 1;
        old[9..17].copy_from_slice(&(-1i64).to_le_bytes());
        assert!(PackSpan::decode(&old).is_err());
    }

    #[tokio::test]
    async fn a_written_pack_serves_its_pages_and_manifest_by_generation() -> Result<()> {
        let memory = MemoryBudget::new(1 << 20);
        let staging = PackPages::empty();
        staging.stage(4, digest(1), Bytes::from_static(b"first"), memory.reserve(5)?);
        staging.stage(6, digest(2), Bytes::from_static(b"second"), memory.reserve(6)?);
        let mut output = Vec::new();
        let length = staging.write_pack(&mut output, b"manifest")?;
        assert_eq!(length, output.len() as u64);
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let key = ObjectKey::new("test/ordered-pack")?;
        store.put(&key, Bytes::from(output)).await?;
        let span = PackSpan { scope: 0, after: -1, through: 6, source_rows: 2, erase_mask: [0; 32] };
        let pages = PackPages::of_packs(&store, vec![(span, key, length)]);
        assert_eq!(pages.read(6, &digest(2), 6, &memory).await?, Bytes::from_static(b"second"));
        assert_eq!(pages.read(4, &digest(1), 5, &memory).await?, Bytes::from_static(b"first"));
        assert!(pages.read(4, &digest(1), 4, &memory).await.is_err(), "a reference of another length is refused");
        assert!(pages.read(7, &digest(1), 5, &memory).await.is_err(), "no pack covers a later generation");
        assert_eq!(pages.manifest(&memory).await?, Some(Bytes::from_static(b"manifest")));
        Ok(())
    }
}
