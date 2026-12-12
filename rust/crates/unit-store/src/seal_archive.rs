//! Immutable evidence packs and their per-database manifest.

use crate::unit_store::UnitStore;
use std::{collections::BTreeSet, ops::Range};

use bytes::Bytes;
use rtdb_history::frame_header::FrameCoordinates;
use crate::keyrings::{PublicationKeys, UnitKeyrings};
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag};
use rtdb_store::ObjectRead;
use {
    rtdb_value::{coord::Version, error::Result},
    rtdb_log::{seal_pack, sealed_frame::{FrameProof, Lsn, SealedFrame, SealedFrames, find_home_frame}, writer_seal::WriterSeal},
    rtdb_keys::names::UnitSeal,
    rtdb_blob::key::ObjectKey,
};
use uuid::Uuid;

use super::receipt_seals;

pub struct Archive<'a> {
    store: &'a UnitStore,
    domain: &'a str,
    database: Uuid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentRange {
    pub first: Lsn,
    pub last: Lsn,
    pub segment: u128,
}

impl SegmentRange {
    fn name(self) -> String {
        format!("{:016x}-{:016x}-{:032x}", self.last.0, self.first.0, self.segment)
    }

    fn parse(name: &str) -> Option<Self> {
        let (last, rest) = name.split_once('-')?;
        let (first, segment) = rest.split_once('-')?;
        let range = Self {
            last: Lsn(u64::from_str_radix(last, 16).ok()?),
            first: Lsn(u64::from_str_radix(first, 16).ok()?),
            segment: u128::from_str_radix(segment, 16).ok()?,
        };
        (range.name() == name && range.first > Lsn(0) && range.first <= range.last).then_some(range)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    range: SegmentRange,
    birth: bool,
}

pub struct Pack {
    entry: Entry,
    seal: Option<UnitSeal>,
}

const MANIFEST_MAGIC: &[u8] = b"RTDB-SEAL-INDEX\x01";
const ENTRY_BYTES: usize = 33;

struct Manifest {
    retired_through: Lsn,
    packs: Vec<Entry>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self { retired_through: Lsn(0), packs: Vec::new() }
    }
}

impl Manifest {
    fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes.strip_prefix(MANIFEST_MAGIC).ok_or_else(seal_pack::malformed)?;
        let (retired_through, bytes) = bytes.split_first_chunk::<8>().ok_or_else(seal_pack::malformed)?;
        let retired_through = Lsn(u64::from_be_bytes(*retired_through));
        let (entries, rest) = bytes.as_chunks::<ENTRY_BYTES>();
        if !rest.is_empty() { return Err(seal_pack::malformed()); }

        let mut packs = Vec::with_capacity(entries.len());
        let mut previous = retired_through;
        for entry in entries {
            let (first, rest) = entry.split_first_chunk::<8>().ok_or_else(seal_pack::malformed)?;
            let (last, rest) = rest.split_first_chunk::<8>().ok_or_else(seal_pack::malformed)?;
            let (segment, flag) = rest.split_first_chunk::<16>().ok_or_else(seal_pack::malformed)?;
            let range = SegmentRange {
                first: Lsn(u64::from_be_bytes(*first)),
                last: Lsn(u64::from_be_bytes(*last)),
                segment: u128::from_be_bytes(*segment),
            };
            let birth = match flag { [0] => false, [1] if packs.is_empty() && retired_through == Lsn(0) => true, _ => return Err(seal_pack::malformed()) };
            if range.first <= previous || range.last < range.first { return Err(seal_pack::malformed()); }
            previous = range.last;
            packs.push(Entry { range, birth });
        }
        Ok(Self { retired_through, packs })
    }

    fn encode(&self) -> Bytes {
        let mut bytes = Vec::with_capacity(MANIFEST_MAGIC.len() + 8 + self.packs.len() * ENTRY_BYTES);
        bytes.extend_from_slice(MANIFEST_MAGIC);
        bytes.extend_from_slice(&self.retired_through.0.to_be_bytes());
        for pack in &self.packs {
            bytes.extend_from_slice(&pack.range.first.0.to_be_bytes());
            bytes.extend_from_slice(&pack.range.last.0.to_be_bytes());
            bytes.extend_from_slice(&pack.range.segment.to_be_bytes());
            bytes.push(u8::from(pack.birth));
        }
        bytes.into()
    }

    fn seek(&self, position: Lsn) -> usize {
        self.packs.partition_point(|pack| pack.range.last < position)
    }
}

impl<'a> Archive<'a> {
    pub fn new(store: &'a UnitStore, domain: &'a str, database: Uuid) -> Self {
        Self { store, domain, database }
    }

    fn prefix(&self) -> String {
        format!("{}/packs/", receipt_seals::prefix(self.domain, self.database))
    }

    fn key(&self, range: SegmentRange) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("{}{}", self.prefix(), range.name()))?)
    }

    fn manifest_key(&self) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("{}/manifest", receipt_seals::prefix(self.domain, self.database)))?)
    }

    /// The manifest's retired physical prefix and each published pack's inclusive LSN range above it.
    /// An absent manifest records none.
    pub async fn certified_ranges(&self) -> Result<(Lsn, Vec<(Lsn, Lsn)>)> {
        let (manifest, _) = self.manifest().await?;
        Ok((manifest.retired_through, manifest.packs.iter().map(|pack| (pack.range.first, pack.range.last)).collect()))
    }

    async fn manifest(&self) -> Result<(Manifest, Option<Tag>)> {
        match self.store.get_tagged(&self.manifest_key()?).await? {
            Some((bytes, tag)) => Ok((Manifest::decode(&bytes)?, Some(tag))),
            None => Ok((Manifest::default(), None)),
        }
    }

    async fn replace_manifest(&self, manifest: &Manifest, tag: Option<Tag>) -> Result<bool> {
        let key = self.manifest_key()?;
        Ok(match tag {
            None => matches!(self.store.create(&key, manifest.encode()).await?, CreateOutcome::Created(_)),
            Some(tag) => matches!(self.store.replace(&key, &tag, manifest.encode()).await?, ReplaceOutcome::Replaced(_)),
        })
    }

    pub async fn contains(&self, range: SegmentRange) -> Result<bool> {
        let (manifest, _) = self.manifest().await?;
        Ok(manifest.packs.get(manifest.seek(range.first)).is_some_and(|pack| pack.range == range))
    }

    pub async fn first_unarchived(&self, range: SegmentRange) -> Result<Option<Lsn>> {
        let (manifest, _) = self.manifest().await?;
        let at = manifest.seek(range.last);
        let covered = manifest.packs.get(at).is_some_and(|pack| {
            pack.range.segment == range.segment && pack.range.first <= range.last
        });
        if covered || range.last <= manifest.retired_through { return Ok(None); }
        let previous = manifest.packs[..at].last().filter(|pack| pack.range.segment == range.segment)
            .map_or(manifest.retired_through, |pack| pack.range.last);
        Ok(Some(range.first.max(Lsn(previous.0 + 1))))
    }

    pub async fn keep(&self, sealing: &UnitStore, range: SegmentRange, bytes: Bytes) -> Result<Pack> {
        let header = seal_pack::Header::decode(bytes.get(..seal_pack::HEADER_BYTES as usize).ok_or_else(seal_pack::malformed)?)?;
        if (header.first, header.last) != (range.first, range.last) { return Err(seal_pack::malformed()); }
        let name = crate::unit_name::UnitName::new(self.key(range)?)?;
        let stored = sealing.put_unit(&name, &rtdb_seal::layout::FIXED, bytes).await?;
        Ok(Pack { entry: Entry { range, birth: header.birth }, seal: stored.sealed.map(|stored| stored.seal) })
    }

    pub async fn repair_pack_name(&self, pack: &Pack, keys: &UnitKeyrings, publication: &PublicationKeys) -> Result<()> {
        if let Some(seal) = pack.seal.filter(|seal| seal.ring() != publication.ring()) {
            let names = [(seal.object, self.key(pack.entry.range)?.to_string())].into();
            keys.publish_names(seal.ring(), &names).await?;
        }
        Ok(())
    }

    pub async fn publish(&self, pack: Pack) -> Result<()> {
        self.index(pack.entry).await
    }

    async fn index(&self, pack: Entry) -> Result<()> {
        loop {
            let (mut manifest, tag) = self.manifest().await?;
            let range = pack.range;
            if range.last <= manifest.retired_through { return Ok(()); }
            let at = manifest.seek(range.first);
            if manifest.packs.get(at) == Some(&pack) { return Ok(()); }
            if range.first <= manifest.retired_through
                || manifest.packs.get(at).is_some_and(|next| next.range.first <= range.last || next.birth)
                || (pack.birth && (at != 0 || manifest.retired_through != Lsn(0)))
            {
                return Err(seal_pack::malformed());
            }
            manifest.packs.insert(at, pack);
            if self.replace_manifest(&manifest, tag).await? { return Ok(()); }
        }
    }

    pub async fn retired(&self, floor: Lsn) -> Result<Vec<ObjectKey>> {
        if floor == Lsn(0) { return Ok(Vec::new()); }
        let (manifest, _) = self.manifest().await?;
        manifest.packs[..manifest.seek(floor)].iter().map(|pack| self.key(pack.range)).collect()
    }

    pub fn expired_upload(&self, key: &ObjectKey, floor: Lsn) -> bool {
        floor > Lsn(0) && key.as_str().strip_prefix(&self.prefix()).and_then(SegmentRange::parse)
            .is_some_and(|range| range.last < floor)
    }

    pub async fn forget_deleted(&self, deleted: &BTreeSet<&ObjectKey>) -> Result<()> {
        if deleted.is_empty() { return Ok(()); }
        loop {
            let (mut manifest, tag) = self.manifest().await?;
            let mut count = 0;
            for pack in &manifest.packs {
                if !deleted.contains(&self.key(pack.range)?) { break; }
                count += 1;
            }
            if count == 0 { return Ok(()); }
            manifest.retired_through = manifest.packs[count - 1].range.last;
            manifest.packs.drain(..count);
            if self.replace_manifest(&manifest, tag).await? { return Ok(()); }
        }
    }

    /// The first child frame's keyless opening and original singleton batch seal.
    pub async fn birth(&self) -> Result<Option<(FrameProof, WriterSeal)>> {
        let (manifest, _) = self.manifest().await?;
        let Some(pack) = manifest.packs.first().filter(|pack| pack.birth) else { return Ok(None); };
        let range = pack.range;
        let Some(mut page) = self.page(range, &self.key(range)?, range.first, 1).await? else { return Ok(None); };
        let SealedFrames { witness, mut frames } = page.pop().ok_or_else(seal_pack::malformed)?;
        let frame = frames.pop().filter(|frame| frames.is_empty() && frame.opening.header.birth().is_some())
            .ok_or_else(seal_pack::malformed)?;
        Ok(Some((frame, witness)))
    }

    /// The archived frame at log position `position` under its batch's original seal.
    pub async fn cut(&self, at: Lsn) -> Result<Option<SealedFrame>> {
        let (manifest, _) = self.manifest().await?;
        let Some(pack) = manifest.packs.get(manifest.seek(at)).filter(|pack| pack.range.first <= at) else {
            return Ok(None);
        };
        self.cut_in(pack.range, &self.key(pack.range)?, at).await
    }

    /// Archive packs starting at or below `through`, in ascending log order.
    pub async fn packs_through(&self, through: Lsn) -> Result<Vec<SegmentRange>> {
        let (manifest, _) = self.manifest().await?;
        Ok(manifest.packs.into_iter().map(|pack| pack.range).take_while(|range| range.first <= through).collect())
    }

    /// Opens an aligned version by physical position, given the authenticated stream alignment.
    pub async fn version_frame(
        &self, stream: FrameCoordinates, version: Version, through: Lsn,
    ) -> Result<Option<SealedFrame>> {
        let stream = stream.require_aligned()?;
        let Some(at) = stream.lsn(version).filter(|at| *at > Lsn(0) && *at <= through) else {
            return Ok(None);
        };
        let Some(frame) = self.cut(at).await? else { return Ok(None); };
        if frame.version()? != version || frame.frame.opening.header.coordinates().require_aligned()? != stream {
            return Err(seal_pack::malformed());
        }
        Ok(Some(frame))
    }

    /// Looks up a logical home version within the physical bound of the observed head.
    pub async fn home_frame(&self, version: Version, through: Lsn) -> Result<Option<SealedFrame>> {
        for range in self.packs_through(through).await?.into_iter().rev() {
            let key = self.key(range)?;
            if let Some(frame) = find_home_frame(self.database.into(), version, range.first, range.last.min(through), |at| {
                self.cut_in(range, &key, at)
            }).await? {
                return Ok(Some(frame));
            }
        }
        Ok(None)
    }

    async fn cut_in(&self, range: SegmentRange, key: &ObjectKey, at: Lsn) -> Result<Option<SealedFrame>> {
        let Some(mut page) = self.page(range, key, at, 1).await? else { return Ok(None); };
        page.pop().ok_or_else(seal_pack::malformed)?.take(at).map(Some)
    }

    /// The contiguous archive prefix above `after`. A missing pack leaves the caller at the last signed batch.
    pub async fn seals_after(&self, mut after: Lsn, through: Lsn, max: usize) -> Result<Vec<SealedFrames>> {
        if after >= through || max == 0 { return Ok(Vec::new()); }
        let (manifest, _) = self.manifest().await?;
        let mut result = Vec::new();
        for pack in &manifest.packs[manifest.seek(Lsn(after.0 + 1))..] {
            let range = pack.range;
            let next = Lsn(after.0 + 1);
            if range.first > next || result.len() >= max { break; }
            let Some(seals) = self.page(range, &self.key(range)?, next, max - result.len()).await? else { break; };
            for seal in seals {
                let batch = seal.witness.seal.as_ref().ok_or_else(seal_pack::malformed)?;
                after = batch.last;
                result.push(seal);
                if after >= through { return Ok(result); }
            }
        }
        Ok(result)
    }

    async fn page(&self, range: SegmentRange, key: &ObjectKey, at: Lsn, max: usize) -> Result<Option<Vec<SealedFrames>>> {
        match self.read_page(range, key, at, max).await {
            Err(error) if error.is(&rtdb_blob::error::MISSING_OBJECT.kind) => Ok(None),
            result => result.map(Some),
        }
    }

    async fn read_page(&self, range: SegmentRange, key: &ObjectKey, at: Lsn, max: usize) -> Result<Vec<SealedFrames>> {
        let header = seal_pack::Header::decode(&self.read(key, 0..seal_pack::HEADER_BYTES).await?)?;
        if (header.first, header.last) != (range.first, range.last) { return Err(seal_pack::malformed()); }
        let base = self.read(key, header.genesis().start..header.index().end).await?;
        let genesis_len = (header.genesis().end - header.genesis().start) as usize;
        let (genesis, index) = base.split_at_checked(genesis_len).ok_or_else(seal_pack::malformed)?;
        let bytes = self.read(key, header.seals_at(index, at, max)?).await?;
        let seals = seal_pack::evidence(&header, genesis, &bytes, self.database, range.segment, at, max)?;
        let bounds = |seal: &WriterSeal| seal.seal.as_ref().map(|batch| (Lsn(batch.previous_last.0 + 1), batch.last))
            .ok_or_else(seal_pack::malformed);
        let Some(first) = seals.first().map(bounds).transpose()?.map(|(first, _)| first) else { return Ok(Vec::new()); };
        let (_, last) = bounds(seals.last().ok_or_else(seal_pack::malformed)?)?;
        let offsets = self.read(key, header.opening_offsets(first, last)?).await?;
        let ranges = header.opening_ranges(first, last, &offsets)?;
        let start = ranges.first().ok_or_else(seal_pack::malformed)?.range().start;
        let end = ranges.last().ok_or_else(seal_pack::malformed)?.range().end;
        let openings = self.read(key, start..end).await?;
        let mut ranges = ranges.into_iter();
        seals.into_iter().map(|seal| {
            let (first, last) = bounds(&seal)?;
            let frames = ranges.by_ref().take((last.0 - first.0 + 1) as usize).map(|slot| {
                let range = slot.range();
                let bytes = openings.get((range.start - start) as usize..(range.end - start) as usize)
                    .ok_or_else(seal_pack::malformed)?;
                slot.decode(bytes)
            }).collect::<Result<_>>()?;
            SealedFrames::open(seal, frames)
        }).collect()
    }

    async fn read(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        Ok(self.store.read_object(key, ObjectRead::Range(range)).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_manifest_refuses_pack_bytes_and_unknown_versions() {
        let manifest = Manifest::default().encode();
        let mut future = manifest.to_vec();
        future[MANIFEST_MAGIC.len() - 1] = 2;
        for refused in [b"RTDB-SEALS\x03".as_slice(), &future] {
            assert_eq!(Manifest::decode(refused).err().unwrap().code.name, "rtdb.adapter/cut-evidence");
        }
    }

    #[test]
    fn retiring_an_unindexed_pack_upload_uses_the_canonical_name_and_inclusive_floor() {
        let store = crate::memory::units();
        let archive = Archive::new(&store, "domain", Uuid::nil());
        let pack = archive.key(SegmentRange { first: Lsn(3), last: Lsn(5), segment: 1 }).unwrap();
        assert!(!archive.expired_upload(&pack, Lsn(5)));
        assert!(archive.expired_upload(&pack, Lsn(6)));
        assert!(!archive.expired_upload(&archive.manifest_key().unwrap(), Lsn(6)));
        assert!(!Archive::new(&store, "domain", Uuid::from_u128(1)).expired_upload(&pack, Lsn(6)));
    }

    #[tokio::test]
    async fn concurrent_pack_publications_survive_retirement_and_retry() {
        let store = crate::memory::units();
        let archive = Archive::new(&store, "domain", Uuid::nil());
        let first = Entry { range: SegmentRange { first: Lsn(4), last: Lsn(7), segment: 1 }, birth: true };
        let second = Entry { range: SegmentRange { first: Lsn(8), last: Lsn(9), segment: 2 }, birth: false };
        let third = Entry { range: SegmentRange { first: Lsn(12), last: Lsn(13), segment: 3 }, birth: false };
        archive.index(first).await.unwrap();
        let (second_write, third_write) = tokio::join!(archive.index(second), archive.index(third));
        second_write.unwrap();
        third_write.unwrap();

        assert!(archive.retired(Lsn(7)).await.unwrap().is_empty());
        let retired = archive.retired(Lsn(8)).await.unwrap();
        assert_eq!(retired, vec![archive.key(first.range).unwrap()]);
        archive.forget_deleted(&retired.iter().collect()).await.unwrap();
        archive.index(first).await.unwrap();
        assert!(!archive.contains(first.range).await.unwrap());
        assert!(archive.contains(second.range).await.unwrap());
        assert!(archive.contains(third.range).await.unwrap());
        assert_eq!(archive.packs_through(Lsn(8)).await.unwrap(), vec![second.range]);
        assert_eq!(archive.packs_through(Lsn(13)).await.unwrap(), vec![second.range, third.range]);
    }

    #[tokio::test]
    async fn an_aligned_archive_cut_opens_the_signed_frame_at_its_physical_position() {
        use logkeeper_contract::{
            BatchSeal, CellId, DbId, DbRef, DomainId, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PoolId,
            Predecessor, SegmentGenesis, Signer, Zone, plain_root,
        };
        use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameHeader, FrameOpening};

        let store = crate::memory::units();
        let archive = Archive::new(&store, "domain", Uuid::from_u128(7));
        let signer = Signer::generate().unwrap();
        let genesis = SegmentGenesis {
            domain: DomainId::new("domain").unwrap(),
            format: LOG_FORMAT,
            feed_key: FeedKey::for_database(DbId(7)),
            db: DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap(), db: DbId(7) },
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3).map(|id| Member {
                keeper: KeeperId(id), zone: Zone::new(format!("zone-{id}")).unwrap(),
            }).collect(),
            masking_base: Lsn(0),
            nonce: 1,
        };
        let stream = FrameCoordinates::aligned(4);
        let opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader {
                coordinates: stream, time: ContinuingTime::Untimed, digest: [3; 32],
                placed: false, tenancy: None, commitment: None,
            }),
            record_leaf: [4; 32],
        };
        let at = Lsn(2);
        let root = plain_root(at, [opening.commitment().unwrap()].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), at, Lsn(1), [5; 32], [6; 32], root, at);
        let packed = seal_pack::encode(&genesis, &[seal], std::slice::from_ref(&opening)).unwrap();
        let range = SegmentRange { first: at, last: at, segment: genesis.id().0 };
        let pack = archive.keep(&store, range, packed).await.unwrap();
        archive.publish(pack).await.unwrap();

        let frame = archive.version_frame(stream, Version(6), at).await.unwrap().unwrap();
        assert_eq!(frame.position().unwrap(), at);
        assert_eq!(frame.witness.seal, Some(seal));
        assert_eq!(frame.frame.opening, opening);
        assert!(archive.version_frame(stream, Version(6), Lsn(1)).await.unwrap().is_none());
        assert!(archive.version_frame(stream, Version(4), at).await.unwrap().is_none());
        let error = archive.version_frame(FrameCoordinates::aligned(3), Version(5), at).await.unwrap_err();
        assert_eq!(error.code, rtdb_log::errors::CUT_EVIDENCE);
    }

    #[test]
    fn archived_lsn_ranges_keep_their_manifest_bytes_and_object_name() {
        let mut bytes = MANIFEST_MAGIC.to_vec();
        bytes.extend_from_slice(&6u64.to_be_bytes());
        bytes.extend_from_slice(&7u64.to_be_bytes());
        bytes.extend_from_slice(&9u64.to_be_bytes());
        bytes.extend_from_slice(&1u128.to_be_bytes());
        bytes.push(0);

        let manifest = Manifest::decode(&bytes).unwrap();
        assert_eq!(manifest.retired_through, Lsn(6));
        assert_eq!(manifest.packs[0].range, SegmentRange { first: Lsn(7), last: Lsn(9), segment: 1 });
        assert_eq!(manifest.seek(Lsn(9)), 0);
        assert_eq!(manifest.seek(Lsn(10)), 1);
        assert_eq!(manifest.encode().as_ref(), bytes.as_slice());
        let name = "0000000000000009-0000000000000007-00000000000000000000000000000001";
        assert_eq!(manifest.packs[0].range.name(), name);
        assert_eq!(SegmentRange::parse(name), Some(manifest.packs[0].range));
    }
}
