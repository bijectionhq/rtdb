//! Immutable evidence packs and their per-database manifest.

use rtdb_unit_store::{passthrough::unframed, scoped_path::ScopedObjectPath, unit_store::UnitStore};
use std::collections::BTreeSet;

use bytes::Bytes;
use logkeeper_contract::Replication;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag};
use rtdb_store::ObjectRead;
use {
    rtdb_value::{codec::{image, read_image}, coord::Version, error::Result, timestamp::Timestamp}, rtdb_domain::{lapse, retry_identity::RECEIPT_RETENTION},
    rtdb_log::{seal_pack, sealed_frame::{FrameProof, Lsn, SealedFrame, SealedFrames, find_home_frame}, writer_seal::WriterSeal},
    rtdb_keys::names::UnitSeal,
    rtdb_blob::key::ObjectKey,
};
use rtdb_frame_evidence::frame_header::FrameHeader;
use uuid::Uuid;

use super::receipt_seals;

#[path = "seal_archive_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seal_archive_step;
use seal_archive_step as step;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept;
pub use kept::{KeptRecords, SegmentRange};
use kept::{Entry, first_missing, whole_prefix, whole_through};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_step;
use index_step::Place;
mod stored;

pub struct Archive<'a> {
    store: &'a UnitStore,
    domain: &'a str,
    database: Uuid,
    replication: Replication,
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
        step::valid_pack_name(step::canonical_spelling(name.as_bytes(), range.name().as_bytes()), range.first.0, range.last.0).then_some(range)
    }
}

/// The packs a collection pass may retire, from [`Archive::evidence_bound`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvidenceBound {
    /// Every pack that ends below this position may go.
    pub before: Lsn,
    /// When the next pack below the floor may go, if one still answers retries and has such an instant.
    pub until: Option<Timestamp>,
    /// What keeps the next pack below the floor once no retry can need it.
    pub owed: Option<OwedPack>,
}

/// A pack whose segment still owes its drop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwedPack {
    pub segment: u128,
    /// The last commit time in the pack. `None` when it holds no timed frame.
    pub committed: Option<Timestamp>,
}

impl OwedPack {
    /// Whether the pack was already free of retries for `margin` at `lower`, a keeper-witnessed lower bound on now. A pack
    /// without a time counts as overdue, since nothing else would report it.
    pub fn overdue(&self, margin: std::time::Duration, lower: lapse::WitnessedLower) -> bool {
        step::debt_overdue(self.committed.map(|time| {
            matches!(lapse::answering(time, RECEIPT_RETENTION.saturating_add(margin), Some(lower)), lapse::Answering::Ended)
        }))
    }
}

pub struct Pack {
    entry: Entry,
    seal: Option<UnitSeal>,
}

const MANIFEST_NAME: &[u8] = b"RTDB-SEAL-INDEX";
const MANIFEST_FORMAT: u8 = 3;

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
        let offset = step::manifest_start(bytes.starts_with(MANIFEST_NAME), MANIFEST_NAME.len(), bytes.len())
            .ok_or_else(seal_pack::malformed)?;
        let framed = bytes.get(offset..).ok_or_else(seal_pack::malformed)?;
        let bytes = unframed(framed, MANIFEST_FORMAT, crate::errors::SEAL_INDEX_FORMAT, "An index of archived log")?;
        let index: stored::Index = read_image(bytes).map_err(|_| seal_pack::malformed())?;
        let retired_through = Lsn(index.retired_through);
        let packs: Vec<Entry> = index.packs.into_iter().map(|stored::Pack { first, last, segment, birth, bytes }| Entry {
            range: SegmentRange { first: Lsn(first), last: Lsn(last), segment }, birth, bytes,
        }).collect();
        if !index_step::sound(&packs, retired_through) { return Err(seal_pack::malformed()); }
        Ok(Self { retired_through, packs })
    }

    fn encode(&self) -> Bytes {
        let index = stored::Index {
            retired_through: self.retired_through.0,
            packs: self.packs.iter().map(|&Entry { range, birth, bytes }| stored::Pack {
                first: range.first.0, last: range.last.0, segment: range.segment, birth, bytes,
            }).collect(),
        };
        [MANIFEST_NAME, &[MANIFEST_FORMAT], &image(&index)].concat().into()
    }

    fn seek(&self, position: Lsn) -> usize {
        index_step::seek(&self.packs, self.retired_through, position)
    }
}

impl<'a> Archive<'a> {
    pub fn new(store: &'a UnitStore, domain: &'a str, database: Uuid, replication: Replication) -> Self {
        Self { store, domain, database, replication }
    }

    fn directory(&self) -> Result<ScopedObjectPath> { receipt_seals::prefix(self.domain, self.database) }

    fn key(&self, range: SegmentRange) -> Result<ObjectKey> {
        Ok(self.directory()?.object(format!("packs/{}", range.name()))?)
    }

    fn manifest_key(&self) -> Result<ObjectKey> {
        Ok(self.directory()?.object("manifest")?)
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

    /// The bytes of the packs wholly below `floor` that collection has not deleted. No read needs them: they are the evidence
    /// of retries whose horizon has not passed ([`Self::evidence_bound`]), and what collection is about to delete.
    #[allow(clippy::indexing_slicing, reason = "`seek` returns a cut of these packs.")]
    pub async fn bytes_below(&self, floor: Lsn) -> Result<u64> {
        let (manifest, _) = self.manifest().await?;
        Ok(manifest.packs[..manifest.seek(floor)].iter().fold(0, |sum, pack| step::accumulate_bytes(sum, pack.bytes)))
    }

    pub async fn contains(&self, range: SegmentRange) -> Result<bool> {
        let (manifest, _) = self.manifest().await?;
        Ok(manifest.packs.get(manifest.seek(range.first)).is_some_and(|pack| {
            let held = pack.range;
            step::same_pack(held.first.0, held.last.0, held.segment, range.first.0, range.last.0, range.segment)
        }))
    }

    pub async fn first_unarchived(&self, range: SegmentRange) -> Result<Option<Lsn>> {
        let (manifest, _) = self.manifest().await?;
        Ok(first_missing(&manifest.packs, manifest.retired_through, range))
    }

    /// The account that lets the log records of `range` go, or `None` while the index misses one of them. It reads the
    /// index and opens no pack: a pack is indexed only after its object is stored.
    pub async fn kept(&self, range: SegmentRange) -> Result<Option<KeptRecords>> {
        let (manifest, _) = self.manifest().await?;
        Ok(KeptRecords::of(&manifest.packs, manifest.retired_through, range))
    }

    /// The account that lets a key sweep below a barrier delete keys whose segments it cannot place, or `None` while the
    /// index misses a record at or below `through`.
    pub async fn accounted_below(&self, through: Lsn) -> Result<Option<rtdb_log::AccountedHistory>> {
        let (manifest, _) = self.manifest().await?;
        Ok(whole_through(&manifest.packs, manifest.retired_through, through)
            .then(|| rtdb_log::release_evidence::account::by_archive(self.database, through)))
    }

    /// Keeps `bytes` as the pack of `range`, or answers the pack an interrupted attempt already kept for it. A batch signed
    /// again at a later commit gives other valid bytes for the same frames.
    pub async fn keep(&self, sealing: &UnitStore, range: SegmentRange, bytes: Bytes) -> Result<Pack> {
        let prefix = bytes.get(..seal_pack::HEADER_BYTES as usize).ok_or_else(seal_pack::malformed)?;
        let header = seal_pack::Header::decode(prefix, bytes.len() as u64, range.first, range.last)?;
        let name = rtdb_unit_store::unit_name::UnitName::new(self.key(range)?)?;
        let mut length = bytes.len() as u64;
        let stored = match sealing.put_unit(&name, &rtdb_value::page_layout::FIXED, bytes.clone()).await {
            Err(rtdb_blob::error::Error::ConflictingObject(_)) => {
                let kept = self.kept_pack(sealing, range, &bytes).await?;
                length = kept.len() as u64;
                sealing.put_unit(&name, &rtdb_value::page_layout::FIXED, kept).await?
            }
            stored => stored?,
        };
        Ok(Pack { entry: Entry { range, birth: header.birth(), bytes: length }, seal: stored.sealed.map(|stored| stored.seal) })
    }

    /// The pack already stored for `range`, once every seal in it verifies over the frames `offered` holds.
    async fn kept_pack(&self, sealing: &UnitStore, range: SegmentRange, offered: &Bytes) -> Result<Bytes> {
        let key = self.key(range)?;
        let reader = sealing.unit_reader(&key).await?;
        let kept = reader.read(0..reader.plaintext_length()).await?;
        if !seal_pack::same_batches(&kept, offered, range.first, range.last)? { return Err(seal_pack::malformed()); }
        let archive = Archive::new(sealing, self.domain, self.database, self.replication);
        let batches = (range.last.0 - range.first.0).saturating_add(1) as usize;
        let verified = archive.read_page(range, &key, range.first, range.last, batches, SealedFrames::open).await?;
        if verified.last().and_then(|page| page.witness().seal.as_ref()).is_none_or(|seal| seal.last != range.last) {
            return Err(seal_pack::malformed());
        }
        Ok(kept)
    }

    pub async fn publish(&self, pack: Pack) -> Result<()> {
        self.index(pack.entry).await
    }

    async fn index(&self, pack: Entry) -> Result<()> {
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            let (mut manifest, tag) = self.manifest().await?;
            match index_step::place(&manifest.packs, manifest.retired_through, pack) {
                Place::Stands => return Ok(()),
                Place::At(at) => manifest.packs.insert(at, pack),
                Place::Refused => return Err(seal_pack::malformed()),
            }
            if self.replace_manifest(&manifest, tag).await? { return Ok(()); }
        }
    }

    /// How far below a raised `floor` the archive may let packs go at `lower`, a keeper-witnessed lower bound on now.
    ///
    /// A floor raise ends the reads of the cuts it passes. It does not end the retries of the submits decided there: each
    /// answers from its receipt until its horizon, and its evidence is a frame of a pack. A pack therefore stays until
    /// [`RECEIPT_RETENTION`] after its last frame, past every horizon in it. Without a witness it stays.
    /// A pack holds salted commitments and no plaintext, so what a purge erases is not in it.
    ///
    /// A pack also stays while its segment is in `owed`, the segments whose drop is not settled
    /// ([`super::collection::CollectionRecords::segments_owed_a_drop`]). When every keeper of such a segment is lost, only a
    /// pack still describes it, and without a description its key can never be destroyed.
    #[allow(clippy::indexing_slicing, reason = "`whole_prefix` returns at most the cut that `seek` made.")]
    pub async fn evidence_bound(&self, floor: Lsn, lower: Option<lapse::WitnessedLower>, owed: &BTreeSet<u128>) -> Result<EvidenceBound> {
        let (manifest, _) = self.manifest().await?;
        let mut passed = manifest.retired_through;
        // The mark that collection leaves speaks for every record below it, so no pack goes past a missing one.
        for pack in &manifest.packs[..whole_prefix(&manifest.packs, passed, manifest.seek(floor))] {
            let committed = self.last_time(pack.range).await?;
            if let Some(time) = committed {
                if let lapse::Answering::Until(until) = lapse::answering(time, RECEIPT_RETENTION, lower) {
                    return Ok(EvidenceBound { before: pack.range.first, until, owed: None });
                }
            }
            let segment = pack.range.segment;
            if owed.contains(&segment) {
                return Ok(EvidenceBound { before: pack.range.first, until: None, owed: Some(OwedPack { segment, committed }) });
            }
            passed = pack.range.last;
        }
        // An upload that no manifest entry names yet lies past the last pack before a gap. It may hold a live retry's evidence.
        Ok(EvidenceBound { before: floor.min(Lsn(rtdb_value::counter::next_or_last(passed.0))), until: None, owed: None })
    }

    /// The commit time of the last timed frame in the pack of `range`. A decision is always timed, and times never fall
    /// along the log, so none in the pack is later. `None` when it holds no timed frame or is already deleted. A frame of a
    /// kind this version does not know refuses: it can hold a later time than the frames below it.
    async fn last_time(&self, range: SegmentRange) -> Result<Option<Timestamp>> {
        let key = self.key(range)?;
        let mut at = range.last;
        while step::search_in_pack(at.0, range.first.0) {
            let Some(mut page) = self.page(range, &key, at, at, 1, SealedFrames::open).await? else { return Ok(None); };
            let batch = page.pop().ok_or_else(seal_pack::malformed)?;
            if let Some(time) = last_committed(batch.frames().iter().map(|frame| &frame.opening.header))? { return Ok(Some(time)); }
            let before = batch.witness().seal.as_ref().ok_or_else(seal_pack::malformed)?.previous_last;
            at = Lsn(step::previous_position(at.0, before.0).ok_or_else(seal_pack::malformed)?);
        }
        Ok(None)
    }

    #[allow(clippy::indexing_slicing, reason = "`seek` returns a cut of these packs.")]
    pub async fn retired(&self, floor: Lsn) -> Result<Vec<ObjectKey>> {
        if floor == Lsn(0) { return Ok(Vec::new()); }
        let (manifest, _) = self.manifest().await?;
        manifest.packs[..manifest.seek(floor)].iter().map(|pack| self.key(pack.range)).collect()
    }

    pub fn expired_upload(&self, key: &ObjectKey, floor: Lsn) -> bool {
        floor > Lsn(0) && self.directory().is_ok_and(|owned| {
            owned.name(key.as_str()).and_then(|name| name.strip_prefix("packs/")).and_then(SegmentRange::parse)
                .is_some_and(|range| range.last < floor)
        })
    }

    pub async fn forget_deleted(&self, deleted: &BTreeSet<&ObjectKey>) -> Result<()> {
        if deleted.is_empty() { return Ok(()); }
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            let (mut manifest, tag) = self.manifest().await?;
            let count = self.deleted_prefix(&manifest.packs, deleted)?;
            let count = whole_prefix(&manifest.packs, manifest.retired_through, count);
            let Some(mark) = index_step::let_go(&manifest.packs, manifest.retired_through, count) else { return Ok(()); };
            manifest.retired_through = mark;
            manifest.packs.drain(..count);
            if self.replace_manifest(&manifest, tag).await? { return Ok(()); }
        }
    }

    fn deleted_prefix(&self, packs: &[Entry], deleted: &BTreeSet<&ObjectKey>) -> Result<usize> {
        for (index, pack) in packs.iter().enumerate() {
            if !deleted.contains(&self.key(pack.range)?) { return Ok(index); }
        }
        Ok(packs.len())
    }

    /// The first child frame's keyless opening and original singleton batch seal.
    pub async fn birth(&self) -> Result<Option<(FrameProof, WriterSeal)>> {
        let (manifest, _) = self.manifest().await?;
        let Some(pack) = manifest.packs.first().filter(|pack| pack.birth) else { return Ok(None); };
        let range = pack.range;
        let Some(mut page) = self.page(range, &self.key(range)?, range.first, range.first, 1, SealedFrames::open).await? else { return Ok(None); };
        let (witness, mut frames) = page.pop().ok_or_else(seal_pack::malformed)?.into_parts();
        let frame = frames.pop().filter(|frame| frames.is_empty() && frame.opening.header.is_genesis())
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
        Ok(manifest.packs.into_iter().map(|pack| pack.range).take_while(|range| step::include_pack(range.first.0, through.0)).collect())
    }

    /// Looks up a logical home version within the physical bound of the observed head.
    pub async fn signed_floor(
        &self, version: Version, through: Lsn, facts: &dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    ) -> Result<Option<rtdb_log::sealed_frame::SignedHomeBoundary>> {
        for range in self.packs_through(through).await?.into_iter().rev() {
            let key = self.key(range)?;
            if let Some(frame) = find_home_frame(self.database.into(), version, range.first, Lsn(step::search_end(range.last.0, through.0)), facts, |at| {
                self.cut_in(range, &key, at)
            }).await? {
                return Ok(Some(frame));
            }
        }
        Ok(None)
    }

    async fn cut_in(&self, range: SegmentRange, key: &ObjectKey, at: Lsn) -> Result<Option<SealedFrame>> {
        let Some(mut page) = self.page(range, key, at, at, 1, |seal, frames, replication| {
            SealedFrame::from_pack(seal, frames, at, replication)
        }).await? else { return Ok(None); };
        page.pop().ok_or_else(seal_pack::malformed).map(Some)
    }

    /// The contiguous archive prefix above `after`. A missing pack leaves the caller at the last signed batch.
    pub async fn seals_after(&self, mut after: Lsn, through: Lsn, max: usize) -> Result<Vec<SealedFrames>> {
        if !step::needs_page(after.0, through.0, max) { return Ok(Vec::new()); }
        let (manifest, _) = self.manifest().await?;
        let mut result = Vec::new();
        for pack in manifest.packs.iter().skip(manifest.seek(after.next().ok_or_else(seal_pack::malformed)?)) {
            let range = pack.range;
            let next = after.next().ok_or_else(seal_pack::malformed)?;
            let Some(left) = step::pack_budget(range.first.0, next.0, result.len(), max) else { break; };
            let Some(seals) = self.page(range, &self.key(range)?, next, through, left, SealedFrames::open).await? else { break; };
            for seal in seals {
                let batch = seal.witness().seal.as_ref().ok_or_else(seal_pack::malformed)?;
                after = batch.last;
                result.push(seal);
                if after >= through { return Ok(result); }
            }
        }
        Ok(result)
    }

    async fn page<T>(
        &self, range: SegmentRange, key: &ObjectKey, at: Lsn, through: Lsn, max: usize,
        open: impl Fn(WriterSeal, Vec<rtdb_frame_evidence::frame_header::FrameOpening>, Replication) -> Result<T>,
    ) -> Result<Option<Vec<T>>> {
        match self.read_page(range, key, at, through, max, open).await {
            Err(error) if error.is(&rtdb_blob::error::MISSING_OBJECT.kind) => Ok(None),
            result => result.map(Some),
        }
    }

    async fn read_page<T>(
        &self, range: SegmentRange, key: &ObjectKey, at: Lsn, through: Lsn, max: usize,
        open: impl Fn(WriterSeal, Vec<rtdb_frame_evidence::frame_header::FrameOpening>, Replication) -> Result<T>,
    ) -> Result<Vec<T>> {
        let reader = self.store.unit_reader(key).await?;
        let prefix = reader.read(0..seal_pack::HEADER_BYTES).await?;
        let header = seal_pack::Header::decode(&prefix, reader.plaintext_length(), range.first, range.last)?;
        let (table, genesis_len) = header.prefix();
        let base = reader.read(table).await?;
        let (genesis, index) = base.split_at_checked(genesis_len).ok_or_else(seal_pack::malformed)?;
        let mut extent = header.seals_at(index, at, max)?;
        if through < range.last && max > 1 {
            // The sparse index bounds the last possible packet. Its signed end selects the exact one below.
            extent.end = extent.end.min(header.seals_at(index, through, 1)?.end);
        }
        let bytes = reader.read(extent).await?;
        let seals = seal_pack::evidence(&header, genesis, &bytes, self.database, range.segment, at, through, max, self.replication)?;
        let bounds = |seal: &WriterSeal| seal.seal.as_ref()
            .and_then(|batch| Some((batch.previous_last.next()?, batch.last))).ok_or_else(seal_pack::malformed);
        let Some(first) = seals.first().map(bounds).transpose()?.map(|(first, _)| first) else { return Ok(Vec::new()); };
        let (_, last) = bounds(seals.last().ok_or_else(seal_pack::malformed)?)?;
        let offsets = reader.read(header.opening_offsets(first, last)?).await?;
        let ranges = header.opening_ranges(first, last, &offsets)?;
        let start = ranges.first().ok_or_else(seal_pack::malformed)?.range().start;
        let end = ranges.last().ok_or_else(seal_pack::malformed)?.range().end;
        let openings = reader.read(start..end).await?;
        let mut ranges = ranges.into_iter();
        seals.into_iter().map(|seal| {
            let (first, last) = bounds(&seal)?;
            let frames = ranges.by_ref().take(rtdb_value::stretch::Stretch::new(first.0, last.0).ok_or_else(seal_pack::malformed)?.len() as usize).map(|slot| {
                let range = slot.range();
                let bytes = openings.get((range.start - start) as usize..(range.end - start) as usize)
                    .ok_or_else(seal_pack::malformed)?;
                slot.decode(bytes)
            }).collect::<Result<_>>()?;
            open(seal, frames, self.replication)
        }).collect()
    }

}

/// The time of the last timed frame of `headers`, which stand in log order.
fn last_committed<'h>(headers: impl DoubleEndedIterator<Item = &'h FrameHeader>) -> Result<Option<Timestamp>> {
    for header in headers.rev() {
        if let Some(time) = header.system_time()? { return Ok(Some(time)); }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_pages_share_one_limit_and_stop_at_the_first_gap() {
        assert!(!step::needs_page(u64::MAX, u64::MAX, 1));
        assert!(!step::needs_page(8, 7, 1));
        assert!(!step::needs_page(5, 6, 0));
        assert!(step::needs_page(u64::MAX - 1, u64::MAX, 1));
        assert_eq!(step::pack_budget(4, 5, 0, 3), Some(3));
        assert_eq!(step::pack_budget(6, 6, 2, 3), Some(1));
        assert_eq!(step::pack_budget(7, 6, 2, 3), None);
        assert_eq!(step::pack_budget(8, 8, 3, 3), None);
        assert_eq!(step::pack_budget(8, 8, usize::MAX, 3), None);
    }

    #[test]
    fn a_frame_of_an_unknown_kind_hides_the_last_time_of_its_pack() {
        let header = |variant: u8, flags: u8, time: i64, rest: &[u8]| {
            let mut bytes = vec![10, variant];
            bytes.extend([1; 16]);
            bytes.extend([4; 32]);
            bytes.push(flags);
            bytes.extend(time.to_be_bytes());
            bytes.extend(1_u64.to_be_bytes());
            bytes.extend(rest);
            FrameHeader::decode(&bytes).unwrap()
        };
        let known = |time| header(1, 0x11, time, &[]);
        let mut control = vec![0x13];
        control.extend([2; 32]);
        let (first, second, unknown) = (known(10), known(20), header(0x81, 0x19, 30, &control));
        assert_eq!(last_committed([&first, &second].into_iter()).unwrap(), Some(Timestamp(20)));
        assert_eq!(last_committed([&unknown, &second].into_iter()).unwrap(), Some(Timestamp(20)));
        assert_eq!(last_committed([&first, &unknown].into_iter()).unwrap_err().code,
            rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);
    }

    #[test]
    fn an_index_of_another_format_is_not_reported_as_damaged() {
        // The earlier form: the retired prefix, then the packs up to the end of the object.
        let mut earlier = b"RTDB-SEAL-INDEX\x02".to_vec();
        earlier.extend_from_slice(&0_u64.to_be_bytes());
        let mut later = Manifest::default().encode().to_vec();
        later[MANIFEST_NAME.len()] = 4;
        for other in [earlier, later] {
            assert_eq!(Manifest::decode(&other).err().unwrap().code, crate::errors::SEAL_INDEX_FORMAT);
        }
        for damaged in [b"".as_slice(), MANIFEST_NAME, b"RTDB-SEALS\x05", b"RTDB-SEAL-INDEX\x03"] {
            assert_eq!(Manifest::decode(damaged).err().unwrap().code, rtdb_log::errors::CUT_EVIDENCE);
        }
    }

    #[test]
    fn retiring_an_unindexed_pack_upload_uses_the_canonical_name_and_inclusive_floor() {
        let store = rtdb_unit_store::memory::units();
        let archive = Archive::new(&store, "domain", Uuid::nil(), Replication::Standard);
        let pack = archive.key(SegmentRange { first: Lsn(3), last: Lsn(5), segment: 1 }).unwrap();
        assert!(!archive.expired_upload(&pack, Lsn(5)));
        assert!(archive.expired_upload(&pack, Lsn(6)));
        assert!(!archive.expired_upload(&archive.manifest_key().unwrap(), Lsn(6)));
        assert!(!Archive::new(&store, "domain", Uuid::from_u128(1), Replication::Standard).expired_upload(&pack, Lsn(6)));
    }

    #[tokio::test]
    async fn concurrent_pack_publications_survive_retirement_and_retry() {
        let store = rtdb_unit_store::memory::units();
        let archive = Archive::new(&store, "domain", Uuid::nil(), Replication::Standard);
        let first = Entry { range: SegmentRange { first: Lsn(4), last: Lsn(7), segment: 1 }, birth: true, bytes: 1 };
        let second = Entry { range: SegmentRange { first: Lsn(8), last: Lsn(9), segment: 2 }, birth: false, bytes: 1 };
        let third = Entry { range: SegmentRange { first: Lsn(12), last: Lsn(13), segment: 3 }, birth: false, bytes: 1 };
        archive.index(first).await.unwrap();
        let (second_write, third_write) = logkeeper_effects::join2(archive.index(second), archive.index(third)).await;
        second_write.unwrap();
        third_write.unwrap();
        for pack in [first, second, third] {
            archive.index(pack).await.unwrap();
            assert_eq!(archive.index(Entry { bytes: 2, ..pack }).await.unwrap_err().code, rtdb_log::errors::CUT_EVIDENCE);
        }

        assert!(archive.retired(Lsn(7)).await.unwrap().is_empty());
        let retired = archive.retired(Lsn(8)).await.unwrap();
        assert_eq!(retired, vec![archive.key(first.range).unwrap()]);
        archive.forget_deleted(&retired.iter().collect()).await.unwrap();
        archive.index(first).await.unwrap();
        assert!(!archive.contains(first.range).await.unwrap());
        archive.index(second).await.unwrap();
        assert!(archive.contains(second.range).await.unwrap());
        assert!(archive.contains(third.range).await.unwrap());
        assert_eq!(archive.packs_through(Lsn(8)).await.unwrap(), vec![second.range]);
        assert_eq!(archive.packs_through(Lsn(13)).await.unwrap(), vec![second.range, third.range]);
    }

    #[tokio::test]
    async fn an_upload_below_the_floor_that_no_manifest_names_is_kept() {
        let store = rtdb_unit_store::memory::units();
        let archive = Archive::new(&store, "domain", Uuid::nil(), Replication::Standard);
        let none = BTreeSet::new();
        assert_eq!(archive.evidence_bound(Lsn(0), None, &none).await.unwrap(), EvidenceBound { before: Lsn(0), until: None, owed: None });
        // The indexed pack's object is gone already, so it holds nothing back. The upload after it may be in flight.
        let indexed = Entry { range: SegmentRange { first: Lsn(1), last: Lsn(4), segment: 1 }, birth: false, bytes: 90 };
        archive.index(indexed).await.unwrap();
        assert_eq!(archive.bytes_below(Lsn(4)).await.unwrap(), 0, "a pack that reaches the floor still serves reads");
        assert_eq!(archive.bytes_below(Lsn(5)).await.unwrap(), 90);
        let bound = archive.evidence_bound(Lsn(20), None, &none).await.unwrap();
        assert_eq!(bound, EvidenceBound { before: Lsn(5), until: None, owed: None });
        assert_eq!(archive.retired(bound.before).await.unwrap(), vec![archive.key(indexed.range).unwrap()]);
        let upload = archive.key(SegmentRange { first: Lsn(5), last: Lsn(9), segment: 1 }).unwrap();
        assert!(!archive.expired_upload(&upload, bound.before));
        assert_eq!(archive.evidence_bound(Lsn(3), None, &none).await.unwrap().before, Lsn(1));
    }

    #[tokio::test]
    async fn a_pack_stays_until_the_drop_of_its_segment_is_settled() {
        let store = rtdb_unit_store::memory::units();
        let archive = Archive::new(&store, "domain", Uuid::nil(), Replication::Standard);
        for (first, last, segment) in [(1, 4, 1), (5, 6, 2), (7, 9, 2), (10, 12, 3)] {
            let range = SegmentRange { first: Lsn(first), last: Lsn(last), segment };
            archive.index(Entry { range, birth: false, bytes: 1 }).await.unwrap();
        }
        let held = |segment| Some(OwedPack { segment, committed: None });
        for (owed, before, by) in [
            (vec![2], 5, held(2)), (vec![3, 2], 5, held(2)), (vec![1, 2], 1, held(1)), (vec![3], 10, held(3)),
            (vec![4], 13, None), (vec![], 13, None),
        ] {
            let bound = archive.evidence_bound(Lsn(20), None, &owed.into_iter().collect()).await.unwrap();
            assert_eq!((bound.before, bound.owed), (Lsn(before), by));
        }
        let bound = archive.evidence_bound(Lsn(5), None, &BTreeSet::from([2])).await.unwrap();
        assert_eq!((bound.before, bound.owed), (Lsn(5), None), "a segment above the floor holds nothing back");
    }

    #[test]
    fn an_owed_pack_is_overdue_a_margin_after_its_last_retry_ended() {
        let day = RECEIPT_RETENTION.as_micros() as i64;
        let pack = |committed| OwedPack { segment: 1, committed };
        let lower = |micros| lapse::WitnessedLower::from_persisted_widened(Timestamp(micros));
        assert!(!pack(Some(Timestamp(0))).overdue(RECEIPT_RETENTION, lower(day + 1)));
        assert!(pack(Some(Timestamp(0))).overdue(RECEIPT_RETENTION, lower(3 * day)));
        assert!(pack(None).overdue(RECEIPT_RETENTION, lower(0)));
    }

    #[tokio::test]
    async fn collection_stops_at_a_gap_until_its_pack_arrives() {
        let store = rtdb_unit_store::memory::units();
        let archive = Archive::new(&store, "domain", Uuid::nil(), Replication::Standard);
        let pack = |first, last| Entry { range: SegmentRange { first: Lsn(first), last: Lsn(last), segment: 1 }, birth: false, bytes: 1 };
        let none = BTreeSet::new();
        archive.index(pack(1, 4)).await.unwrap();
        archive.index(pack(8, 9)).await.unwrap();
        assert_eq!(archive.evidence_bound(Lsn(20), None, &none).await.unwrap().before, Lsn(5));
        // Even a caller that names both packs moves the mark only to the gap.
        let all = archive.retired(Lsn(20)).await.unwrap();
        let last = archive.key(pack(8, 9).range).unwrap();
        archive.forget_deleted(&BTreeSet::from([&last])).await.unwrap();
        assert_eq!(archive.certified_ranges().await.unwrap(), (Lsn(0), vec![(Lsn(1), Lsn(4)), (Lsn(8), Lsn(9))]));
        archive.forget_deleted(&all.iter().collect()).await.unwrap();
        assert_eq!(archive.certified_ranges().await.unwrap(), (Lsn(4), vec![(Lsn(8), Lsn(9))]));
        assert!(archive.accounted_below(Lsn(4)).await.unwrap().is_some_and(|kept| kept.covers(Uuid::nil(), Lsn(4))
            && !kept.covers(Uuid::nil(), Lsn(5)) && !kept.covers(Uuid::from_u128(1), Lsn(4))));
        assert!(archive.accounted_below(Lsn(9)).await.unwrap().is_none());
        archive.index(pack(5, 7)).await.unwrap();
        assert!(archive.accounted_below(Lsn(9)).await.unwrap().is_some());
        assert_eq!(archive.evidence_bound(Lsn(20), None, &none).await.unwrap().before, Lsn(10));
    }

    #[test]
    fn archived_lsn_ranges_keep_their_manifest_bytes_and_object_name() {
        let mut bytes = b"RTDB-SEAL-INDEX\x03".to_vec();
        bytes.extend_from_slice(&6u64.to_be_bytes());
        bytes.extend_from_slice(&1u64.to_be_bytes());
        bytes.extend_from_slice(&7u64.to_be_bytes());
        bytes.extend_from_slice(&9u64.to_be_bytes());
        bytes.extend_from_slice(&1u128.to_be_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&512u64.to_be_bytes());

        let manifest = Manifest::decode(&bytes).unwrap();
        assert_eq!(manifest.retired_through, Lsn(6));
        assert_eq!(manifest.packs[0].range, SegmentRange { first: Lsn(7), last: Lsn(9), segment: 1 });
        assert_eq!(manifest.packs[0].bytes, 512);
        assert_eq!(manifest.seek(Lsn(9)), 0);
        assert_eq!(manifest.seek(Lsn(10)), 1);
        let singleton = Entry { range: SegmentRange { first: Lsn(7), last: Lsn(7), segment: 1 }, birth: false, bytes: 512 };
        assert!(index_step::sound(&[singleton], Lsn(6)));
        assert!(!index_step::sound(&[singleton], Lsn(7)));
        assert!(!index_step::sound(&[singleton, singleton], Lsn(6)));
        assert_eq!(manifest.encode().as_ref(), bytes.as_slice());
        for end in 0..bytes.len() { assert!(Manifest::decode(&bytes[..end]).is_err(), "{end}"); }
        assert!(Manifest::decode(&[&bytes[..], &[0]].concat()).is_err());
        // The first pack above a retired prefix holds no birth, and no byte but 0 and 1 says whether one does.
        let birth = bytes.len() - 9;
        for flag in 1..=u8::MAX {
            let mut other = bytes.clone();
            other[birth] = flag;
            assert!(Manifest::decode(&other).is_err(), "{flag}");
        }
        let name = "0000000000000009-0000000000000007-00000000000000000000000000000001";
        assert_eq!(manifest.packs[0].range.name(), name);
        assert_eq!(SegmentRange::parse(name), Some(manifest.packs[0].range));
    }
}
