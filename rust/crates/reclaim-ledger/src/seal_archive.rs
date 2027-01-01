//! Immutable packs of committed packets and their per-database manifest.

use rtdb_unit_store::{passthrough::unframed, unit_store::UnitStore};
use rtdb_unit_contract::scoped_path::ScopedObjectPath;
use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag};
use {
    rtdb_storage_encoding::coord::{Lsn, Version},
    rtdb_value::{codec::{image, read_image}, error::Result, timestamp::Timestamp}, rtdb_domain::{lapse, retry_identity::RECEIPT_RETENTION},
    rtdb_log::{CommittedPacket, Frame, RtdbLog, StorageRefusal},
    rtdb_keys::names::UnitSeal,
    rtdb_unit_contract::key::ObjectKey,
};
use rtdb_frame_evidence::{frame_header::FrameHeader, stored_frame::StoredFrame};
use uuid::Uuid;

use super::receipt_seals::{self, malformed};

#[path = "seal_archive_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seal_archive_step;
use seal_archive_step as step;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept;
pub use kept::{KeptRecords, PackRange};
use kept::{Entry, first_missing, whole_prefix, whole_through};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_step;
use index_step::Place;
mod pack;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

/// Issued only after the archive covers every required position.
pub struct AccountedHistory { database: Uuid, through: Lsn }

impl AccountedHistory {
    /// The manifest must account for the complete interval the backend would trim.
    pub async fn read(store: &UnitStore, domain: &str, database: Uuid, through: Lsn) -> Result<Option<Self>> {
        let key = receipt_seals::prefix(domain, database)?.object("manifest")?;
        let (manifest, _) = read_manifest(store, &key).await?;
        Ok(whole_through(&manifest.packs, manifest.retired_through, through)
            .then_some(Self { database, through }))
    }

    pub fn covers(&self, database: Uuid, through: Lsn) -> bool {
        index_step::accounts(self.database == database, through, self.through)
    }
}


pub struct Archive<'a> {
    store: &'a UnitStore,
    domain: &'a str,
    database: Uuid,
    log: &'a dyn RtdbLog,
}

impl PackRange {
    fn name(self) -> String {
        let (last, first) = self.name_fields();
        format!("{last:016x}-{first:016x}")
    }

    fn parse(name: &str) -> Option<Self> {
        let (last, first) = name.split_once('-')?;
        let (Ok(last), Ok(first)) = (u64::from_str_radix(last, 16), u64::from_str_radix(first, 16)) else {
            return None;
        };
        let range = Self { last: Lsn(last), first: Lsn(first) };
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
}

pub struct Pack {
    entry: Entry,
    seal: Option<UnitSeal>,
}

const MANIFEST_NAME: &[u8] = b"RTDB-SEAL-INDEX";
const MANIFEST_FORMAT: u8 = 4;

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
            .ok_or_else(malformed)?;
        let framed = bytes.get(offset..).ok_or_else(malformed)?;
        let bytes = unframed(framed, MANIFEST_FORMAT, crate::errors::SEAL_INDEX_FORMAT, "An index of archived log")?;
        let index: stored::Index = read_image(bytes).map_err(|_| malformed())?;
        let retired_through = Lsn(index.retired_through);
        let packs: Vec<Entry> = index.packs.into_iter().map(|stored::Pack { first, last, birth, bytes }| Entry {
            range: PackRange { first: Lsn(first), last: Lsn(last) }, birth, bytes,
        }).collect();
        if !index_step::sound(&packs, retired_through) { return Err(malformed()); }
        Ok(Self { retired_through, packs })
    }

    fn encode(&self) -> Bytes {
        let index = stored::Index {
            retired_through: self.retired_through.0,
            packs: self.packs.iter().map(|&Entry { range, birth, bytes }| stored::Pack {
                first: range.first.0, last: range.last.0, birth, bytes,
            }).collect(),
        };
        [MANIFEST_NAME, &[MANIFEST_FORMAT], &image(&index)].concat().into()
    }

    fn seek(&self, position: Lsn) -> usize {
        index_step::seek(&self.packs, self.retired_through, position)
    }
}

async fn read_manifest(store: &UnitStore, key: &ObjectKey) -> Result<(Manifest, Option<Tag>)> {
        match store.get_tagged(key).await? {
            Some((bytes, tag)) => Ok((Manifest::decode(&bytes)?, Some(tag))),
            None => Ok((Manifest::default(), None)),
        }
    }

/// Start a fresh test store after compaction retired an entire prefix.
#[cfg(feature = "test-support")]
pub async fn seed_retired_prefix(store: &UnitStore, domain: &str, database: Uuid, through: Lsn) -> Result<()> {
    let key = receipt_seals::prefix(domain, database)?.object("manifest")?;
    let compacted = Manifest { retired_through: through, packs: Vec::new() };
    if !matches!(store.create(&key, compacted.encode()).await?, CreateOutcome::Created(_)) {
        return Err(rtdb_value::error::Anomaly::from_code(
            crate::errors::SEAL_INDEX_FORMAT, "An initial archive manifest must be created on an empty store",
        ));
    }
    Ok(())
}

impl<'a> Archive<'a> {
    pub fn new(store: &'a UnitStore, domain: &'a str, database: Uuid, log: &'a dyn RtdbLog) -> Self {
        Self { store, domain, database, log }
    }

    fn directory(&self) -> Result<ScopedObjectPath> { receipt_seals::prefix(self.domain, self.database) }

    fn key(&self, range: PackRange) -> Result<ObjectKey> {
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

    /// The object keys of every pack currently indexed by the archive manifest.
    pub async fn indexed_keys(&self) -> Result<BTreeSet<ObjectKey>> {
        let (manifest, _) = self.manifest().await?;
        manifest.packs.iter().map(|pack| self.key(pack.range)).collect()
    }

    async fn manifest(&self) -> Result<(Manifest, Option<Tag>)> {
        read_manifest(self.store, &self.manifest_key()?).await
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

    pub async fn contains(&self, range: PackRange) -> Result<bool> {
        let (manifest, _) = self.manifest().await?;
        Ok(manifest.packs.get(manifest.seek(range.first)).is_some_and(|pack| {
            let held = pack.range;
            step::same_pack(held.first.0, held.last.0, range.first.0, range.last.0)
        }))
    }

    pub async fn first_unarchived(&self, range: PackRange) -> Result<Option<Lsn>> {
        let (manifest, _) = self.manifest().await?;
        Ok(first_missing(&manifest.packs, manifest.retired_through, range))
    }

    /// The account that lets the log records of `range` go, or `None` while the index misses one of them. It reads the
    /// index and opens no pack: a pack is indexed only after its object is stored.
    pub async fn kept(&self, range: PackRange) -> Result<Option<KeptRecords>> {
        let (manifest, _) = self.manifest().await?;
        Ok(KeptRecords::of(&manifest.packs, manifest.retired_through, range))
    }

    /// Keeps `packets` as one pack, or answers the pack an interrupted attempt already kept for their positions. The log can
    /// prove the same commit in more than one way, so the kept pack may hold other proofs over the same frames.
    pub async fn keep(&self, sealing: &UnitStore, packets: &[CommittedPacket]) -> Result<Pack> {
        for packet in packets { self.verified(packet)?; }
        let (range, bytes) = pack::encode(packets)?;
        let birth = packets.first().and_then(|packet| packet.frames().first()).map(header).transpose()?
            .is_some_and(|header| header.is_genesis());
        let name = rtdb_unit_contract::unit_name::UnitName::new(self.key(range)?)?;
        let mut length = bytes.len() as u64;
        let stored = match sealing.put_unit(&name, &rtdb_storage_encoding::page_layout::FIXED, bytes).await {
            Err(rtdb_unit_contract::error::Error::ConflictingObject(_)) => {
                let kept = self.kept_pack(sealing, range, packets).await?;
                length = kept.len() as u64;
                sealing.put_unit(&name, &rtdb_storage_encoding::page_layout::FIXED, kept).await?
            }
            stored => stored?,
        };
        Ok(Pack { entry: Entry { range, birth, bytes: length }, seal: stored.sealed.map(|stored| stored.seal) })
    }

    /// The pack already stored for `range`, once the log proves it and it holds the frames of `offered`.
    async fn kept_pack(&self, sealing: &UnitStore, range: PackRange, offered: &[CommittedPacket]) -> Result<Bytes> {
        let key = self.key(range)?;
        let reader = sealing.unit_reader(&key).await?;
        let bytes = reader.read(0..reader.plaintext_length()).await?;
        let kept = pack::decode(&bytes, range)?;
        for packet in &kept { self.verified(packet)?; }
        if !kept.iter().flat_map(CommittedPacket::frames).eq(offered.iter().flat_map(CommittedPacket::frames)) {
            return Err(malformed());
        }
        Ok(bytes)
    }

    fn verified(&self, packet: &CommittedPacket) -> Result<()> {
        if !step::packet_owner(packet.database().uuid().as_u128(), self.database.as_u128()) { return Err(malformed()); }
        packet.verify(self.log).map(drop).map_err(StorageRefusal::anomaly)
    }

    pub async fn publish(&self, pack: Pack) -> Result<()> {
        self.index(pack.entry).await
    }

    async fn index(&self, pack: Entry) -> Result<()> {
        self.edit_manifest(|manifest| match index_step::place(&manifest.packs, manifest.retired_through, pack) {
            Place::Stands => Ok(false),
            Place::At(at) => {
                manifest.packs.insert(at, pack);
                Ok(true)
            }
            Place::Refused => Err(malformed()),
        }).await
    }

    async fn edit_manifest(&self, edit: impl Fn(&mut Manifest) -> Result<bool>) -> Result<()> {
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            let write = self.edit_manifest_once(&edit).await?;
            if !step::retry_manifest(write) { return Ok(()); }
        }
    }

    async fn edit_manifest_once(&self, edit: &impl Fn(&mut Manifest) -> Result<bool>) -> Result<Option<bool>> {
        let (mut manifest, tag) = self.manifest().await?;
        if !edit(&mut manifest)? { return Ok(None); }
        self.replace_manifest(&manifest, tag).await.map(Some)
    }

    /// How far below a raised `floor` the archive may let packs go at `lower`, a keeper-witnessed lower bound on now.
    ///
    /// A floor raise ends the reads of the cuts it passes. It does not end the retries of the submits decided there: each
    /// answers from its receipt until its horizon, and its evidence is a frame of a pack. A pack therefore stays until
    /// [`RECEIPT_RETENTION`] after its last frame, past every horizon in it. Without a witness it stays.
    /// A pack holds the ciphertext of a record and never its key, so what a purge erases can no longer be read from it.
    #[allow(clippy::indexing_slicing, reason = "`whole_prefix` returns at most the cut that `seek` made.")]
    pub async fn evidence_bound(&self, floor: Lsn, lower: Option<lapse::WitnessedLower>) -> Result<EvidenceBound> {
        let (manifest, _) = self.manifest().await?;
        let mut passed = manifest.retired_through;
        // The mark that collection leaves speaks for every record below it, so no pack goes past a missing one.
        for pack in &manifest.packs[..whole_prefix(&manifest.packs, passed, manifest.seek(floor))] {
            if let Some(time) = self.last_time(pack.range).await? {
                if let lapse::Answering::Until(until) = lapse::answering(time, RECEIPT_RETENTION, lower) {
                    return Ok(EvidenceBound { before: pack.range.first, until });
                }
            }
            passed = pack.range.last;
        }
        // An upload that no manifest entry names yet lies past the last pack before a gap. It may hold a live retry's evidence.
        Ok(EvidenceBound { before: floor.min(Lsn(rtdb_storage_encoding::counter::next_or_last(passed.0))), until: None })
    }

    /// The commit time of the last timed frame in the pack of `range`. A decision is always timed, and times never fall
    /// along the log, so none in the pack is later. `None` when it holds no timed frame or is already deleted. A frame of a
    /// kind this version does not know refuses: it can hold a later time than the frames below it.
    async fn last_time(&self, range: PackRange) -> Result<Option<Timestamp>> {
        let key = self.key(range)?;
        let mut at = range.last;
        while step::search_in_pack(at.0, range.first.0) {
            let Some(mut page) = self.page(range, &key, at, at, 1).await? else { return Ok(None); };
            let packet = page.pop().ok_or_else(malformed)?;
            let headers = packet.frames().iter().map(header).collect::<Result<Vec<_>>>()?;
            if let Some(time) = last_committed(headers.iter())? { return Ok(Some(time)); }
            let before = packet.first().previous().ok_or_else(malformed)?;
            at = Lsn(step::previous_position(at.0, before.0).ok_or_else(malformed)?);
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
            owned.name(key.as_str()).and_then(|name| name.strip_prefix("packs/")).and_then(PackRange::parse)
                .is_some_and(|range| range.below_floor(floor))
        })
    }

    pub async fn forget_deleted(&self, deleted: &BTreeSet<&ObjectKey>) -> Result<()> {
        if deleted.is_empty() { return Ok(()); }
        self.edit_manifest(|manifest| {
            let count = self.deleted_prefix(&manifest.packs, deleted)?;
            let count = whole_prefix(&manifest.packs, manifest.retired_through, count);
            let Some(mark) = index_step::let_go(&manifest.packs, manifest.retired_through, count) else { return Ok(false); };
            manifest.retired_through = mark;
            manifest.packs.drain(..count);
            Ok(true)
        }).await
    }

    fn deleted_prefix(&self, packs: &[Entry], deleted: &BTreeSet<&ObjectKey>) -> Result<usize> {
        for (index, pack) in packs.iter().enumerate() {
            if !deleted.contains(&self.key(pack.range)?) { return Ok(index); }
        }
        Ok(packs.len())
    }

    /// The packet that holds the birth of this database, which is the first record of its log.
    pub async fn birth(&self) -> Result<Option<CommittedPacket>> {
        let (manifest, _) = self.manifest().await?;
        let Some(pack) = manifest.packs.first().filter(|pack| pack.birth) else { return Ok(None); };
        let Some(packet) = self.cut_in(pack.range, &self.key(pack.range)?, pack.range.first).await? else { return Ok(None); };
        let genesis = packet.frames().first().map(header).transpose()?.map(|header| header.is_genesis());
        step::birth_packet(genesis, packet).map(Some).ok_or_else(malformed)
    }

    /// The archived packet that holds the record at `at`.
    pub async fn cut(&self, at: Lsn) -> Result<Option<CommittedPacket>> {
        let (manifest, _) = self.manifest().await?;
        let Some(pack) = index_step::cut_pack_step(&manifest.packs, manifest.retired_through, at) else {
            return Ok(None);
        };
        self.cut_in(pack.range, &self.key(pack.range)?, at).await
    }

    /// Archive packs starting at or below `through`, in ascending log order.
    pub async fn packs_through(&self, through: Lsn) -> Result<Vec<PackRange>> {
        let (manifest, _) = self.manifest().await?;
        Ok(manifest.packs.into_iter().map(|pack| pack.range).take_while(|range| step::include_pack(range.first.0, through.0)).collect())
    }

    /// The first record of `version` at or below `through`, with its packet. A control keeps the version of the record before
    /// it, so the first record of a version is the one that made it.
    pub async fn home(&self, version: Version, through: Lsn) -> Result<Option<(Lsn, CommittedPacket)>> {
        let mut found = None;
        for range in self.packs_through(through).await?.into_iter().rev() {
            let (candidate, look_earlier) = self.home_in(version, through, range).await?;
            found = candidate.or(found);
            if !look_earlier { break; }
        }
        Ok(found)
    }

    async fn home_in(&self, version: Version, through: Lsn, range: PackRange) -> Result<(Option<(Lsn, CommittedPacket)>, bool)> {
        let last = Lsn(step::search_end(range.last.0, through.0));
        let Some((at, packet)) = self.first_at_or_past(version, PackRange { last, ..range }, range).await? else {
            return Ok((None, false));
        };
        let made = packet.frame(at).ok_or_else(malformed)?.cut.version();
        let (exact, earlier) = step::home_candidate(made.0, version.0, at.0, range.first.0);
        Ok((exact.then_some((at, packet)), earlier))
    }

    /// The first record of `within` whose version is at least `version`. Versions never fall along a log.
    async fn first_at_or_past(
        &self, version: Version, within: PackRange, range: PackRange,
    ) -> Result<Option<(Lsn, CommittedPacket)>> {
        let key = self.key(range)?;
        let mut bounds = (within.first <= within.last).then_some((within.first.0, within.last.0));
        let mut found = None;
        while let Some((low, high)) = bounds {
            let middle = Lsn(step::midpoint(low, high));
            let Some(packet) = self.cut_in(range, &key, middle).await? else { return Ok(None); };
            let below = packet.frame(middle).ok_or_else(malformed)?.cut.version() < version;
            (bounds, found) = step::narrow(low, middle.0, high, below, (middle, packet), found);
        }
        Ok(found)
    }

    async fn cut_in(&self, range: PackRange, key: &ObjectKey, at: Lsn) -> Result<Option<CommittedPacket>> {
        let Some(mut page) = self.page(range, key, at, at, 1).await? else { return Ok(None); };
        page.pop().ok_or_else(malformed).map(Some)
    }

    /// The contiguous archive prefix above `after`. A missing pack leaves the caller at the last packet.
    pub async fn packets_after(&self, mut after: Lsn, through: Lsn, max: usize) -> Result<Vec<CommittedPacket>> {
        if !step::needs_page(after.0, through.0, max) { return Ok(Vec::new()); }
        let (manifest, _) = self.manifest().await?;
        let mut result = Vec::new();
        for pack in manifest.packs.iter().skip(manifest.seek(after.next().ok_or_else(malformed)?)) {
            let Some(packets) = self.next_page(pack.range, after, through, result.len(), max).await? else { break; };
            if append_page(&mut result, &mut after, through, packets) { break; }
        }
        Ok(result)
    }

    async fn next_page(
        &self, range: PackRange, after: Lsn, through: Lsn, used: usize, max: usize,
    ) -> Result<Option<Vec<CommittedPacket>>> {
        let next = after.next().ok_or_else(malformed)?;
        let Some(left) = step::pack_budget(range.first.0, next.0, used, max) else { return Ok(None); };
        self.page(range, &self.key(range)?, next, through, left).await
    }

    async fn page(&self, range: PackRange, key: &ObjectKey, at: Lsn, through: Lsn, max: usize) -> Result<Option<Vec<CommittedPacket>>> {
        let read = self.read_page(range, key, at, through, max).await;
        step::archive_page_step(read.map_err(|error| (error.code.is(&rtdb_unit_contract::error::MISSING_OBJECT), error)))
    }

    /// At most `max` packets of one pack, from the one that holds `at` up to the one that holds `through`. The log proves each.
    async fn read_page(&self, range: PackRange, key: &ObjectKey, at: Lsn, through: Lsn, max: usize) -> Result<Vec<CommittedPacket>> {
        let reader = self.store.unit_reader(key).await?;
        let prefix = reader.read(0..pack::HEADER_BYTES as u64).await?;
        let header = pack::Header::decode(&prefix, reader.plaintext_length(), range)?;
        let slots = header.slots(&reader.read(header.index()).await?, range)?;
        let from = step::page_start(slots.partition_point(|slot| slot.first <= at));
        let past = slots.partition_point(|slot| slot.first <= through);
        let end = step::page_end(from, past, max);
        let wanted = slots.get(from..end).ok_or_else(malformed)?;
        let (Some(first), Some(last)) = (wanted.first(), wanted.last()) else { return Ok(Vec::new()); };
        let start = first.bytes.start;
        let bytes = reader.read(start..last.bytes.end).await?;
        self.page_packets(range, wanted, start, &bytes)
    }

    /// The packets that `wanted` places in `bytes`, which start at `start` of the pack.
    fn page_packets(&self, range: PackRange, wanted: &[pack::Slot], start: u64, bytes: &Bytes) -> Result<Vec<CommittedPacket>> {
        let mut next = None;
        wanted.iter().map(|slot| {
            let (from, to) = step::page_slice(start, slot.bytes.start, slot.bytes.end, bytes.len())
                .ok_or_else(malformed)?;
            let packet = CommittedPacket::decode(bytes.slice(from..to)).map_err(|_| malformed())?;
            if !step::page_packet(next, slot.first.0, packet.first().0, packet.last().0, range.last.0) {
                return Err(malformed());
            }
            next = Some(packet.last().next().map(|at| at.0));
            self.verified(&packet)?;
            Ok(packet)
        }).collect()
    }
}

fn append_page(result: &mut Vec<CommittedPacket>, after: &mut Lsn, through: Lsn, packets: Vec<CommittedPacket>) -> bool {
    for packet in packets {
        *after = packet.last();
        result.push(packet);
        if step::page_complete(after.0, through.0) { return true; }
    }
    false
}

/// The public header of an archived frame.
fn header(frame: &Frame) -> Result<FrameHeader> { Ok(StoredFrame::decode(&frame.body)?.opening.header) }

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
    fn exact_reads_keep_both_pack_edges_and_skip_gaps() {
        let pack = |first, last| Entry {
            range: PackRange { first: Lsn(first), last: Lsn(last) }, birth: false, bytes: 42,
        };
        let packs = [pack(3, 5), pack(7, 7)];
        let cut = |at| index_step::cut_pack_step(&packs, Lsn(2), Lsn(at));
        assert_eq!(cut(2), None);
        assert_eq!(cut(3), Some(packs[0]));
        assert_eq!(cut(5), Some(packs[0]));
        assert_eq!(cut(6), None);
        assert_eq!(cut(7), Some(packs[1]));
        assert_eq!(cut(8), None);
        assert_eq!(index_step::cut_pack_step(&[], Lsn(0), Lsn(1)), None);
    }

    #[test]
    fn an_empty_page_and_a_read_failure_are_distinct_from_a_missing_pack() {
        let page = step::archive_page_step::<Vec<u64>, u8>;
        assert_eq!(page(Ok(vec![])), Ok(Some(vec![])));
        assert_eq!(page(Ok(vec![7])), Ok(Some(vec![7])));
        assert_eq!(page(Err((true, 1))), Ok(None));
        assert_eq!(page(Err((false, 2))), Err(2));
    }

    #[test]
    fn search_keeps_the_earliest_hit_and_stops_at_the_endpoints() {
        assert_eq!(step::narrow(1, 2, 4, true, 2, Some(5)), (Some((3, 4)), Some(5)));
        assert_eq!(step::narrow(1, 2, 4, false, 2, Some(5)), (Some((1, 1)), Some(2)));
        assert_eq!(step::narrow(0, 0, 0, false, 0, None), (None, Some(0)));
        assert_eq!(step::narrow(1, u64::MAX, u64::MAX, true, 2, None), (None, None));
    }

    #[test]
    fn page_limits_clip_at_the_last_eligible_slot_without_wrapping() {
        assert_eq!(step::page_end(3, 2, 4), 3);
        assert_eq!(step::page_end(3, 7, 0), 3);
        assert_eq!(step::page_end(3, 7, 2), 5);
        assert_eq!(step::page_end(3, 7, usize::MAX), 7);
    }

    #[test]
    fn page_offsets_are_relative_to_the_read_and_must_fit_it() {
        assert_eq!(step::page_slice(10, 10, 12, 5), Some((0, 2)));
        assert_eq!(step::page_slice(10, 12, 15, 5), Some((2, 5)));
        assert_eq!(step::page_slice(10, 9, 12, 5), None);
        assert_eq!(step::page_slice(10, 13, 12, 5), None);
        assert_eq!(step::page_slice(10, 12, 12, 5), None);
        assert_eq!(step::page_slice(10, 12, 16, 5), None);
        assert_eq!(step::page_slice(u64::MAX - 2, u64::MAX - 1, u64::MAX, 2), Some((1, 2)));
    }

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
        let mut earlier = b"RTDB-SEAL-INDEX\x03".to_vec();
        earlier.extend_from_slice(&0_u64.to_be_bytes());
        let mut later = Manifest::default().encode().to_vec();
        later[MANIFEST_NAME.len()] = 5;
        for other in [earlier, later] {
            assert_eq!(Manifest::decode(&other).err().unwrap().code, crate::errors::SEAL_INDEX_FORMAT);
        }
        for damaged in [b"".as_slice(), MANIFEST_NAME, b"RTDB-SEALS\x05", b"RTDB-SEAL-INDEX\x04"] {
            assert_eq!(Manifest::decode(damaged).err().unwrap().code, rtdb_log::errors::CUT_EVIDENCE);
        }
    }

    #[tokio::test]
    async fn retiring_an_unindexed_pack_upload_uses_the_canonical_name_and_inclusive_floor() {
        let store = rtdb_unit_store::memory::units();
        let log = rtdb_log::test_support::memory_log();
        let archive = Archive::new(&store, "domain", Uuid::nil(), &log);
        let pack = archive.key(PackRange { first: Lsn(3), last: Lsn(5) }).unwrap();
        assert!(!archive.expired_upload(&pack, Lsn(5)));
        assert!(archive.expired_upload(&pack, Lsn(6)));
        assert!(!archive.expired_upload(&archive.manifest_key().unwrap(), Lsn(6)));
        assert!(!Archive::new(&store, "domain", Uuid::from_u128(1), &log).expired_upload(&pack, Lsn(6)));
    }

    #[tokio::test]
    async fn concurrent_pack_publications_survive_retirement_and_retry() {
        let store = rtdb_unit_store::memory::units();
        let log = rtdb_log::test_support::memory_log();
        let archive = Archive::new(&store, "domain", Uuid::nil(), &log);
        let first = Entry { range: PackRange { first: Lsn(4), last: Lsn(7) }, birth: true, bytes: 1 };
        let second = Entry { range: PackRange { first: Lsn(8), last: Lsn(9) }, birth: false, bytes: 1 };
        let third = Entry { range: PackRange { first: Lsn(12), last: Lsn(13) }, birth: false, bytes: 1 };
        archive.index(first).await.unwrap();
        let (second_write, third_write) = bijection_effects::join2(archive.index(second), archive.index(third)).await;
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
        assert_eq!(
            archive.indexed_keys().await.unwrap(),
            BTreeSet::from([archive.key(second.range).unwrap(), archive.key(third.range).unwrap()]),
        );
        assert_eq!(archive.packs_through(Lsn(8)).await.unwrap(), vec![second.range]);
        assert_eq!(archive.packs_through(Lsn(13)).await.unwrap(), vec![second.range, third.range]);
    }

    #[tokio::test]
    async fn an_upload_below_the_floor_that_no_manifest_names_is_kept() {
        let store = rtdb_unit_store::memory::units();
        let log = rtdb_log::test_support::memory_log();
        let archive = Archive::new(&store, "domain", Uuid::nil(), &log);
        assert_eq!(archive.evidence_bound(Lsn(0), None).await.unwrap(), EvidenceBound { before: Lsn(0), until: None });
        // The indexed pack's object is gone already, so it holds nothing back. The upload after it may be in flight.
        let indexed = Entry { range: PackRange { first: Lsn(1), last: Lsn(4) }, birth: false, bytes: 90 };
        archive.index(indexed).await.unwrap();
        assert_eq!(archive.bytes_below(Lsn(4)).await.unwrap(), 0, "a pack that reaches the floor still serves reads");
        assert_eq!(archive.bytes_below(Lsn(5)).await.unwrap(), 90);
        let bound = archive.evidence_bound(Lsn(20), None).await.unwrap();
        assert_eq!(bound, EvidenceBound { before: Lsn(5), until: None });
        assert_eq!(archive.retired(bound.before).await.unwrap(), vec![archive.key(indexed.range).unwrap()]);
        let upload = archive.key(PackRange { first: Lsn(5), last: Lsn(9) }).unwrap();
        assert!(!archive.expired_upload(&upload, bound.before));
        assert_eq!(archive.evidence_bound(Lsn(3), None).await.unwrap().before, Lsn(1));
    }

    #[tokio::test]
    async fn collection_stops_at_a_gap_until_its_pack_arrives() {
        let store = rtdb_unit_store::memory::units();
        let log = rtdb_log::test_support::memory_log();
        let archive = Archive::new(&store, "domain", Uuid::nil(), &log);
        let pack = |first, last| Entry { range: PackRange { first: Lsn(first), last: Lsn(last) }, birth: false, bytes: 1 };
        archive.index(pack(1, 4)).await.unwrap();
        archive.index(pack(8, 9)).await.unwrap();
        assert_eq!(archive.evidence_bound(Lsn(20), None).await.unwrap().before, Lsn(5));
        // Even a caller that names both packs moves the mark only to the gap.
        let all = archive.retired(Lsn(20)).await.unwrap();
        let last = archive.key(pack(8, 9).range).unwrap();
        archive.forget_deleted(&BTreeSet::from([&last])).await.unwrap();
        assert_eq!(archive.certified_ranges().await.unwrap(), (Lsn(0), vec![(Lsn(1), Lsn(4)), (Lsn(8), Lsn(9))]));
        archive.forget_deleted(&all.iter().collect()).await.unwrap();
        assert_eq!(archive.certified_ranges().await.unwrap(), (Lsn(4), vec![(Lsn(8), Lsn(9))]));
        assert!(AccountedHistory::read(archive.store, archive.domain, archive.database, Lsn(4)).await.unwrap().is_some_and(|kept| kept.covers(Uuid::nil(), Lsn(4))
            && !kept.covers(Uuid::nil(), Lsn(5)) && !kept.covers(Uuid::from_u128(1), Lsn(4))));
        assert!(AccountedHistory::read(archive.store, archive.domain, archive.database, Lsn(9)).await.unwrap().is_none());
        archive.index(pack(5, 7)).await.unwrap();
        assert!(AccountedHistory::read(archive.store, archive.domain, archive.database, Lsn(9)).await.unwrap().is_some());
        assert_eq!(archive.evidence_bound(Lsn(20), None).await.unwrap().before, Lsn(10));
    }

    #[test]
    fn archived_lsn_ranges_keep_their_manifest_bytes_and_object_name() {
        let mut bytes = b"RTDB-SEAL-INDEX\x04".to_vec();
        bytes.extend_from_slice(&6u64.to_be_bytes());
        bytes.extend_from_slice(&1u64.to_be_bytes());
        bytes.extend_from_slice(&7u64.to_be_bytes());
        bytes.extend_from_slice(&9u64.to_be_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&512u64.to_be_bytes());

        let manifest = Manifest::decode(&bytes).unwrap();
        assert_eq!(manifest.retired_through, Lsn(6));
        assert_eq!(manifest.packs[0].range, PackRange { first: Lsn(7), last: Lsn(9) });
        assert_eq!(manifest.packs[0].bytes, 512);
        assert_eq!(manifest.seek(Lsn(9)), 0);
        assert_eq!(manifest.seek(Lsn(10)), 1);
        let singleton = Entry { range: PackRange { first: Lsn(7), last: Lsn(7) }, birth: false, bytes: 512 };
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
        let name = "0000000000000009-0000000000000007";
        assert_eq!(manifest.packs[0].range.name(), name);
        assert_eq!(PackRange::parse(name), Some(manifest.packs[0].range));
    }
}
