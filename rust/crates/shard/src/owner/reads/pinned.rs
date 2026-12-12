//! The pinned multi-shard cut a two-phase read holds (SHARD-v2 ix-interface 2).
//!
//! A read that scores in two phases, a statistics phase (BM25 `N`, `avgdl` and `df` over the read's places) and then
//! scoring, must see one snapshot in both, and must not have a trim or a flush drop what the second phase reads. A
//! [`PinnedCut`] is opened at a version `v`:
//!
//! - it pins every owning shard's retention at `v` first ([`ReadPin`]), so nothing below `v` goes while it waits; a shard
//!   whose reader cannot pin it in memory, a follower or an owner on another node, is held by one lease at home instead
//!   ([`ReadLease`]: keyed, renewed, released on drop, expiring with a maximum), which the shard's seated trim and the
//!   history floor raise both respect, and a cut whose lease lapsed refuses [`PinnedCut::require_held`];
//! - it waits until V5' completeness holds for every owning shard through `v`, or refuses Busy
//!   `rtdb.shard/incomplete` once the readers' patience is spent, releasing its pins;
//! - it keeps the state each shard published once complete, a value: a write or a flush after it leaves the cut as it was,
//!   so both phases read the same snapshot;
//! - it admits every part under one committed family mask, read once every owner is complete (SHARD-v2 R52,
//!   [`ShardReads::admit_family`]): each owner's rows, signed sections and statistics hide every version carrying a unit an
//!   erase by unit acknowledged before the cut was opened closed, at the cut's version, without waiting on any resolution.
//!
//! The pins release when the cut drops. At N = 1 the cut is one reader, home's, which never waits on another shard.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{head::HeadState, history::{ShardPlacement, edep_cover::EdepCoverStamp}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::Place, timestamp::Timestamp};

use rtdb_value::{id::TableRef, index_key::KeyRange};

use rtdb_index::{projection::VersionId, section::SectionKey, witness::{MembershipRange, WitnessEvidence}};
use rtdb_typed::{filter::WitnessSelection, read::ReadReport, summary_witness::SummaryWitness};
use crate::placement::tiling::{Answer, require_tiling};
use super::index_read::{IndexSections, SectionSource};
use crate::owner::reads::fresh::{ShardReader, ShardReads, not_running};
use rtdb_writer::read_pins::ReadPin;

/// A held read cut can confirm that retention still covers its parts.
pub(crate) trait RetentionHold: Send + Sync {
    fn require_held(&self) -> Result<()>;
}

/// One shard's part of a [`PinnedCut`]: its reader, pinned at the cut's version, and the state the shard published once
/// it was complete through it. The state holds every frame of the shard's stream at or below the version, and may hold
/// later ones, which a read at the version leaves out.
pub struct PinnedShard {
    shard: ShardId,
    version: Version,
    head: HeadState,
    reader: Option<ShardReader>,
    _pin: ReadPin,
    /// The lease holding the cut's retention on shards this process cannot pin ([`PinnedCut::require_held`]).
    lease: Option<Arc<dyn RetentionHold>>,
}

impl PinnedShard {
    pub fn shard(&self) -> ShardId { self.shard }

    /// The version the part is read at.
    pub fn version(&self) -> Version { self.version }

    /// The state both phases read from: the same value for as long as the cut lives.
    pub fn head(&self) -> &HeadState { &self.head }

    /// The shard's reader, for what the part needs of the live shard (its epoch, its feed wake); `None` for the part of a
    /// database of one shard, which has no shard runtime.
    pub fn reader(&self) -> Option<&ShardReader> { self.reader.as_ref() }

    /// Refuses [`rtdb_writer::errors::CUT_RETIRED`] once the lease that holds this part's retention is no longer shown held
    /// ([`RetentionHold::require_held`]): a part of a shard this process pins in memory is held while the cut lives.
    pub fn require_held(&self) -> Result<()> { self.lease.as_ref().map_or(Ok(()), |lease| lease.require_held()) }

    /// The sections of `key` within `range` the part reads at the cut's version: the head sections and the section of
    /// every segment visible there, under the same pin, so neither a flush, a compaction nor a trim drops one while the
    /// cut lives. A visible segment whose section is missing or damaged has it derived again; refused
    /// `rtdb.index/section-missing` where that is impossible (no empty fallback).
    pub async fn index(&self, source: &SectionSource, key: &SectionKey, range: &KeyRange) -> Result<IndexSections> {
        self.require_held()?;
        source.sections(&self.head, key, range, self.version).await
    }
}

/// Which registry rows a reader may see while the owners its membership nominates are discovered (ix-placeset; R18 under the
/// committed R52 mask): the scope the typed evaluator applies to the answer's destinations, applied before a grant can nominate
/// a destination owner, so a hidden grant never opens one.
#[async_trait::async_trait]
pub trait RegistryAdmission: Send {
    /// The versions among `rows`, storage keys of `registry`'s rows that `part` holds at the cut, that the reader is admitted to,
    /// `part`'s state admitted under `family`. `None` where the reader sees every row of the registry, an empty set where it
    /// sees none of them.
    async fn admitted(
        &mut self, part: &PinnedShard, family: &Arc<LineageErasures>, registry: &TableRef, rows: BTreeSet<Vec<u8>>,
    ) -> Result<Option<BTreeSet<VersionId>>>;
}

/// A read's snapshot across the shards that own its places, at one version, holding their retention while it lives.
pub struct PinnedCut {
    version: Version,
    parts: BTreeMap<ShardId, PinnedShard>,
    /// The lease at home that holds the retention of the parts this process cannot pin in memory, `None` when every owner is
    /// pinned here.
    lease: Option<Arc<dyn RetentionHold>>,
    /// The system time of the version line at the cut, as home answered it once the cut was complete: the one time every read at
    /// this version takes, whichever owners it touches. `None` for a cut of one shard, and where home holds none for the cut.
    time: Option<Timestamp>,
    /// The owners the read does not touch, held where home had no time for the cut, so that the cut's time is read from every stream of
    /// the database and not from the read's own owners: `None` where home answered, and where the read holds every shard.
    line: Option<Line>,
    /// The committed family mask every part was admitted under (SHARD-v2 R52).
    family: Arc<LineageErasures>,
}

/// The shards a read does not own, pinned and complete through the cut, kept for the time of the version line there.
struct Line {
    heads: Vec<HeadState>,
    _pins: Vec<ReadPin>,
    lease: Option<Arc<dyn RetentionHold>>,
}

impl std::fmt::Debug for PinnedCut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedCut")
            .field("version", &self.version)
            .field("shards", &self.parts.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl PinnedCut {
    /// The cut's system time, the one function every pinned read judges expiry and visibility at (ranked, witness, total): the time
    /// of the version line at the cut (SHARD-v2 ix-interface 2, R36), so two reads at one cut over different owner subsets, before
    /// or after a home resume, get the same time. Home's ledger answers it where it holds the cut; otherwise it is read from durable
    /// state: every stream records the time of each batch it holds ([`SectionSource::cut_time`]), home's one sequencer gave the
    /// line's grants non-decreasing times, and each timed grant is the frame of exactly one stream, so the time of the line at the
    /// cut is the greatest time any stream of the database records at it. [`ShardReads::pin_cut`] holds every stream of the database
    /// for that, not only the read's owners, so it never depends on them. A database of one shard has one stream, which is
    /// the line: that case is today's answer.
    pub async fn time(&self, source: &SectionSource) -> Result<Timestamp> {
        if let Some(time) = self.time {
            return Ok(time);
        }
        let mut time = Timestamp::MIN;
        for head in self.parts.values().map(PinnedShard::head).chain(self.line.iter().flat_map(|line| line.heads.iter())) {
            time = time.max(source.cut_time(head, self.version).await?);
        }
        Ok(time)
    }

    /// Refuses [`rtdb_writer::errors::CUT_RETIRED`] once the cut's lease at home lapsed (SHARD-v2 ix-interface 2): the lease expiring is
    /// a liveness trigger only, and what the cut read may have been trimmed since, so no phase of the read goes on through it.
    /// Every read of a part ([`PinnedShard::index`]) and every phase of a ranked read calls this first.
    pub fn require_held(&self) -> Result<()> {
        if let Some(lease) = self.line.as_ref().and_then(|line| line.lease.as_ref()) {
            lease.require_held()?;
        }
        self.lease.as_ref().map_or(Ok(()), |lease| lease.require_held())
    }

    /// The version every part is complete through and read at.
    pub fn version(&self) -> Version { self.version }

    /// The coarse R103 dependency of the owners selected for this window at the pinned cut.
    /// A stream held only to establish the cut's clock contributes no stamp.
    pub fn owner_edep_max(&self) -> Result<Option<u64>> {
        self.require_held()?;
        Ok(self.parts.values().filter_map(|part| part.head().meta.index().edep_at(self.version)).max())
    }

    /// Join the selected owners at this cut and the masks admitted with their snapshots.
    pub fn erasure_dependency(&self) -> Result<Option<EdepCoverStamp>> {
        self.require_held()?;
        let owners = self.parts.values().filter_map(|part| part.head().meta.index().edep_cover_at(self.version));
        let masks = self.parts.values().flat_map(|part| part.head().snapshot().lineage_erasures().admitted_edep_covers());
        EdepCoverStamp::join_all(owners.chain(masks).chain(self.family.admitted_edep_covers()))
    }

    /// The shards the cut holds, in shard order.
    pub fn shards(&self) -> impl Iterator<Item = ShardId> + '_ { self.parts.keys().copied() }

    /// The cut of a database of one shard: home's single part at `at`, over the state the writer read it from, holding
    /// the writer's retention through `pin` ([`ReadPin`]). It never waits: at N = 1 a version the writer applied is complete. Its
    /// family mask is the one the writer's state reads under, which the unsharded read admission supplies.
    pub fn single(at: Version, head: HeadState, pin: ReadPin) -> Self {
        let family = Arc::clone(head.snapshot().lineage_erasures());
        let part = PinnedShard { shard: ShardId::HOME, version: at, head, reader: None, _pin: pin, lease: None };
        Self { version: at, parts: BTreeMap::from([(ShardId::HOME, part)]), lease: None, time: None, line: None, family }
    }

    /// The committed family mask every part of the cut was admitted under (SHARD-v2 R52): both phases of a two-phase read,
    /// and every owner, read under this one mask.
    pub fn family(&self) -> &Arc<LineageErasures> { &self.family }

    /// The part of `shard`, `None` for a shard the cut does not hold.
    pub fn part(&self, shard: ShardId) -> Option<&PinnedShard> { self.parts.get(&shard) }

    /// Every part, in shard order.
    pub fn parts(&self) -> impl Iterator<Item = &PinnedShard> + '_ { self.parts.values() }
}

enum PinClock<'a> {
    Line,
    Footprint(&'a SectionSource),
}

impl ShardReads {
    /// Opens the pinned cut of `shards` at `at` (SHARD-v2 ix-interface 2): pins each shard's retention at `at`, waits until
    /// every one is complete through it (V5'), and keeps what each published. Refused Busy [`SHARD_INCOMPLETE`] where a shard
    /// is not complete in the readers' patience, or where no writer runs here for it; the pins release then.
    ///
    /// [`SHARD_INCOMPLETE`]: crate::owner::reads::fresh::SHARD_INCOMPLETE
    pub async fn pin_cut(&self, shards: &BTreeSet<ShardId>, at: Version) -> Result<PinnedCut> {
        self.pin_cut_with_clock(shards, at, PinClock::Line).await
    }

    /// Pins only the row footprint and Home, using a line clock from Home or a selected owner.
    pub async fn pin_point_cut(&self, shards: &BTreeSet<ShardId>, at: Version, source: &SectionSource) -> Result<PinnedCut> {
        self.pin_cut_with_clock(shards, at, PinClock::Footprint(source)).await
    }

    async fn pin_cut_with_clock(&self, shards: &BTreeSet<ShardId>, at: Version, clock: PinClock<'_>) -> Result<PinnedCut> {
        self.require_not_retired(at)?;
        // A giver a merge retired runs no writer; its receivers' adopted state holds its history (`retired_history`), so it is no part.
        let readers = self.readable(shards).iter().map(|shard| self.readers.get(shard).cloned().ok_or_else(|| not_running(*shard)))
            .collect::<Result<Vec<ShardReader>>>()?;
        if readers.is_empty() && !shards.is_empty() {
            return Err(Anomaly::from_code(crate::errors::READ_EMPTY, "A cut asked of retired givers alone holds no owner"));
        }
        // Pinned before the wait, so a trim or a flush that runs while the cut waits cannot take what it will read. The owners
        // this process cannot pin in memory (a follower, or a seat on another node) are held by one lease at home, which
        // their seats' trim and the history floor raise read; the lease is dropped, and so released, if the cut is refused.
        let remote: BTreeSet<ShardId> = readers.iter().filter(|reader| reader.is_remote()).map(ShardReader::shard).collect();
        let lease = match readers.iter().find(|reader| reader.is_remote()) {
            Some(reader) => Some(reader.hold_retention(remote.clone(), at).await?),
            None => None,
        };
        let pins = futures::future::try_join_all(readers.iter().map(|reader| reader.pin(at))).await?;
        futures::future::try_join_all(readers.iter().map(|reader| reader.await_complete(at))).await?;
        // A receiver that folded a `Place` at or below the cut and has not yet adopted it does not hold the partials the giver
        // moved: the cut waits, bounded, then refuses retryably (SHARD-v2 R57 §3.1).
        futures::future::try_join_all(readers.iter().map(|reader| reader.await_adopted(at))).await?;
        // A lease that lapsed while the cut waited protects nothing: the cut is refused rather than read.
        if let Some(lease) = &lease {
            lease.require_held()?;
        }
        // Asked once every owner is complete through `at`, when no later grant can fall at or below it: home's time of the line at `at`.
        let mut time = match readers.first() {
            Some(reader) => reader.cut_time(at).await?,
            None => None,
        };
        // Home holds no time for the cut (it resumed since, or the cut is older than its ledger): the time is the greatest every stream of
        // the database records at it, so the streams the read does not own are pinned, awaited and kept too.
        let line = match (time, clock) {
            (None, PinClock::Line) => self.hold_line(shards, at).await?,
            (None, PinClock::Footprint(source)) => {
                for reader in &readers {
                    let head = reader.head().ok_or_else(|| not_running(reader.shard()))?;
                    if let Some((version, batch_time)) = rtdb_fold_persisted::persisted::recorded_batch(&head, source.storage(), at).await?
                        && version == at
                    {
                        time = Some(batch_time);
                        break;
                    }
                }
                if time.is_none() {
                    return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The exact line time is unavailable from the point footprint"));
                }
                None
            }
            (Some(_), _) => None,
        };
        // SHARD-v2 R52: one committed family mask, read at the family's publication boundary once every owner is complete, admits
        // every part, so every phase of the read and every owner hide the same erased versions; no part waits on a resolution.
        let family = self.admit_family().await?;
        let mut parts = BTreeMap::new();
        for (reader, pin) in readers.into_iter().zip(pins) {
            let head = crate::admit_owner(&reader.head().ok_or_else(|| not_running(reader.shard()))?, &family);
            let shard = reader.shard();
            let held = if remote.contains(&shard) { lease.clone() } else { None };
            parts.insert(shard, PinnedShard { shard, version: at, head, reader: Some(reader), _pin: pin, lease: held });
        }
        Ok(PinnedCut { version: at, parts, lease, time, line, family })
    }

    /// Pins every shard of the database but `owned`, waits until each is complete through `at`, and keeps what it published: the other
    /// streams whose recorded times the cut's time is read from. `None` where the read owns every shard.
    async fn hold_line(&self, owned: &BTreeSet<ShardId>, at: Version) -> Result<Option<Line>> {
        let others: Vec<&ShardReader> = self.readers.iter().filter(|(shard, _)| !owned.contains(shard)).map(|(_, reader)| reader).collect();
        if others.is_empty() {
            return Ok(None);
        }
        let remote: BTreeSet<ShardId> = others.iter().filter(|reader| reader.is_remote()).map(|reader| reader.shard()).collect();
        let lease = match others.iter().find(|reader| reader.is_remote()) {
            Some(reader) => Some(reader.hold_retention(remote, at).await?),
            None => None,
        };
        let pins = futures::future::try_join_all(others.iter().map(|reader| reader.pin(at))).await?;
        futures::future::try_join_all(others.iter().map(|reader| reader.await_complete(at))).await?;
        lease.as_ref().map_or(Ok(()), |lease| lease.require_held())?;
        let heads = others.iter().map(|reader| reader.head().ok_or_else(|| not_running(reader.shard()))).collect::<Result<Vec<HeadState>>>()?;
        Ok(Some(Line { heads, _pins: pins, lease }))
    }

    /// The pinned cut over the shards that own cells of `places` at `at` ([`ShardReads::owners_at`]): the shards a read of
    /// those places touches, every owner of a place several shards own (SHARD-v2 R57 §3). No places is home's, as a read with
    /// no places still reads its catalog there. The pinned owners' answers tile each place's cell space ([`crate::tiling`]).
    pub async fn pin_cut_for(&self, places: &BTreeSet<Place>, at: Version) -> Result<PinnedCut> {
        let mut shards = BTreeSet::new();
        for place in places {
            shards.extend(self.placement.owner_shards_at(*place, at.0)?);
        }
        if shards.is_empty() {
            shards.insert(ShardId::HOME);
        }
        let cut = self.pin_cut(&shards, at).await?;
        for place in places {
            cut.require_tiling(&self.placement, *place)?;
        }
        Ok(cut)
    }

    /// The witness's own authenticated cut against the authoritative retention floor and the version line's time at the pinned
    /// `cut` (SHARD-v2 R41): minted below the floor its history is gone, and minted after the line's time at the cut it is not this
    /// line's (the line's time never moves back). Both refuse as an invalid read witness, as the unsharded evaluator refuses it.
    pub(crate) async fn require_witness_cut(
        &self, cut: &PinnedCut, source: &SectionSource, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    ) -> Result<()> {
        use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
        let minted = witness.cut();
        let line = cut.time(source).await?;
        if self.require_not_retired(minted.basis.version()).is_err() || minted.system_time > line {
            return Err(DerivedReadToken::invalid());
        }
        Ok(())
    }

    /// The pinned cut a witness is judged at (SHARD-v2 R41/R43): **one** cut holding the owners of the witness's data places and the
    /// owner of its membership group, at one version and one line time. Its places are every shard that owned them at the witness's
    /// cut or at any version up to `at` ([`ShardPlacement::owners_between`](rtdb_fold_persisted::history::ShardPlacement::owners_between)),
    /// so movement and failover use the same rule; the membership is discovered by [`ShardReads::pin_cut_for_membership`].
    pub async fn pin_cut_for_witness(
        &self, source: &SectionSource, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
        locate: &(dyn Fn(&TableRef, &[u8]) -> Place + Sync), registry: &mut dyn RegistryAdmission, at: Version, report: &ReadReport,
    ) -> Result<PinnedCut> {
        let since = witness.cut().basis.version().min(at);
        let predicate = witness.selection().predicate();
        // A dynamic family can name a place on any owner in the window, independently of any membership group (R86).
        if !predicate.families.is_empty() {
            let mut owners = self.owners_across(since, at)?;
            for membership in witness.footprint().memberships() {
                let place = locate(&membership.section.table, &membership.place);
                owners.extend(self.placement.owners_between(place, since.0, at.0)?);
            }
            return self.pin_cut(&owners, at).await;
        }
        self.pin_cut_for_membership(
            source, &predicate.table.table_ref(), &predicate.places, witness.footprint().membership(), locate, registry, since.0, at, report,
        ).await
    }

    /// Every shard that owned any cell at `since` or at any version up to `at` (R86): the current owners and each giver and
    /// receiver of a `Place` in `(since, at]`. A trail trimmed below `since` is refused `PLACEMENT_TRIMMED`, never judged without it.
    pub fn owners_across(&self, since: Version, at: Version) -> Result<BTreeSet<ShardId>> {
        self.placement.owner_at(rtdb_value::cell::Cell::Home, since.min(at).0)?;
        let mut shards = self.every_shard();
        for change in self.placement.changes(since.min(at).0, at.0) {
            shards.extend(change.from.iter().copied());
            shards.insert(change.to.shard);
        }
        Ok(shards)
    }

    /// The one pinned cut a read of a table's places and a membership group is admitted under (SHARD-v2 R41/R43, ix-placeset): the
    /// request-time route and the witness's route are this function, differing only in `since`, the version the owners of a place are
    /// taken from (the witness's own cut, or the request's frame cut `at` itself).
    ///
    /// - The membership group's owners are pinned first and held while the data owners are discovered: the members the group's
    ///   admitted, erasure-masked signed sections nominate at `at` ([`MembershipRange::members_at`], the one selector typed admission
    ///   uses, over the group's valid window at the cut's line time) are located under the **data** table, so a member that was granted
    ///   after the witness was issued, and had no data then, still has its owner in the cut. The group itself is located under the
    ///   table of its section. An empty data result still holds the membership owner. Only the registry rows `registry` admits
    ///   the reader to nominate a member ([`RegistryAdmission`]): a grant hidden from the reader never opens an owner.
    /// - A selection that names no place and no membership group reads the whole data table, so every owner of it is held. One
    ///   that names a group and no place reads only the members the group admits: the narrowing is the discovery above, so a shard
    ///   owning none of them, and not the group, is never opened.
    /// - The cut is opened once the discovered owners are known, and the discovery cut is dropped only after it: both took their
    ///   line time from the same version line, which is checked equal, never assumed.
    /// - Each registry owner contributes its admitted dependency before opening its section, including when that open refuses.
    #[allow(clippy::too_many_arguments)]
    pub async fn pin_cut_for_membership(
        &self, source: &SectionSource, data: &TableRef, places: &BTreeSet<Vec<u8>>, membership: Option<&MembershipRange>,
        locate: &(dyn Fn(&TableRef, &[u8]) -> Place + Sync), registry: &mut dyn RegistryAdmission, since: u64, at: Version,
        report: &ReadReport,
    ) -> Result<PinnedCut> {
        let since = Version(since);
        let owners_of = |table: &TableRef, name: &[u8]| self.placement.owners_between(locate(table, name), since.min(at).0, at.0);
        let mut shards = BTreeSet::new();
        // Only a selector with neither explicit places nor a membership group reads the whole data table. An indexed selector
        // under registry scope reads the members its group admits at the cut, so discovery below opens exactly their owners
        // and the group's, and none else, the empty member set included (ix-placeset a88ca2c04f).
        if places.is_empty() && membership.is_none() {
            shards.extend(self.every_shard());
        }
        for name in places {
            shards.extend(owners_of(data, name)?);
        }
        let Some(membership) = membership else {
            if shards.is_empty() {
                shards.insert(ShardId::HOME);
            }
            return self.pin_cut(&shards, at).await;
        };
        let group = owners_of(&membership.section.table, &membership.place)?;
        let discovery = self.pin_cut(&group, at).await?;
        let time = discovery.time(source).await?;
        for part in discovery.parts() {
            let register = part.head().meta.index().edep_at(part.version());
            let mask = part.head().snapshot().lineage_erasures().admitted_edep();
            report.observe_registry_owner(part.shard().0, register.max(mask).unwrap_or_default());
            let owner = part.head().meta.index().edep_cover_at(part.version());
            let masks = part.head().snapshot().lineage_erasures().admitted_edep_covers();
            let cover = EdepCoverStamp::join_all(owner.into_iter().chain(masks).chain(discovery.family().admitted_edep_covers()))?;
            report.observe_registry_cover(part.shard().0, cover.as_ref())?;
            let sections = part.index(source, &membership.section, &membership.range).await?;
            let read = sections.read();
            let rows: BTreeSet<Vec<u8>> = membership.registry_keys_at(&read, time).collect();
            let admitted = registry.admitted(part, discovery.family(), &membership.section.table, rows).await?;
            let visible = read.with_admitted_versions(admitted.as_ref());
            for member in membership.members_at(&visible, time) {
                shards.extend(owners_of(data, &member)?);
            }
        }
        shards.extend(group);
        let cut = self.pin_cut(&shards, at).await?;
        if time != cut.time(source).await? {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The membership group and the data owners were pinned at different line times"));
        }
        drop(discovery);
        Ok(cut)
    }
}

impl PinnedCut {
    /// Checks, for a read of `place` under this pinned cut, that the cells every pinned owner answers for tile the place's cell
    /// space as `owners_at(place, cut)` gives it by the reader's map `reader` (SHARD-v2 R57 §4): what a ranked read and a pinned
    /// read check before they conjoin or sum the owners' answers. A place of home (no cell space) is whole.
    ///
    /// Each owner names its cells by the placement map its own pinned head holds, at the cut's version, and that answer is judged
    /// against the reader's map at the same version: never substituted by it. An owner whose head has not folded every `Place` the
    /// reader's map holds at or below the cut cannot name its cells at the cut (a giver that has not folded a `Place` still names
    /// the cells it gave, and still holds a partial it may have handed), so the read refuses [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE),
    /// retryably, rather than sum an answer the cut does not hold. An owner whose map stands above the cut answers from its trail.
    pub(crate) fn require_tiling(&self, reader: &ShardPlacement, place: Place) -> Result<()> {
        let Some(window) = place.cells() else { return Ok(()) };
        let at = self.version();
        let answers = self.parts().map(|part| Answer::at_cut(reader, part.head().meta.shard_placement(), part.shard(), at))
            .collect::<Result<Vec<_>>>()?;
        require_tiling(reader, at, &window, &answers)
    }
}
