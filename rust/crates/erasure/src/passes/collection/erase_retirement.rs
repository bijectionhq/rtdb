#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_retirement_w50_step;

use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_domain::erase_retirement::EnabledRetirement;
use rtdb_erase_ledger::{
    closed_units, erase_ledger::{self, Entry}, purge_archive::ArchivedPurge,
    retirement::{self, EligibleRetirement, Retirement}, settled::{self, Joined, ReadRoots, Review, Settled, Step},
};
use rtdb_fold_core::erasure::ErasedSubjects;
use rtdb_reclaim_ledger::deadline::Observation;
use rtdb_lineage::Birth;
use rtdb_unit_store::lineage::{Ancestry, fence_forks};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::Result;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

use super::{Collected, CollectionRecords, Reclamation};
use crate::passes::erasure::ErasureIncident;
use crate::settlement::ErasureRecords;
use rtdb_gc::{retirement_members::{Closing, closing, shared}, retirement_review_step::{self as review_step, Told}};

use erase_retirement_w50_step::Progress;

struct ReviewedSources {
    scope: Vec<Uuid>,
    images: BTreeMap<u64, BTreeSet<Uuid>>,
    review: Review,
}

/// What the next erase in the order waits for.
#[derive(Clone, Copy, Debug)]
enum HeldBy {
    /// Its purge receipt is not archived or does not cover the entry, or a review after it does not pass.
    Receipt,
    /// It was recorded for another recovery region.
    RecoveryRegion,
    /// An erase that it resolves, or that it is a part of, is not retired.
    NamedErase,
    /// A job or a member of the family that the receipt counts has changed since.
    Sources,
    /// A window of the policy is not over.
    Window,
    /// A fork or another relative is neither fenced nor disposed.
    Family,
    /// A database of the family stores an image, a page or an upload that the erase covers.
    Images,
    /// The runs of closed units do not hold its units yet, or could not be read. Without its entry only they know them.
    ClosedUnits,
}

/// The databases of `scope` that the settlement of `receipt` does not count.
fn late_members(receipt: &ArchivedPurge, scope: &[Uuid]) -> Vec<Uuid> {
    let counted = receipt.evidence.durable_settlement.as_ref();
    scope.iter().copied().filter(|database| {
        review_step::is_late(counted.map(|counted| counted.members.contains_key(&DatabaseId::from_uuid(*database))))
    }).collect()
}

impl Reclamation<'_> {
    /// Raises through which erase the ledger of `issuer` is settled ([`settled`]). Where the policy lets the ledger forget, it
    /// retires those erases too, and tells the metrics of the first one that has to wait.
    ///
    /// Without that policy no answer depends on the record: an erase that does not settle stays in memory whole. So a review
    /// that fails is told and holds no collection up, and one that waits is asked for again by the timer of its archive.
    pub(super) async fn retire_erases(&self, issuer: Uuid) -> Result<Collected> {
        let mut held = None;
        let Some(enabled) = self.storage.retirement_windows() else {
            if let Err(error) = self.review_in_order(issuer, None, &mut held).await {
                tracing::warn!(%issuer, ?held, code = error.code.name, "The review of a settled erase failed, and its ledger stays in memory whole");
            }
            return Ok(Collected::default());
        };
        let retired = self.review_in_order(issuer, Some(enabled), &mut held).await;
        self.report_review(issuer, review_step::telling(held, retired.is_ok())).await;
        retired
    }

    async fn report_review(&self, issuer: Uuid, outcome: Told<(u64, HeldBy)>) {
        match outcome {
            Told::Waits((position, by)) => self.retirement_waits(issuer, position, by).await,
            Told::Settled => self.storage.pending_retirements().settled(issuer),
            Told::Nothing => {}
        }
    }

    async fn retirement_waits(&self, issuer: Uuid, position: u64, by: HeldBy) {
        let Some(enabled) = self.storage.retirement_windows() else { return };
        match erase_ledger::entry(self.storage.store().as_ref(), self.storage.domain_name(), issuer, position).await {
            Ok(entry) => {
                if self.storage.pending_retirements().waits(issuer, position, retirement::due(enabled.windows(), &entry)) {
                    tracing::warn!(%issuer, position, held_by = ?by, "An erase stays in its ledger a day after it should have been retired");
                }
            }
            Err(error) => tracing::warn!(%issuer, position, held_by = ?by, code = error.code.name,
                "The ledger entry of an erase that waits for its retirement could not be read"),
        }
    }

    /// Judges each database of `scope` that `receipt` does not count, and adds it to those of `images` whose images the review
    /// reads: beside an erase whose passes prove its birth, or beside the erase itself. `scope` was read before.
    async fn join_reviewed(
        &self, receipt: &ArchivedPurge, issuer: Uuid, position: u64, scope: &[Uuid], images: &mut BTreeMap<u64, BTreeSet<Uuid>>,
    ) -> Result<Vec<Joined>> {
        let late = late_members(receipt, scope);
        if late.is_empty() { return Ok(Vec::new()); }
        let proven = self.proven_births(issuer, scope, &late, images.keys().copied().collect()).await?;
        let disposals = CollectionRecords::new(self.storage.store().as_ref());
        let mut joined = Vec::with_capacity(late.len());
        for database in late {
            let at = proven.get(&database).copied();
            joined.push(Joined { ended: disposals.disposal_settled(database).await?.is_some(), proven: at.is_some() });
            images.entry(review_step::read_beside(at, position)).or_default().insert(database);
        }
        Ok(joined)
    }

    /// The first of `erases` whose passes prove the birth of each of the `late` databases that any of them proves.
    async fn proven_births(&self, issuer: Uuid, scope: &[Uuid], late: &[Uuid], erases: Vec<u64>) -> Result<BTreeMap<Uuid, u64>> {
        let store = self.storage.store().as_ref();
        let records = crate::progress::EraseProgressRecords::new(store, self.storage.domain_name());
        let mut proven = BTreeMap::new();
        for at in erases {
            let evidence = records.evidence(issuer, at).await?;
            let joins = crate::passes::erasure::walks::Joins::unwalked(store, scope, &evidence).await?;
            for database in late {
                if review_step::is_proven(joins.clean.contains(database), evidence.walks.contains_key(database)) {
                    proven.entry(*database).or_insert(at);
                }
            }
        }
        Ok(proven)
    }

    /// Reviews the erases of `issuer` in their order, up to the first that waits. The readings and their order are those of
    /// [`Review`], for the record of the settled erases as for the retirement, which `enabled` asks for and which needs more:
    /// the windows of its policy, the named erases retired, and no new fork below the erase.
    async fn review_in_order(
        &self, issuer: Uuid, enabled: Option<EnabledRetirement>, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Collected> {
        let Some(archive) = self.storage.purge_archive() else { return Ok(Collected::default()) };
        let mut result = Collected::default();
        let (mut previous, positions) = self.review_prefix(issuer, enabled, &mut result).await?;
        let collector = crate::Collector::over(self.storage, self.time.clone());
        // Exact invitations review later cuts independently of this ordered prefix.
        for position in positions {
            *held = Some((position, HeldBy::Receipt));
            let progress = self.review_archived(&archive, &collector, issuer, position, enabled, previous, held).await?;
            let next = erase_retirement_w50_step::prefix(previous, progress);
            result.pending += usize::from(next.pending);
            result.deleted += usize::from(next.deleted);
            if !next.advance { break; }
            previous = next.previous;
            *held = None;
        }
        Ok(result)
    }

    async fn review_prefix(
        &self, issuer: Uuid, enabled: Option<EnabledRetirement>, result: &mut Collected,
    ) -> Result<(Option<Retirement>, Vec<u64>)> {
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let previous = retirement::frontier(store, domain, issuer).await?;
        if let Some(record) = previous.filter(|_| enabled.is_some()) {
            self.remove_passed(issuer, record, result).await?;
        }
        let positions = self.remaining_positions(issuer, enabled).await?;
        Ok((previous, positions))
    }

    async fn remove_passed(&self, issuer: Uuid, record: Retirement, result: &mut Collected) -> Result<()> {
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let objects = self.storage.object_retirement();
        let stored = erase_ledger::stored_positions(store, domain, issuer).await?;
        let passed = review_step::passed_entries(&stored, Some(record.through));
        for position in stored.into_iter().take(passed) {
            retirement::remove(store, objects, domain, issuer, position).await?;
            result.deleted += 1;
        }
        Ok(())
    }

    async fn remaining_positions(&self, issuer: Uuid, enabled: Option<EnabledRetirement>) -> Result<Vec<u64>> {
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let (mut positions, _) = self.storage.purge_positions(issuer).await?;
        if enabled.is_none() && let Some(standing) = settled::frontier(store, domain, issuer).await? {
            positions.retain(|position| !review_step::is_passed(*position, Some(standing.through)));
        }
        Ok(positions)
    }

    async fn review_archived(
        &self, archive: &rtdb_erase_ledger::purge_archive::PurgeArchive<'_>, collector: &crate::Collector,
        issuer: Uuid, position: u64, enabled: Option<EnabledRetirement>, previous: Option<Retirement>, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Progress<Retirement>> {
        let archived = archive.read(issuer, position).await?;
        if let Some(receipt) = &archived && !collector.settle_archived(receipt, 0).await? {
            return Ok(Progress::Pending);
        }
        self.review_position(collector, issuer, position, archived, enabled, previous, held).await
    }

    async fn review_position(
        &self, collector: &crate::Collector, issuer: Uuid, position: u64, archived: Option<ArchivedPurge>,
        enabled: Option<EnabledRetirement>, previous: Option<Retirement>, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Progress<Retirement>> {
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
        if !self.entry_ready(&entry, position, enabled, held).await? { return Ok(Progress::Pending); }
        let now = self.time.observe().await?;
        *held = Some((position, HeldBy::Receipt));
        let Some((receipt, review)) = Self::covered_receipt(issuer, position, &entry, &subjects, archived.as_ref()) else {
            return Ok(Progress::Pending);
        };
        let records = ErasureRecords::new(store, domain, issuer, self.storage.masking_marks());
        let Some(sources) = self.review_sources(&records, receipt, issuer, position, &entry, now, review, held).await?
            else { return Ok(Progress::Pending) };
        self.review_window(collector, &records, issuer, position, &entry, &subjects, archived.as_ref(), enabled, now,
            previous, sources, held).await
    }

    fn covered_receipt<'a>(
        issuer: Uuid, position: u64, entry: &Entry, subjects: &ErasedSubjects, archived: Option<&'a ArchivedPurge>,
    ) -> Option<(&'a ArchivedPurge, Review)> {
        let receipt = archived?;
        let covered = retirement::is_covered(issuer, position, entry, subjects, receipt);
        Some((receipt, Review::of(position, entry.number).passed(Step::Receipt, covered)?))
    }

    async fn entry_ready(
        &self, entry: &Entry, position: u64, enabled: Option<EnabledRetirement>, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<bool> {
        let store = self.storage.store().as_ref();
        *held = Some((position, HeldBy::RecoveryRegion));
        if entry.recovery_bucket.as_deref() != store.recovery_bucket() { return Ok(false); }
        if enabled.is_some() {
            *held = Some((position, HeldBy::NamedErase));
            return self.ancestors_retired(entry).await;
        }
        Ok(true)
    }

    async fn ancestors_retired(&self, entry: &Entry) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        for &(ancestor, erase) in entry.resolves.iter().chain(&entry.part_of) {
            if retirement::at(store, domain, Uuid::from_bytes(ancestor), erase).await?.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn review_sources(
        &self, records: &ErasureRecords<'_>, receipt: &ArchivedPurge, issuer: Uuid, position: u64,
        entry: &Entry, now: Observation, review: Review, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Option<ReviewedSources>> {
        let scope = crate::passes::erasure::erase_scope(self.storage, issuer).await?;
        *held = Some((position, HeldBy::Sources));
        let Some(mut images) = records.sources_current(receipt, entry, now.lower().0).await? else { return Ok(None) };
        let joined = self.join_reviewed(receipt, issuer, position, &scope, &mut images).await?;
        let Some(review) = review.passed(Step::Sources, settled::all_answered(&joined)) else {
            *held = Some((position, HeldBy::Family));
            return Ok(None);
        };
        Ok(Some(ReviewedSources { scope, images, review }))
    }

    async fn review_window(
        &self, collector: &crate::Collector, records: &ErasureRecords<'_>, issuer: Uuid, position: u64,
        entry: &Entry, subjects: &ErasedSubjects, archived: Option<&ArchivedPurge>, enabled: Option<EnabledRetirement>,
        now: Observation, previous: Option<Retirement>, sources: ReviewedSources, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Progress<Retirement>> {
        let retiring = if let Some(enabled) = enabled {
            *held = Some((position, HeldBy::Window));
            let Some(eligible) = retirement::retire_through(issuer, position, entry, subjects, archived, enabled, rtdb_domain::lapse::WitnessedLower::from_persisted_widened(now.lower()), previous)
                else { return Ok(Progress::Pending) };
            Some(eligible)
        } else { None };
        self.review_family_images(collector, records, issuer, position, entry, subjects, now, sources, retiring, held).await
    }

    async fn review_family_images(
        &self, collector: &crate::Collector, records: &ErasureRecords<'_>, issuer: Uuid, position: u64,
        entry: &Entry, subjects: &ErasedSubjects, now: Observation, sources: ReviewedSources,
        retiring: Option<EligibleRetirement>, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Progress<Retirement>> {
        let ReviewedSources { scope, images, review } = sources;
        if !self.prepare_images(issuer, position, retiring.is_some(), &scope, &images, held).await? { return Ok(Progress::Pending); }
        *held = Some((position, HeldBy::Images));
        let Some(family) = self.read_family(collector, records, issuer, position, entry, now, &scope, images).await?
            else { return Ok(Progress::Pending) };
        let Some(review) = review.passed(Step::Images, true) else { return Ok(Progress::OutOfOrder) };
        *held = Some((position, HeldBy::Family));
        let named = subjects.versions.values().any(|rows| !rows.is_empty());
        self.settle_family(issuer, position, entry, &scope, review, family, retiring, named, held).await
    }

    async fn prepare_images(
        &self, issuer: Uuid, position: u64, retiring: bool, scope: &[Uuid],
        images: &BTreeMap<u64, BTreeSet<Uuid>>, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<bool> {
        if retiring {
            *held = Some((position, HeldBy::Family));
            self.fence_family(issuer, position, scope).await
        } else {
            *held = Some((position, HeldBy::Images));
            self.accounted_images(scope, images).await
        }
    }

    // A racing birth either acquired permanent custody before its parent's CAS or inherited the new floor.
    async fn fence_family(&self, issuer: Uuid, position: u64, scope: &[Uuid]) -> Result<bool> {
        let origins = self.loss_origins(issuer, position).await?;
        for &parent in scope {
            if !self.fence_parent(parent, &origins).await? { return Ok(false); }
        }
        Ok(true)
    }

    async fn loss_origins(&self, issuer: Uuid, position: u64) -> Result<BTreeMap<Uuid, u64>> {
        let store = self.storage.store().as_ref();
        let mut origins = BTreeMap::from([(issuer, position)]);
        let mut losses = Ancestry::of(store, issuer);
        while let Some(inherited) = losses.parent().await? {
            if inherited.birth.birth != Birth::DeclaredLoss { break; }
            origins.insert(inherited.birth.database, shared(inherited.through, position));
        }
        Ok(origins)
    }

    async fn fence_parent(&self, parent: Uuid, origins: &BTreeMap<Uuid, u64>) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let through = self.shared_floor(parent, origins).await?;
        let ended = through.is_none() && collection.disposal_settled(parent).await?.is_some();
        match closing(through, ended) {
            Closing::Fence(floor) => fence_forks(store, parent, floor).await?,
            Closing::Gone => {}
            Closing::Waits => return Ok(false),
        }
        Ok(true)
    }

    async fn shared_floor(&self, parent: Uuid, origins: &BTreeMap<Uuid, u64>) -> Result<Option<u64>> {
        let store = self.storage.store().as_ref();
        // A fork off a loss predecessor shares only the prefix up to both cuts.
        let mut through = origins.get(&parent).copied();
        let mut ancestry = Ancestry::of(store, parent);
        while through.is_none() {
            let Some(inherited) = ancestry.parent().await? else { break };
            through = origins.get(&inherited.birth.database).map(|cut| shared(inherited.through, *cut));
        }
        Ok(through)
    }

    // Without a fence each relative must have its images read or be gone.
    async fn accounted_images(&self, scope: &[Uuid], images: &BTreeMap<u64, BTreeSet<Uuid>>) -> Result<bool> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        for &member in scope {
            if !images.values().any(|members| members.contains(&member)) && collection.disposal_settled(member).await?.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn read_family(
        &self, collector: &crate::Collector, records: &ErasureRecords<'_>, issuer: Uuid, position: u64,
        entry: &Entry, now: Observation, scope: &[Uuid], images: BTreeMap<u64, BTreeSet<Uuid>>,
    ) -> Result<Option<Vec<ReadRoots>>> {
        let fenced: BTreeSet<_> = scope.iter().copied().collect();
        let mut family = Vec::new();
        for (at, members) in images {
            if !self.read_source_members(collector, records, issuer, position, at, entry, now, members, &fenced, &mut family).await? {
                return Ok(None);
            }
        }
        self.mark_unread(scope, &mut family).await?;
        Ok(Some(family))
    }

    async fn read_source_members(
        &self, collector: &crate::Collector, records: &ErasureRecords<'_>, issuer: Uuid, position: u64, at: u64,
        entry: &Entry, now: Observation, members: BTreeSet<Uuid>, fenced: &BTreeSet<Uuid>, family: &mut Vec<ReadRoots>,
    ) -> Result<bool> {
        let borrowed;
        let units = if at == position {
            &entry.units
        } else {
            let Some(source) = records.committed(at).await? else { return Ok(false) };
            borrowed = source;
            &borrowed.entry().units
        };
        self.read_members(collector, issuer, at, now, units, members, fenced, family).await
    }

    async fn mark_unread(&self, scope: &[Uuid], family: &mut Vec<ReadRoots>) -> Result<()> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        for &member in scope {
            if !family.iter().any(|read| read.database() == member) && collection.disposal_settled(member).await?.is_none() {
                family.push(ReadRoots::unread(member));
            }
        }
        Ok(())
    }

    // Read staging before the live inventory, even after an archive review of the same name.
    async fn read_members(
        &self, collector: &crate::Collector, issuer: Uuid, at: u64, now: Observation, units: &[[u8; 32]],
        members: BTreeSet<Uuid>, fenced: &BTreeSet<Uuid>, family: &mut Vec<ReadRoots>,
    ) -> Result<bool> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        for member in members {
            if !fenced.contains(&member) && collection.disposal_settled(member).await?.is_none() { return Ok(false); }
            let Ok(kept) = collector.images_through(member, issuer, at, now, units).await? else { return Ok(false) };
            family.extend(kept.read);
        }
        Ok(true)
    }

    async fn settle_family(
        &self, issuer: Uuid, position: u64, entry: &Entry, scope: &[Uuid], review: Review, family: Vec<ReadRoots>,
        retiring: Option<EligibleRetirement>, named: bool, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Progress<Retirement>> {
        let joins = crate::passes::erasure::walks::Joins::since(self.storage, issuer, position, scope).await?;
        let reads = settled::second_reading(&joins.answers_for(), erase_retirement_w50_step::reviews_named_departure(retiring.is_some(), named));
        let Some(review) = review.passed(Step::Family, reads) else { return Ok(Progress::Pending) };
        self.raise_and_close(issuer, position, entry, review, family, retiring, held).await
    }

    async fn raise_and_close(
        &self, issuer: Uuid, position: u64, entry: &Entry, review: Review, family: Vec<ReadRoots>,
        retiring: Option<EligibleRetirement>, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Progress<Retirement>> {
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let (marks, marking) = self.storage.issuer_marks(issuer).await?;
        let standing = settled::raise(store, marking.as_ref(), domain, issuer, review, family).await?;
        let Some(standing) = standing.filter(|standing| erase_retirement_w50_step::covers_position(standing.through, position)) else { return Ok(Progress::Pending) };
        marks.publish().await?;
        let mut closed = closed_units::close(store, &marks, &marking, domain, issuer, standing, retiring.is_some()).await;
        if erase_retirement_w50_step::check_unit_survival(closed.is_ok(), retiring.is_some()) {
            let leaving = Settled { through: position, entries: entry.number };
            closed = closed_units::outlives(store, &marks, &marking, domain, issuer, leaving, &entry.units).await;
        }
        self.finish_retirement(issuer, position, retiring, closed, held).await
    }

    async fn finish_retirement(
        &self, issuer: Uuid, position: u64, retiring: Option<EligibleRetirement>, closed: Result<()>, held: &mut Option<(u64, HeldBy)>,
    ) -> Result<Progress<Retirement>> {
        self.report_short_units(issuer, &closed);
        let Some(eligible) = retiring else {
            if let Err(error) = closed {
                tracing::warn!(%issuer, position, code = error.code.name, "The units of the settled erases were not written into a run");
            }
            return Ok(Progress::Recorded);
        };
        *held = Some((position, HeldBy::ClosedUnits));
        closed?;
        self.publish_retirement(issuer, position, eligible).await
    }

    fn report_short_units(&self, issuer: Uuid, closed: &Result<()>) {
        if let Err(error) = closed && error.code == rtdb_erase_ledger::errors::CLOSED_UNITS_SHORT {
            ErasureIncident::ClosedUnitsShort { issuer, refusal: error.to_string() }.raise(self.storage.incidents());
        }
    }

    async fn publish_retirement(&self, issuer: Uuid, position: u64, eligible: EligibleRetirement) -> Result<Progress<Retirement>> {
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let objects = self.storage.object_retirement();
        let record = retirement::publish(store, domain, eligible).await?;
        retirement::remove(store, objects, domain, issuer, position).await?;
        Ok(Progress::Retired(record))
    }
}
