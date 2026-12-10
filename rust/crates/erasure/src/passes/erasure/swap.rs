use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::catalog::proto::publication;
use rtdb_fold_persisted::catalog::CatalogTrie;
use rtdb_fold_persisted::catalog::NoSuccessors;
use crate::footprint::{PageKind, Reach, Site, footprint};
use rtdb_blob::{key::ObjectKey, error::SUCCESSOR_MOVED};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_unit_store::page_view::PageView;
use rtdb_unit_store::keyrings::{L_KEY, LeafPuncture, NonEmptySuccessors, ObjectChange, ObjectErasure, PageSuccessor, PublicationKeys, Successor};
use {rtdb_value::{error::{Anomaly, ConflictKind, Kind, Result}, id::TableRef, timestamp::Timestamp, value::Value}, rtdb_keys::names::KeyringId, rtdb_keys::names::UnitSeal};
use rtdb_log::KeeperTime;
use uuid::Uuid;

use super::{
    EraseOutcome, data_object, follows, sealed_object,
    audit::{ContentAudit, Read},
    patch::{FileView, Patcher, WrittenPatch},
    plan::{ErasePlan, Erased, Member, RootPages, in_subtree},
};
use crate::ErasureStorage;
use crate::progress::{EraseProgress, EraseProgressRecords};

/// How many times a pass rebuilds an erase whose keyring swap another erase's successor refused, before it leaves the
/// erase to its next pass.
pub(super) const MOVED_REBUILDS: usize = 3;

/// One publication's patches and replacement metadata, written and its keyring published: the only source of a
/// [`Successor`] naming one, so a keyring swap that punctures what a patch replaces cannot be built before it is durable.
struct PublishedPatches {
    scope: [u8; 16],
    erase_position: u64,
}

impl PublishedPatches {
    async fn publish(keys: &PublicationKeys, scope: Uuid, erase_position: u64) -> Result<Self> {
        keys.publish().await?;
        Ok(Self { scope: *scope.as_bytes(), erase_position })
    }

    fn successor(&self, patch: &ObjectKey, page: u32) -> Successor {
        Successor { patch: patch.as_str().to_owned(), page, scope: self.scope, segment: self.erase_position }
    }
}

/// Where a pass records the keyrings an erase is about to puncture, before it swaps any of them.
pub(super) struct PunctureIntent<'a> {
    /// The erase job's marking store and its keyring, published here so the records stand even if the swap fails.
    pub(super) marking: &'a UnitStore,
    pub(super) marks: &'a PublicationKeys,
    pub(super) domain: &'a str,
    pub(super) issuer: Uuid,
    pub(super) position: u64,
}

impl PunctureIntent<'_> {
    /// Records each of `rings` as a keyring the erase punctures, and publishes the records. The serving region takes
    /// a keyring swap before the recovery region does, so a swap that fails between them leaves a puncture the next
    /// pass finds already made and does not make again; the record is how the erase still knows to follow that
    /// keyring into the recovery region.
    async fn record(&self, rings: impl Iterator<Item = KeyringId>) -> Result<()> {
        let progress = EraseProgressRecords::new(self.marking, self.domain);
        let mut recorded = false;
        for ring in rings {
            progress.write(self.issuer, self.position, &EraseProgress::Keyring { lineage: ring.lineage.0, keyring: ring.keyring }).await?;
            recorded = true;
        }
        if recorded {
            self.marks.publish().await?;
        }
        Ok(())
    }
}

pub(super) struct EraseSwap<'a> {
    storage: &'a ErasureStorage,
    time: &'a KeeperTime,
}

impl<'a> EraseSwap<'a> {
    pub(super) fn over(storage: &'a ErasureStorage, time: &'a KeeperTime) -> Self {
        Self { storage, time }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn rebuild(
        &self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, writer_epoch: u64, members: &[Member], covered: &BTreeMap<Uuid, u64>,
        erase_by: Timestamp, content: &mut ContentAudit<'_>, intent: &PunctureIntent<'_>,
    ) -> Result<EraseOutcome> {
        let mut rebuilds = 0;
        Ok(loop {
            match self.erase(erased, family, writer_epoch, members, covered, erase_by, content, intent).await {
                Err(moved) if moved.is(&Kind::Conflict(ConflictKind::SuccessorMoved)) && rebuilds < MOVED_REBUILDS => rebuilds += 1,
                done => break done?,
            }
        })
    }

    /// One erase of `issuer`'s, admitted at `subjects.t_e`, across the issuer and every descendant of it in `members`
    /// whose newest root `covered` does not already reach.
    ///
    /// Each file a member reads is patched as that member reads it, once a pass, and each page leaf it reads, a page of
    /// the file as stored or the patch page an earlier erase put in its place, is re-encoded once a pass. A file a
    /// database already reads through a patch, which a pass after a failed or unfinished audit reaches again, is read
    /// first by `content`, and left as it is only where it was read whole and holds none and no derived file it carries
    /// was planned before the erase.
    #[allow(clippy::too_many_arguments)]
    async fn erase(
        &self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, _writer_epoch: u64, members: &[Member], covered: &BTreeMap<Uuid, u64>,
        erase_by: Timestamp, content: &mut ContentAudit<'_>, intent: &PunctureIntent<'_>,
    ) -> Result<EraseOutcome> {
        let plan = ErasePlan::over(&self.storage);
        let patcher = Patcher::over(&self.storage);
        let (issuer, subjects) = (erased.issuer, erased.subjects);
        let subtree: BTreeSet<Uuid> = members.iter().filter(|member| in_subtree(family, member)).map(|member| member.database).collect();
        let due: Vec<&Member> = members.iter()
            .filter(|member| subtree.contains(&member.database))
            .filter(|member| covered.get(&member.database).is_none_or(|through| *through < member.through))
            .collect();
        let mut outcome = EraseOutcome { reached: due.iter().map(|member| member.database).collect(), ..EraseOutcome::default() };
        if due.is_empty() { return Ok(outcome); }
        let reading: Vec<&Member> = members.iter().filter(|member| subtree.contains(&member.database)).collect();
        let tables = erased.tables(&plan, &reading).await?;
        let routers = super::plan::retired_router_sections(subjects);
        let outside = plan.outside_reach(issuer, members, &subtree, &tables).await?;
        // Each keyring's edits, applied in one compare-and-swap per keyring once every patch is written.
        let mut by_ring: BTreeMap<KeyringId, Vec<ObjectErasure>> = BTreeMap::new();
        let mut edits: BTreeMap<ObjectKey, ObjectErasure> = BTreeMap::new();
        let mut leaves: BTreeMap<(ObjectKey, u32), (Vec<Value>, [u8; 32])> = BTreeMap::new();
        let mut seen: BTreeSet<ObjectKey> = BTreeSet::new();
        let uploads = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(self.storage.store()), issuer, erased.position);
        self.erase_sketch_pages(erased, &reading, &outside, &mut by_ring, &mut outcome).await?;
        let carried = self.carried(&reading, &tables).await?;
        for member in due {
            let lineage = member.catalog.head_image()?.map(|meta| meta.lineage_id())
                .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "A root records no fold metadata"))?;
            let keys = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units().keys()), lineage));
            let sealing = self.storage.units().sealing(Arc::clone(&keys), uploads.clone());
            let seed = self.storage.lineage_keys(member.keys).await?.stats_seed();
            let follows = follows(member.keys, &member.chain);
            let mut written: Vec<WrittenPatch> = Vec::new();
            for catalog in &plan.retained_catalogs(member).await? {
                for table in &tables {
                    let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { continue };
                    let tries = catalog.tries(table).await?;
                    let mut published = BTreeSet::new();
                    for descriptor in catalog.with_successors(Arc::new(NoSuccessors)).tries(table).await?.descriptors() {
                        published.extend(data_object(descriptor, self.storage.incidents())?.map(|(key, _, _)| key));
                    }
                    let index = RootPages {
                        catalog, units: self.storage.units(), buffers: self.storage.unshared_buffers(self.storage.options().buffer_bytes),
                        memory: Arc::clone(&self.storage.options().memory),
                        closed_units: erased.closed_units,
                    };
                    for descriptor in tries.descriptors() {
                        let Some((original, seal, pages)) = data_object(descriptor, self.storage.incidents())? else { continue };
                        let trie = CatalogTrie::published(descriptor)?;
                        let (view, metadata) = (trie.data_key(&slug)?, trie.metadata_key(&slug)?);
                        let routed = descriptor.sections.iter().any(|held| super::plan::retired_router_section(held, &routers));
                        if seen.contains(&metadata) || (!routed && seen.contains(&view)) { continue; }
                        let artefacts = carried.get(&(view.clone(), metadata.clone())).cloned().unwrap_or_else(|| descriptor.artefacts.clone());
                        let descriptor = &publication::File { artefacts, ..descriptor.as_ref().clone() };
                        let reached = footprint(&Site::File { table, file: descriptor }, subjects, &index).await?;
                        if reached.is_empty() && !routed { continue; }
                        seen.extend([view.clone(), metadata.clone()]);
                        if !routed && erased.held(descriptor, &reached)?.is_empty() {
                            let skip = if published.contains(&view) {
                                content.file_clean(table, &slug, descriptor).await?
                            } else {
                                content.data_file(table, &slug, descriptor).await? == Read::Clean
                            };
                            if skip { continue; }
                        }
                        let header = self.storage.units().header_of(&original).await?;
                        let reached_pages: BTreeSet<u32> = match reached.iter().find(|object| object.kind == PageKind::Data).map(|object| &object.reach) {
                            Some(Reach::Pages(pages)) => pages.clone(),
                            Some(Reach::Whole) => (0..header.page_count()).collect(),
                            Some(Reach::Untouched) | None => BTreeSet::new(),
                        };
                        let overlay = PageView::parse(&view)?.map(|view| view.pages().clone()).unwrap_or_default();
                        let lost: BTreeSet<u32> = self.storage.units().keys().lost_pages(&original, seal, pages).await?.into_iter()
                            .filter(|page| reached_pages.contains(page) && !overlay.contains_key(page)).collect();
                        if !lost.is_empty() {
                            outcome.lost.insert(original, lost);
                            continue;
                        }
                        let site = FileView {
                            descriptor, trie: &trie, view: &view, metadata: &metadata, original: &original, seal, header: &header,
                            overlay: &overlay, reached: &reached_pages, table, seed, follows: &follows,
                        };
                        written.push(patcher.patch_file(&site, subjects, sealing.as_ref(), (issuer, erased.position), &mut leaves).await?);
                    }
                }
            }
            if written.is_empty() {
                keys.publish().await?;
                continue;
            }
            let published = PublishedPatches::publish(&keys, issuer, erased.position).await?;
            for patch in written {
                for leaf in patch.pages {
                    let puncture = (!outside.contains(&leaf.object)).then(|| LeafPuncture::page(leaf.page));
                    let successor = PageSuccessor { page: leaf.page, successor: published.successor(&leaf.patch, leaf.patch_page), over: leaf.over };
                    add_edit(&mut edits, leaf.object, leaf.seal, ObjectChange::Successors { successors: NonEmptySuccessors::one(successor), puncture });
                }
                let whole = |object: &ObjectKey| (!outside.contains(object)).then_some(LeafPuncture::Whole);
                let (metadata, metadata_seal, over) = patch.metadata;
                let puncture = whole(&metadata);
                let successor = PageSuccessor { page: 0, successor: published.successor(&patch.record, 0), over };
                add_edit(&mut edits, metadata, metadata_seal, ObjectChange::Successors { successors: NonEmptySuccessors::one(successor), puncture });
                for (object, seal) in patch.derived {
                    if let Some(puncture) = whole(&object) {
                        add_edit(&mut edits, object, seal, ObjectChange::Puncture(puncture));
                    }
                }
                outcome.patched += 1;
                outcome.index_sections += patch.sections;
            }
        }
        for edit in edits.into_values() {
            outcome.punctured += usize::from(edit.punctures());
            by_ring.entry(edit.seal.ring()).or_default().push(edit);
        }
        intent.record(by_ring.iter().filter(|(_, edits)| edits.iter().any(ObjectErasure::punctures)).map(|(ring, _)| *ring)).await?;
        let mut swapped = Ok(());
        for (ring, edits) in by_ring {
            swapped = self.storage.units().erase(ring, &edits).await;
            if swapped.is_err() { break; }
        }
        swapped?;
        // The swap named the uploaded patches; release the job claims so reachability governs them.
        // If a swap failed, keep the job claims so collection deletes abandoned uploads once the erase finishes.
        uploads.release_all().await?;
        Ok(outcome)
    }

    /// The derived files each file view carries, by its data and metadata keys, across every member of `reading` whose
    /// view it is: one patch of the view is followed by all of them, so it drops what any of them shows, a derived file
    /// a fork child published on a file it inherited included.
    async fn carried(&self, reading: &[&Member], tables: &[TableRef]) -> Result<BTreeMap<(ObjectKey, ObjectKey), Vec<publication::DerivedFile>>> {
        let plan = ErasePlan::over(&self.storage);
        let mut carried: BTreeMap<(ObjectKey, ObjectKey), Vec<publication::DerivedFile>> = BTreeMap::new();
        for member in reading {
            for catalog in &plan.retained_catalogs(member).await? {
                for table in tables {
                    let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { continue };
                    for descriptor in catalog.tries(table).await?.descriptors() {
                        if sealed_object(descriptor.data.as_ref())?.is_none() { continue; }
                        let trie = CatalogTrie::published(descriptor)?;
                        let artefacts = carried.entry((trie.data_key(&slug)?, trie.metadata_key(&slug)?)).or_default();
                        for artefact in &descriptor.artefacts {
                            if !artefacts.contains(artefact) { artefacts.push(artefact.clone()); }
                        }
                    }
                }
            }
        }
        Ok(carried)
    }

    /// Judges the punctures of the erase at `position`: those this pass landed, and every earlier landing no witness
    /// judged. Each is late where a keeper-witnessed lower bound on now, asked after it landed, is past
    /// `erase_by − L_KEY`: a reused interval is widened down for the time since, so it bounds now all the same. With no
    /// witness this pass's landing is recorded unjudged, never judged on the node's clock, and a later pass that gets
    /// one judges it.
    pub(super) async fn judge_punctures(
        &self, marking: &UnitStore, domain: &str, issuer: Uuid, position: u64, erase_by: Timestamp, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        let unjudged = EraseProgressRecords::new(self.storage.store().as_ref(), domain).unjudged(issuer, position).await?;
        if outcome.punctured == 0 && unjudged.is_empty() { return Ok(()); }
        let witnessed = self.time.bounded().await;
        let progress = EraseProgressRecords::new(marking, domain);
        match witnessed {
            Ok(witnessed) => {
                let deadline = Timestamp(erase_by.0.saturating_sub(i64::try_from(L_KEY.as_micros()).unwrap_or(i64::MAX)));
                // A reused witness is widened; judging lateness by its upper bound errs toward the incident.
                outcome.late = (witnessed.upper() > deadline).then_some(witnessed.upper());
                for landing in &unjudged {
                    progress.write(issuer, position, &EraseProgress::Judged { landing: landing.clone() }).await?;
                }
            }
            Err(error) if outcome.punctured > 0 => {
                let landing = format!("{:032x}", u128::from_be_bytes(rand_landing()?));
                progress.write(issuer, position, &EraseProgress::Landed { landing }).await?;
                crate::incidents::record(
                    self.storage.incidents(), crate::incidents::PUNCTURE_UNJUDGED_TOTAL, Some(issuer),
                    format!("No keeper witness could judge punctures for erase {position}: {error}"),
                );
                tracing::error!(metric = crate::incidents::PUNCTURE_UNJUDGED_TOTAL, %issuer, position,
                    code = %error.code.name, "No keeper witness judges whether an erase's punctures landed by erase_by - L_KEY; a later pass judges them");
            }
            Err(_) => {}
        }
        Ok(())
    }

    /// Punctures each sketch page a current root of the subtree names that may hold an erased value, where no root
    /// outside the subtree names it.
    /// Nothing else a root names changes: the root commits to the page by its digest alone, so a replica installing the
    /// root still reaches its published digest, holding no sketch for the table, and one replaying from it takes each
    /// later page its writer named from the root that names it.
    async fn erase_sketch_pages(
        &self, erased: &Erased<'_>, members: &[&Member], outside: &BTreeSet<ObjectKey>,
        edits: &mut BTreeMap<KeyringId, Vec<ObjectErasure>>, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        let plan = ErasePlan::over(&self.storage);
        let mut pages = BTreeSet::new();
        for member in members {
            for catalog in plan.retained_catalogs(member).await? {
                pages.extend(erased.sketch_pages(&catalog).await?);
            }
        }
        for object in pages {
            if outside.contains(&object) || !rtdb_unit_store::unit_name::is_unit(&object) { continue; }
            match self.storage.store().read_object(&object, ObjectRead::Whole).await {
                Ok(_) => {}
                Err(rtdb_blob::error::Error::KeyPunctured { .. }) => continue,
                Err(error) => return Err(error.into()),
            }
            let seal = self.storage.units().seal_of(&object).await?;
            edits.entry(seal.ring()).or_default().push(ObjectErasure::puncture(object, seal, LeafPuncture::Whole));
            outcome.punctured += 1;
            outcome.sketch_pages += 1;
        }
        Ok(())
    }
}

/// The successors page `page` of `object` holds now, read past every lease: what the swap that records a successor
/// on it requires it still to hold. Refuses [`SUCCESSOR_MOVED`] where one is scoped to `follows`, since the view
/// that chose this leaf would have followed it.
pub(super) async fn successors_over(units: &UnitStore, object: &ObjectKey, seal: UnitSeal, page: u32, follows: &[[u8; 16]]) -> Result<BTreeSet<Successor>> {
    let over: BTreeSet<Successor> = units.keys().fresh_successors(object, seal, page).await?.into_iter().collect();
    if over.iter().any(|successor| follows.contains(&successor.scope)) {
        return Err(Anomaly::from_code(SUCCESSOR_MOVED,
            format!("Page {page} of {object} gained a successor its reader follows since the erase read it")));
    }
    Ok(over)
}

/// Adds to `edits` the change of `object`, merging successors and punctures of one object into one edit.
fn add_edit(edits: &mut BTreeMap<ObjectKey, ObjectErasure>, object: ObjectKey, seal: UnitSeal, change: ObjectChange) {
    match edits.entry(object.clone()) {
        std::collections::btree_map::Entry::Vacant(slot) => {
            slot.insert(ObjectErasure { object, seal, change });
        }
        std::collections::btree_map::Entry::Occupied(mut slot) => {
            let existing = slot.get_mut();
            let current = std::mem::replace(&mut existing.change, ObjectChange::Puncture(LeafPuncture::Whole));
            existing.change = current.merge(change);
        }
    }
}

/// A name for one landing of an erase's punctures, unique among its landings.
fn rand_landing() -> Result<[u8; 16]> {
    let mut landing = [0; 16];
    rtdb_crypto::symmetric::fill_random(&mut landing)
        .map_err(|_| Anomaly::from_code(crate::errors::ERASE_JOB, "Could not draw a landing name"))?;
    Ok(landing)
}
