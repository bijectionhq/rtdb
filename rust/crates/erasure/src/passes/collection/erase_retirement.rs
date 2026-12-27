use rtdb_erase_ledger::{closed_units, erase_ledger, purge_archive::ArchivedPurge, retirement::{self, EnabledRetirement}, settled::{self, Joined, ReadRoots, Review, Settled, Step}};
use rtdb_lineage::lineage::{Ancestry, Birth, fence_forks};
use rtdb_value::{coord::DatabaseId, error::Result};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

use super::{Collected, CollectionRecords, Reclamation};
use crate::passes::erasure::ErasureIncident;
use members::{Closing, closing, shared};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod members;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod review_step;
use review_step::Told;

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
    /// A row of which the erase named a version still has a deadline in a database of the family. Whether that deadline ended
    /// is asked of the time at which the erase took the version ([`rtdb_history::row_deadline::ended_slot`]), and a retired
    /// entry gives none: a deadline whose row had shown the version only before the erase would end without a reason. The
    /// entry keeps nothing that is not there anyway, since the slot names the row by itself. A deadline that is armed after this
    /// look is younger than the erase and does not need the time.
    Deadline,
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
                tracing::warn!(%issuer, ?held, code = %error.code.name, "The review of a settled erase failed, and its ledger stays in memory whole");
            }
            return Ok(Collected::default());
        };
        let retired = self.review_in_order(issuer, Some(enabled), &mut held).await;
        match review_step::telling(held, retired.is_ok()) {
            Told::Waits((position, by)) => self.retirement_waits(issuer, position, by).await,
            Told::Settled => self.storage.pending_retirements().settled(issuer),
            Told::Nothing => {}
        }
        retired
    }

    async fn retirement_waits(&self, issuer: Uuid, position: u64, by: HeldBy) {
        let Some(enabled) = self.storage.retirement_windows() else { return };
        match erase_ledger::entry(self.storage.store().as_ref(), self.storage.domain_name(), issuer, position).await {
            Ok(entry) => {
                if self.storage.pending_retirements().waits(issuer, position, enabled.windows().due(&entry)) {
                    tracing::warn!(%issuer, position, held_by = ?by, "An erase stays in its ledger a day after it should have been retired");
                }
            }
            Err(error) => tracing::warn!(%issuer, position, held_by = ?by, code = %error.code.name,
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
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let objects = self.storage.object_retirement();
        let mut result = Collected::default();
        let records = crate::settlement::ErasureRecords::new(store, domain, issuer, self.storage.masking_marks());
        let mut previous = retirement::frontier(store, domain, issuer).await?;
        if enabled.is_some() && let Some(record) = previous {
            let stored = erase_ledger::stored_positions(store, domain, issuer).await?;
            let passed = review_step::passed_entries(&stored, Some(record.through));
            for position in stored.into_iter().take(passed) {
                retirement::remove(store, objects, domain, issuer, position).await?;
                result.deleted += 1;
            }
        }
        let (mut positions, _) = self.storage.purge_positions(issuer).await?;
        if enabled.is_none() && let Some(standing) = settled::frontier(store, domain, issuer).await? {
            positions.retain(|position| !review_step::is_passed(*position, Some(standing.through)));
        }
        let collector = crate::Collector::over(self.storage, self.time.clone());
        // Exact invitations review later cuts independently of this ordered prefix.
        'positions: for position in positions {
            *held = Some((position, HeldBy::Receipt));
            let archived = archive.read(issuer, position).await?;
            if let Some(receipt) = &archived && !collector.settle_archived(receipt, 0).await? {
                result.pending += 1;
                break;
            }
            let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
            *held = Some((position, HeldBy::RecoveryRegion));
            if entry.recovery_bucket.as_deref() != store.recovery_bucket() {
                result.pending += 1;
                break;
            }
            if enabled.is_some() {
                *held = Some((position, HeldBy::NamedErase));
                // The entry of an erase and its parts are found through each other, so none goes before the erase they name.
                for &(ancestor, erase) in entry.resolves.iter().chain(&entry.part_of) {
                    if retirement::at(store, domain, Uuid::from_bytes(ancestor), erase).await?.is_none() {
                        result.pending += 1;
                        break 'positions;
                    }
                }
            }
            let now = self.time.witness_scope().await?;
            *held = Some((position, HeldBy::Receipt));
            let Some(receipt) = &archived else { result.pending += 1; break };
            let covered = retirement::is_covered(issuer, position, &entry, &subjects, receipt);
            let Some(review) = Review::of(position, entry.number).passed(Step::Receipt, covered) else { result.pending += 1; break };
            let scope = crate::passes::erasure::erase_scope(self.storage, issuer).await?;
            *held = Some((position, HeldBy::Sources));
            let Some(mut images) = records.sources_current(receipt, &entry, now.lower().0).await? else {
                result.pending += 1;
                break;
            };
            let joined = self.join_reviewed(receipt, issuer, position, &scope, &mut images).await?;
            let Some(review) = review.passed(Step::Sources, settled::all_answered(&joined)) else {
                *held = Some((position, HeldBy::Family));
                result.pending += 1;
                break;
            };
            let mut retiring = None;
            if let Some(enabled) = enabled {
                *held = Some((position, HeldBy::Window));
                let Some(eligible) = retirement::retire_through(issuer, position, &entry, &subjects, archived.as_ref(), enabled, now.witnessed_lower(), previous) else {
                    result.pending += 1;
                    break;
                };
                retiring = Some(eligible);
            }
            *held = Some((position, HeldBy::Deadline));
            let versions: Vec<_> = subjects.versions.iter().flat_map(|(table, rows)| rows.keys().map(|iid| (table.clone(), *iid))).collect();
            let named = rtdb_keys::lineage::ErasedRows::of(self.storage.lineage_keys(issuer).await?, versions);
            if !named.is_empty() {
                let disposals = CollectionRecords::new(store);
                for &member in &scope {
                    let said = if disposals.disposal_settled(member).await?.is_some() { None } else {
                        Some(self.storage.holds_deadline_of(self.time.cell().as_str(), &self.time.log_of(member), &named).await?)
                    };
                    if !settled::deadline_passes(said, retiring.is_some()) {
                        result.pending += 1;
                        break 'positions;
                    }
                }
            }
            let Some(review) = review.passed(Step::Deadlines, true) else { break };
            let collection = CollectionRecords::new(store);
            if retiring.is_some() {
                *held = Some((position, HeldBy::Family));
                // A racing birth either acquired permanent custody before its parent's
                // CAS (so the rescan must cover it), or inherited the new floor.
                let mut origins = BTreeMap::from([(issuer, position)]);
                let mut losses = Ancestry::of(store, issuer);
                while let Some(inherited) = losses.parent().await? {
                    if inherited.birth.birth != Birth::DeclaredLoss { break; }
                    origins.insert(inherited.birth.database, shared(inherited.through, position));
                }
                for &parent in &scope {
                    // A fork off a loss predecessor shares only the prefix up to
                    // both cuts. Its independent later history remains available.
                    let mut through = origins.get(&parent).copied();
                    let mut ancestry = Ancestry::of(store, parent);
                    while through.is_none() {
                        let Some(inherited) = ancestry.parent().await? else { break };
                        through = origins.get(&inherited.birth.database).map(|cut| shared(inherited.through, *cut));
                    }
                    let ended = through.is_none() && collection.disposal_settled(parent).await?.is_some();
                    match closing(through, ended) {
                        Closing::Fence(floor) => fence_forks(store, parent, floor).await?,
                        Closing::Gone => {}
                        // Permanent custody can precede the manifest. Without a shared
                        // cut or terminal disposal there is no evidence this branch closed.
                        Closing::Waits => {
                            result.pending += 1;
                            break 'positions;
                        }
                    }
                }
            } else {
                *held = Some((position, HeldBy::Images));
                // Nothing is fenced for the record alone. A birth pins its root before it looks whether the root still stands. So
                // an old root that it takes is among those read here, or it finds only roots that stand from here on, and each of
                // them is clean. This holds only where the images of every relative are read, or the relative is gone.
                for &member in &scope {
                    if !images.values().any(|members| members.contains(&member)) && collection.disposal_settled(member).await?.is_none() {
                        result.pending += 1;
                        break 'positions;
                    }
                }
            }
            *held = Some((position, HeldBy::Images));
            // A duplicate can finish between archive review and the staging
            // scan without changing a name. Read staging before the live image
            // inventory, bypassing review_member_images' historical fast path.
            let fenced: BTreeSet<_> = scope.iter().copied().collect();
            let mut family: Vec<ReadRoots> = Vec::new();
            for (at, members) in images {
                let borrowed;
                let units = if at == position {
                    &entry.units
                } else {
                    let Some(source) = records.committed(at).await? else {
                        result.pending += 1;
                        break 'positions;
                    };
                    borrowed = source;
                    &borrowed.entry().units
                };
                for member in members {
                    if !fenced.contains(&member) && collection.disposal_settled(member).await?.is_none() {
                        result.pending += 1;
                        break 'positions;
                    }
                    let Ok(kept) = collector.images_through(member, issuer, at, now, units).await? else {
                        result.pending += 1;
                        break 'positions;
                    };
                    family.extend(kept.read);
                }
            }
            // The marker names these too. A database that it does not name is taken for one that was born after it.
            for &member in &scope {
                if !family.iter().any(|read| read.database() == member) && collection.disposal_settled(member).await?.is_none() {
                    family.push(ReadRoots::unread(member));
                }
            }
            let Some(review) = review.passed(Step::Images, true) else { break };
            *held = Some((position, HeldBy::Family));
            // A fork that joined meanwhile is covered where it was born on a root the erase's passes proved. Nobody asked it for its
            // deadlines, so an entry that leaves waits for the next review, which knows the fork.
            let joins = crate::passes::erasure::walks::Joins::since(self.storage, issuer, position, &scope).await?;
            let reads = settled::second_reading(&joins.answers_for(), review_step::reviews_named_departure(retiring.is_some(), !named.is_empty()));
            let Some(review) = review.passed(Step::Family, reads) else {
                result.pending += 1;
                break;
            };
            // Nothing is stored for a database whose disposal ended its erases, however long this review slept.
            let (marks, marking) = self.storage.issuer_marks(issuer).await?;
            let standing = settled::raise(store, marking.as_ref(), domain, issuer, review, family).await?;
            let Some(standing) = standing.filter(|standing| standing.through >= position) else {
                result.pending += 1;
                break;
            };
            marks.publish().await?;
            let mut closed = closed_units::close(store, &marks, &marking, domain, issuer, standing, retiring.is_some()).await;
            if review_step::check_unit_survival(closed.is_ok(), retiring.is_some()) {
                let leaving = Settled { through: position, entries: entry.number };
                closed = closed_units::outlives(store, &marks, &marking, domain, issuer, leaving, &entry.units).await;
            }
            if let Err(error) = &closed && error.code == rtdb_erase_ledger::errors::CLOSED_UNITS_SHORT {
                ErasureIncident::ClosedUnitsShort { issuer, refusal: error.to_string() }.raise(self.storage.incidents());
            }
            let Some(eligible) = retiring else {
                // The entry stays, and its units with it. The next settled erase tries again.
                if let Err(error) = closed {
                    tracing::warn!(%issuer, position, code = %error.code.name, "The units of the settled erases were not written into a run");
                }
                *held = None;
                continue;
            };
            *held = Some((position, HeldBy::ClosedUnits));
            closed?;
            let record = retirement::publish(store, domain, eligible).await?;
            retirement::remove(store, objects, domain, issuer, position).await?;
            previous = Some(record);
            *held = None;
            result.deleted += 1;
        }
        Ok(result)
    }
}
