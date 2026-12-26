//! What a pass takes for an erase that is near its deadline while a damaged object keeps the recovery point incomplete
//! ([`super::withdrawal`]). Today it takes nothing, because no custodian of legal holds can decide yet
//! ([`released_by_custody`]).
//!
//! No flag records that a point was withdrawn. The tombstone in the recovery history does: a pass that follows a crash
//! finds no complete point any more, and goes on with the objects.

#[path = "late_erase_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod late_erase_step;

use super::*;
use super::withdrawal::{Step, falls_under, may_need, step, withdrawable};

/// Whether the custodian of the legal holds recorded that a recovery point of `_db` may go before a newer one is complete, and
/// with it the objects that it needs. No stored form carries that decision yet, so the answer is no and every such erase waits.
///
/// The record of a declared loss ([`rtdb_reclaim_ledger::collection::LossHolds`]) cannot carry it. It is decided once, for a
/// log that has ended, and this database lives on: a hold can be placed after the decision. A decision for this place has to
/// name the database and the position up to which the holds were read, and it covers only what was retired by then.
pub(super) fn released_by_custody(_db: Uuid) -> bool { false }

/// Tells the operator what ends the wait of an erase near its deadline for a newer recovery point of `db`.
pub(super) fn warn_held(db: Uuid) {
    tracing::warn!(database = %db,
        "An erase near its deadline waits for a newer recovery point of this database, because a legal hold can cover what the last one needs. Repair each damaged object that rtdb.erasure/recovery-point-incomplete names, first from the files that a merge read to write it, or put its bytes back from a version that the provider keeps. The next collection pass of the database then ends the wait");
}

/// The roots of one database as this pass read them.
pub(super) struct Roots<'a> {
    inventory: &'a RootInventory,
    newest: RegisteredRoot,
    kept: BTreeSet<RegisteredRoot>,
}

impl<'a> Roots<'a> {
    /// The roots of `db`, where `live` holds each root that something keeps, also those of its ancestors.
    pub(super) fn of(db: Uuid, inventory: &'a RootInventory, newest: RegisteredRoot, live: &BTreeSet<CatalogRoot>) -> Self {
        let kept = live.iter().filter_map(|&(owner, at, digest)| {
            late_erase_step::kept_root(owner.as_u128(), db.as_u128(), (at, digest))
        }).collect();
        Self { inventory, newest, kept }
    }

    /// The object of each root that nothing keeps, oldest first. The newest root is never one of them, because its point
    /// can still become complete. A kept root needs only objects that stay.
    fn unkept(&self, db: Uuid) -> Vec<(RegisteredRoot, &ObjectKey)> {
        let RootInventory { objects, missing, damaged, .. } = self.inventory;
        let mut unkept: Vec<_> = objects.iter().map(|(key, _)| key).chain(missing).chain(damaged.iter().map(|(key, _)| key))
            .filter_map(|key| Some((durable_roots::root_key_identity(db, key)?, key)))
            .filter(|(root, _)| withdrawable(*root == self.newest, self.kept.contains(root)))
            .collect();
        unkept.sort_unstable();
        unkept
    }
}

fn damaged_objects(incomplete: &Anomaly) -> String {
    incomplete.context.get("objects").map(ToString::to_string).unwrap_or_default()
}

impl Reclamation<'_> {
    /// Lets the erases go that are inside the margin of their deadline and wait only for superseded objects, after a pass
    /// found the newest point incomplete, where the custodian of the holds released them. `incomplete` is its refusal, which
    /// names the damaged objects. An operator is told for as long as the recovery history holds no complete point.
    pub(super) fn let_late_erases_go<'a>(&'a self, log: &'a DatabaseLog, head: &'a Versioned<Head>, incomplete: &'a Anomaly) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let db = log.database();
            let store = self.storage.store();
            let Some(register) = CollectionRecords::new(store.as_ref()).read_root_register(db).await? else { return Ok(()) };
            let Some(newest) = register.root_published().reduce(|held, next| {
                late_erase_step::newest_root(held, next, next.1 >= held.1)
            }) else { return Ok(()) };
            let inventory = RootInventory::read(store.as_ref(), db, &register).await?;
            let taken = self.take_for_late_erases(log, head, &inventory, newest).await;
            let damaged = taken.as_ref().is_err_and(is_damaged);
            if let Some(error) = late_erase_step::take_result(taken, damaged)? {
                tracing::warn!(database = %db, code = %error.code.name,
                    "An erase near its deadline waits, because a damaged page hides which objects are superseded");
            }
            if late_erase_step::point_lost(self.recovery_claims(db).await?.complete) {
                super::super::erasure::ErasureIncident::RecoveryPointLost {
                    database: db, objects: damaged_objects(incomplete),
                }.raise(self.storage.incidents());
            }
            Ok(())
        })
    }

    async fn take_for_late_erases(
        &self, log: &DatabaseLog, head: &Versioned<Head>, inventory: &RootInventory, newest: RegisteredRoot,
    ) -> Result<()> {
        let db = log.database();
        let store = self.storage.store();
        let records = CollectionRecords::new(store.as_ref());
        if self.fork_uploads_in_flight(db).await? || records.has_final_retirement(db).await? { return Ok(()); }
        let Some(late) = Collector::over(self.storage, self.time.clone()).waits_for_collection(db).await? else { return Ok(()) };
        let live = current_roots_unbounded(store.as_ref(), db, false).await?.cut.live;
        let roots = Roots::of(db, inventory, newest, &live);
        let Some(&(oldest, _)) = roots.kept.first() else { return Ok(()) };

        let mut going: BTreeSet<ObjectKey> = records.claims(db).await?.into_keys().collect();
        for (_, record) in records.retirements(db).await? {
            if falls_under(record.at, oldest) { going.extend(record.retired_keys()); }
        }
        let mut reached = BTreeSet::new();
        let walked: Vec<_> = live.iter().map(|&(owner, at, digest)| db_root(owner, at, digest)).collect();
        self.reach(&walked, &mut reached).await?;
        going.retain(|key| !reached.contains(key) && durable_roots::root_key_position(db, key).is_none());

        let released = released_by_custody(db);
        let mut next = step(late, !going.is_empty(), released, self.point_needs(db, &roots, &going).await?);
        if next == Step::Withdraw {
            self.withdraw_points(db, &roots).await?;
            next = step(late, !going.is_empty(), released, self.point_needs(db, &roots, &going).await?);
        }
        if next == Step::Collect { self.collect_superseded(log, head, oldest).await?; }
        if late && !going.is_empty() && !released { warn_held(db); }
        Ok(())
    }

    /// Whether the recovery history may claim a point of `db` that needs one of `going`. What a kept root names stays anyway.
    async fn point_needs(&self, db: Uuid, roots: &Roots<'_>, going: &BTreeSet<ObjectKey>) -> Result<bool> {
        let cache = crate::storage::page_cache(self.storage.options());
        for root in self.recovery_claims(db).await?.roots() {
            if !withdrawable(root == roots.newest, roots.kept.contains(&root)) { continue; }
            let (named, whole) = self.named_by(db, root, &cache).await?;
            if may_need(whole, going.iter().any(|key| named.contains_key(key))) { return Ok(true); }
        }
        Ok(false)
    }

    /// Takes the claims of complete points back, oldest first, so the last complete point is the last to go and a pass after
    /// a crash still finds it. An outage of the recovery region refuses here, before any object goes.
    pub(super) async fn withdraw_points(&self, db: Uuid, roots: &Roots<'_>) -> Result<()> {
        let store = self.storage.store();
        for ((through, _), key) in roots.unkept(db) {
            if !store.recovery_point_may_stand(key).await? { continue; }
            store.withdraw_recovery_point(key).await?;
            tracing::warn!(database = %db, through, object = %key,
                "Withdrew a recovery point, because an erase near its deadline takes objects that it needs");
        }
        Ok(())
    }

    /// Deletes what only a root before `oldest` names, and the ended uploads that no root names. A later retirement stays.
    async fn collect_superseded(&self, log: &DatabaseLog, head: &Versioned<Head>, oldest: u64) -> Result<()> {
        let db = log.database();
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let replication = log.verifier.now().replication();
        let owed = records.segments_owed_a_drop(log, &head.value).await?;
        self.delete_late_roots(db).await?;
        root_objects::retire_root_objects(
            self.storage.store(), self.storage.object_retirement(), self.storage.domain_name(), self.storage.object_names(db).await?,
            crate::storage::page_cache(self.storage.options()), db, self.witnessed_lower(db).await, head, self.storage.frame_facts(),
            self.storage.head_codec(), replication, Some(oldest),
        ).await?;
        let mut due = records.retirements(db).await?;
        due.retain(|(_, record)| falls_under(record.at, oldest));
        let mut family = Reachability::of(self, db).await?;
        self.settle_records(&mut family, db, due).await?;
        self.collect_orphans(&mut family, db, Some(head), Some(log), replication, &owed).await?;
        Ok(())
    }
}
