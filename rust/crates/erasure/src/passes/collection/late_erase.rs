//! What a pass takes for an erase that is near its deadline while a damaged object keeps the recovery point incomplete
//! ([`super::withdrawal`]).
//!
//! No flag records that a point was withdrawn. The tombstone in the recovery history does: a pass that follows a crash
//! finds no complete point any more, and goes on with the objects.

use super::*;
use super::withdrawal::{Step, falls_under, step};

/// The roots of one database as this pass read them.
struct Roots<'a> {
    inventory: &'a RootInventory,
    newest: RegisteredRoot,
    kept: BTreeSet<RegisteredRoot>,
}

impl Roots<'_> {
    /// The object of each root that nothing keeps, oldest first. The newest root is never one of them, because its point
    /// can still become complete. A kept root needs only objects that stay.
    fn unkept(&self, db: Uuid) -> Vec<(RegisteredRoot, &ObjectKey)> {
        let RootInventory { objects, missing, damaged, .. } = self.inventory;
        let mut unkept: Vec<_> = objects.iter().map(|(key, _)| key).chain(missing).chain(damaged.iter().map(|(key, _)| key))
            .filter_map(|key| Some((durable_roots::root_key_identity(db, key)?, key)))
            .filter(|(root, _)| *root != self.newest && !self.kept.contains(root))
            .collect();
        unkept.sort_unstable();
        unkept
    }
}

impl Reclamation<'_> {
    /// Lets the erases go that are inside the margin of their deadline and wait only for superseded objects, after a pass
    /// found the newest point incomplete. `incomplete` is its refusal, which names the damaged objects. An operator is told
    /// for as long as the recovery history holds no complete point.
    pub(super) async fn let_late_erases_go(&self, log: &DatabaseLog, head: &Versioned<Head>, incomplete: &Anomaly) -> Result<()> {
        let db = log.database();
        let store = self.storage.store();
        let Some(register) = CollectionRecords::new(store.as_ref()).read_root_register(db).await? else { return Ok(()) };
        let Some(newest) = register.root_published().max() else { return Ok(()) };
        let inventory = RootInventory::read(store.as_ref(), db, &register).await?;
        match self.take_for_late_erases(log, head, &inventory, newest).await {
            // What a damaged page names is unknown, so nothing is taken against it.
            Err(error) if is_damaged(&error) => tracing::warn!(database = %db, code = %error.code.name,
                "An erase near its deadline waits, because a damaged page hides which objects are superseded"),
            taken => taken?,
        }
        if self.last_point(&inventory).await?.is_none() {
            super::super::erasure::ErasureIncident::RecoveryPointLost {
                database: db, objects: incomplete.context.get("objects").map(ToString::to_string).unwrap_or_default(),
            }.raise(self.storage.incidents());
        }
        Ok(())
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
        let kept: BTreeSet<RegisteredRoot> = live.iter().filter(|(owner, ..)| *owner == db).map(|&(_, at, digest)| (at, digest)).collect();
        let Some(&(oldest, _)) = kept.first() else { return Ok(()) };

        let mut going: BTreeSet<ObjectKey> = records.claims(db).await?.into_keys().collect();
        for (_, record) in records.retirements(db).await? {
            if falls_under(record.at, oldest) { going.extend(record.retired_keys()); }
        }
        let mut reached = BTreeSet::new();
        let walked: Vec<_> = live.iter().map(|&(owner, at, digest)| db_root(owner, at, digest)).collect();
        self.reach(&walked, &mut reached).await?;
        going.retain(|key| !reached.contains(key) && durable_roots::root_key_position(db, key).is_none());

        let roots = Roots { inventory, newest, kept };
        let mut next = step(late, !going.is_empty(), self.point_needs(db, &roots, &going).await?);
        if next == Step::Withdraw {
            self.withdraw_points(db, &roots).await?;
            next = step(late, !going.is_empty(), self.point_needs(db, &roots, &going).await?);
        }
        if next == Step::Collect { self.collect_superseded(log, head, oldest).await?; }
        Ok(())
    }

    /// Whether the recovery history may still claim a complete point that needs one of `going`. A root object that is gone or
    /// damaged here cannot say what its point needs, so its copy counts while it stands.
    async fn point_needs(&self, db: Uuid, roots: &Roots<'_>, going: &BTreeSet<ObjectKey>) -> Result<bool> {
        let store = self.storage.store();
        let RootInventory { missing, damaged, .. } = roots.inventory;
        for (_, key) in roots.unkept(db) {
            let unread = missing.contains(key) || damaged.iter().any(|(damaged, _)| damaged == key);
            if unread && store.holds_recovery_copy(key).await? { return Ok(true); }
        }
        let Some(point) = self.last_point(roots.inventory).await? else { return Ok(false) };
        if point.root == roots.newest || roots.kept.contains(&point.root) { return Ok(false); }
        let (named, whole) = self.named_by(db, point, &crate::storage::page_cache(self.storage.options())).await?;
        Ok(!whole || going.iter().any(|key| named.contains_key(key)))
    }

    /// Takes the claims of complete points back, oldest first, so the last complete point is the last to go and a pass after
    /// a crash still finds it. An outage of the recovery region refuses here, before any object goes.
    async fn withdraw_points(&self, db: Uuid, roots: &Roots<'_>) -> Result<()> {
        let store = self.storage.store();
        for ((through, _), key) in roots.unkept(db) {
            if !store.holds_recovery_copy(key).await? { continue; }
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
        let replication = log.verifier.replication();
        let owed = records.segments_owed_a_drop(log, &head.value).await?;
        root_objects::retire_root_objects(
            self.storage.store(), self.storage.object_retirement(), self.storage.domain_name(), self.storage.object_names(db).await?,
            crate::storage::page_cache(self.storage.options()), db, self.witnessed_lower(db).await, head, self.storage.frame_facts(),
            self.storage.head_codec(), replication, Some(oldest),
        ).await?;
        let mut due = records.retirements(db).await?;
        due.retain(|(_, record)| falls_under(record.at, oldest));
        let mut family = Reachability::of(self, db).await?;
        self.settle_records(&mut family, db, due).await?;
        self.collect_orphans(&mut family, db, Some(head), replication, &owed).await?;
        Ok(())
    }
}
