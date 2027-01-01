//! What the recovery points of a family keep from the collection of one of its databases.
//!
//! A fork shares objects with its relatives. The last complete recovery point of one database can name an object that no
//! current root names any more, for as long as a newer point of that database is not complete. The point claims every object
//! that it names, so a pass over any member keeps them. The hold ends when the database that owns the point completes a newer
//! one. An erase that waits for the pass ends it inside its margin only after the custodian of the legal holds let the point go
//! ([`super::withdrawal`]): then the claim goes first, and the object after it. No such decision can be recorded yet.
//!
//! A pass reads the claims of a member once, and again only after that member published a newer root. This is enough,
//! although a point can become complete at any time. A sender announces its root object, then reads that its root is still
//! the newest, and only then sends ([`UnitStore::announce_recovery_point`]). The claims are read after the register. So a
//! point that they do not name is of a root that was the newest then or later. If the reading behind the decision to delete
//! still has the same newest root, it held that root, and the object is none that the root names. A root that is published
//! later names an object without a current reader only after a claim on it, and a claim opens the name of the object again,
//! so the deletion does not close it.

use super::*;
use super::late_erase::{Roots, warn_held};
use rtdb_gc::{announcement::{answer_holds, can_claim, point_holds}, family_points_step, withdrawal::{Step, needs_points, released_by_custody, step}};

/// What the recovery history can say of the points of one database, read after its register.
#[derive(Default)]
pub(super) struct RecoveryClaims {
    /// The newest published root by the register.
    newest: Option<RegisteredRoot>,
    /// The newest root whose point is complete.
    pub(super) complete: Option<LastPoint>,
    /// The other roots, not older than that, whose shipment was announced. Such a point can be damaged, or arrive at any
    /// time, so nobody can say that it claims nothing.
    arriving: BTreeSet<RegisteredRoot>,
}

impl RecoveryClaims {
    /// Each root whose names stay for its point.
    pub(super) fn roots(&self) -> BTreeSet<RegisteredRoot> {
        let mut roots = self.arriving.clone();
        let complete = self.complete.as_ref().map(|point| (point.root, roots.contains(&point.root)));
        if let Some(root) = family_points_step::additional_root(complete) {
            roots.insert(root);
        }
        roots
    }
}

/// Passive: what one pass knows of the points of a family.
#[derive(Default)]
pub(super) struct FamilyPoints {
    /// The claimed roots of each member, with the newest root for which they were read.
    claims: BTreeMap<Uuid, (RegisteredRoot, BTreeSet<RegisteredRoot>)>,
    /// The claimed roots whose names cannot be read. Such a root could name any object.
    unread: BTreeSet<CatalogRoot>,
    /// The members whose older points this pass withdrew.
    withdrawn: BTreeSet<Uuid>,
    /// Whether an erase inside its margin waits for this pass, once it was asked.
    late: Option<bool>,
}

impl Reclamation<'_> {
    /// Whether no recovery point of the family of `db` claims `key`, for which `family` just found no reader.
    ///
    /// Ask this last, because it withdraws the claim where an erase is near its deadline and the custodian let the point go.
    pub(super) async fn outlives_points(&self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey) -> Result<bool> {
        if !needs_points(
            self.storage.store().has_recovery_history(), rtdb_unit_contract::unit_name::exclusive_database(key).is_some(),
        ) {
            return Ok(true);
        }
        for (member, newest) in Self::point_members(&family.probes) {
            if !self.release_point_claim(family, db, member, newest, key).await? { return Ok(false); }
        }
        Ok(true)
    }

    fn point_members(probes: &BranchProbes<'_>) -> Vec<(Uuid, RegisteredRoot)> {
        // A database that ended is not restored, so its points claim nothing.
        probes.newest.lock().unwrap_or_else(PoisonError::into_inner).iter()
            .filter_map(|(&member, &newest)| Some((member, newest?))).collect()
    }

    async fn release_point_claim(
        &self, family: &mut Reachability<'_>, db: Uuid, member: Uuid, newest: RegisteredRoot, key: &ObjectKey,
    ) -> Result<bool> {
        while self.claimed(&mut family.points, &family.probes, (member, newest), key).await? {
            let late = self.point_urgency(&mut family.points, db, member).await?;
            // A point is withdrawn once. One that still claims the object after that is left to the next pass.
            if !Self::begin_withdrawal(&mut family.points, member, late) { return Ok(false); }
            self.withdraw_member_points(member, key).await?;
            family.points.claims.remove(&member);
        }
        Ok(true)
    }

    fn begin_withdrawal(points: &mut FamilyPoints, member: Uuid, late: bool) -> bool {
        let released = released_by_custody(member.as_u128());
        step(late, true, released, true) == Step::Withdraw && points.withdrawn.insert(member)
    }

    async fn point_urgency(&self, points: &mut FamilyPoints, db: Uuid, member: Uuid) -> Result<bool> {
        if let Some(late) = points.late { return Ok(late); }
        let waits = Collector::over(self.storage, self.time.clone()).waits_for_collection(db).await?;
        let late = waits == Some(true);
        if late && !released_by_custody(member.as_u128()) { warn_held(member); }
        Ok(*points.late.insert(late))
    }

    /// Whether a point of `member` claims `key`. `newest` is the newest root of the reading that found no reader of it.
    async fn claimed(
        &self, points: &mut FamilyPoints, probes: &BranchProbes<'_>, (member, newest): (Uuid, RegisteredRoot), key: &ObjectKey,
    ) -> Result<bool> {
        if !points.claims.get(&member).is_some_and(|&(read_for, _)| answer_holds(read_for.0, read_for == newest, newest.0)) {
            let claims = self.recovery_claims(member).await?;
            points.claims.insert(member, (claims.newest.map_or(newest, |read| read.max(newest)), claims.roots()));
        }
        Self::claimed_by_roots(points, probes, member, key).await
    }

    async fn claimed_by_roots(
        points: &mut FamilyPoints, probes: &BranchProbes<'_>, member: Uuid, key: &ObjectKey,
    ) -> Result<bool> {
        for &(at, digest) in points.claims.get(&member).into_iter().flat_map(|(_, roots)| roots) {
            let root = (member, at, digest);
            let named = Self::point_names(&mut points.unread, probes, root, key).await?;
            if point_holds(named) { return Ok(true); }
        }
        Ok(false)
    }

    async fn point_names(
        unread: &mut BTreeSet<CatalogRoot>, probes: &BranchProbes<'_>, root: CatalogRoot, key: &ObjectKey,
    ) -> Result<Option<bool>> {
        if unread.contains(&root) { return Ok(None); }
        match probes.catalog_contains(root, key).await {
            Err(error) if collection_w50_step::unread_point(is_damaged(&error), birth_page_went(&error)) => {
                tracing::warn!(database = %root.0, position = root.1, code = error.code.name,
                    "Keeping shared objects because a recovery point cannot say what it names");
                unread.insert(root);
                Ok(None)
            }
            answer => answer.map(Some),
        }
    }

    /// What the points of `db` claim. It reads the register first and the announcements after it, and stops at the newest
    /// complete point, because an older one claims nothing any more.
    pub(super) async fn recovery_claims(&self, db: Uuid) -> Result<RecoveryClaims> {
        let store = self.storage.store();
        let records = CollectionRecords::new(store.as_ref());
        let mut claims = RecoveryClaims::default();
        if !store.has_recovery_history() { return Ok(claims); }
        claims.newest = records.read_root_register(db).await?.and_then(|register| register.root_published().max());
        if claims.newest.is_none() || records.has_final_retirement(db).await? { return Ok(claims); }
        self.read_announcements(db, &mut claims).await?;
        Ok(claims)
    }

    async fn read_announcements(&self, db: Uuid, claims: &mut RecoveryClaims) -> Result<()> {
        let store = self.storage.store();
        for (root, key) in self.announced_roots(db).await? {
            if !can_claim(root.0, claims.complete.as_ref().map(|point| point.root.0)) { break; }
            if !store.recovery_point_may_stand(&key).await? { continue; }
            self.record_announcement(db, claims, root, &key).await?;
        }
        Ok(())
    }

    async fn announced_roots(&self, db: Uuid) -> Result<Vec<(RegisteredRoot, ObjectKey)>> {
        let store = self.storage.store();
        let mut roots = Vec::new();
        // Every object that was ever sent has an admission. The copy of a settled one was withdrawn before it settled.
        for key in store.unsettled_names(&durable_roots::roots_prefix_key(db)?).await? {
            durable_roots::require_root_key(db, &key)?;
            if let Some(root) = durable_roots::root_key_identity(db, &key) { roots.push((root, key)); }
        }
        roots.sort_unstable_by(|left, right| right.cmp(left));
        Ok(roots)
    }

    async fn record_announcement(&self, db: Uuid, claims: &mut RecoveryClaims, root: RegisteredRoot, key: &ObjectKey) -> Result<()> {
        let whole = if claims.complete.is_none() { self.whole_root_copy(db, key).await? } else { None };
        match whole {
            Some(object) => claims.complete = Some(LastPoint { object, root }),
            None => { claims.arriving.insert(root); }
        }
        Ok(())
    }

    /// The root object `key` as the recovery history holds it, where it is whole in both regions. It is sent last, so the
    /// others of its point are held too.
    async fn whole_root_copy(&self, db: Uuid, key: &ObjectKey) -> Result<Option<Reached>> {
        let store = self.storage.store();
        let read = store.read_object(key, ObjectRead::Fresh).await;
        let missing = matches!(&read, Err(StorageError::MissingObject(_)));
        let Some(bytes) = family_points_step::read_bytes(read, missing)? else { return Ok(None) };
        let checked = durable_roots::RootObject::stored(db, key, &bytes);
        let Some(bytes) = family_points_step::validated_bytes(bytes, checked) else { return Ok(None) };
        let object = Reached { key: key.clone(), recorded: Recorded::Stored(rtdb_store::sha256(&bytes)) };
        let whole = store.recovery_copy_is_whole(&object).await;
        Ok(family_points_step::history_answer(object, whole)?)
    }

    /// Withdraws the points of `member` that no current root covers, before a pass over a relative takes `key` for an erase
    /// that is inside its margin. The incident names `member`, because it is the one that has no whole point then.
    async fn withdraw_member_points(&self, member: Uuid, key: &ObjectKey) -> Result<()> {
        let store = self.storage.store();
        let live = current_roots_unbounded(store.as_ref(), member, false).await?.cut.live;
        let Some(register) = CollectionRecords::new(store.as_ref()).read_root_register(member).await? else { return Ok(()) };
        let Some(newest) = register.root_published().max() else { return Ok(()) };
        let inventory = RootInventory::read(store.as_ref(), member, &register).await?;
        tracing::warn!(database = %member, object = %key,
            "An erase near its deadline takes an object that the last complete recovery point of this database needs");
        self.withdraw_points(member, &Roots::of(member, &inventory, newest, &live)).await?;
        if self.recovery_claims(member).await?.complete.is_none() {
            super::super::erasure::ErasureIncident::RecoveryPointLost { database: member, objects: String::new() }
                .raise(self.storage.incidents());
        }
        Ok(())
    }
}
