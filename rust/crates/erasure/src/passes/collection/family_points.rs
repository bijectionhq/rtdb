//! What the recovery points of a family keep from the collection of one of its databases.
//!
//! A fork shares objects with its relatives. The last complete recovery point of one database can name an object that no
//! current root names any more, for as long as a newer point of that database is not complete. The point claims every object
//! that it names, so a pass over any member keeps them. The hold ends when the database that owns the point completes a newer
//! one. It never outlasts the margin of an erase that waits for the pass ([`super::withdrawal`]): then the claim goes first,
//! and the object after it.

use super::*;
use super::late_erase::{Claimed, Roots};
use super::withdrawal::{Step, step};

/// The newest claim of a complete point that no current root of its database covers.
#[derive(Clone, Copy)]
enum Claiming {
    Root(RegisteredRoot),
    /// Its root object or a page of it cannot be read, so it could name any object.
    Unread,
}

/// What a pass read of the points of a family. The reads start after the refresh of the family that `since` comes from.
pub(super) struct FamilyPoints {
    claims: std::sync::Mutex<BTreeMap<Uuid, Option<Claiming>>>,
    /// The members whose older points this pass withdrew.
    withdrawn: BTreeSet<Uuid>,
    /// Whether an erase inside its margin waits for this pass, once it was asked.
    late: Option<bool>,
    since: ReadSince,
}

impl FamilyPoints {
    pub(super) fn read_from(since: ReadSince) -> Self {
        Self { claims: std::sync::Mutex::default(), withdrawn: BTreeSet::new(), late: None, since }
    }

    /// Reads the points again, for a deletion that rests on a later refresh.
    pub(super) fn again(&mut self, since: ReadSince) {
        self.claims.get_mut().unwrap_or_else(PoisonError::into_inner).clear();
        self.since = since;
    }

    fn noted(&self, database: Uuid) -> Option<Option<Claiming>> {
        self.claims.lock().unwrap_or_else(PoisonError::into_inner).get(&database).copied()
    }

    fn note(&self, database: Uuid, claiming: Option<Claiming>) {
        self.claims.lock().unwrap_or_else(PoisonError::into_inner).insert(database, claiming);
    }

    fn forget(&mut self, database: Uuid) {
        self.claims.get_mut().unwrap_or_else(PoisonError::into_inner).remove(&database);
    }
}

/// Passive: what the walk for a point that names an object reads. It follows the births that the walk for a reader follows.
struct PointReads<'r, 'a, 'b> {
    reclamation: &'b Reclamation<'r>,
    points: &'b FamilyPoints,
    births: PagedReads<'a, 'b>,
}

impl BirthEdges for PointReads<'_, '_, '_> {
    async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> { self.births.incoming(child).await }

    async fn outgoing_page(
        &self, parent: Uuid, after: Option<&rtdb_blob::ListContinuation>,
    ) -> Result<(Vec<(Uuid, CatalogRoot)>, Option<rtdb_blob::ListContinuation>)> { self.births.outgoing_page(parent, after).await }

    async fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> Result<bool> {
        self.births.shares(root, wanted).await
    }
}

impl ReaderReads for PointReads<'_, '_, '_> {
    /// Whether the last complete point of `database` names the object.
    async fn roots(&self, database: Uuid) -> Result<(Word, bool)> {
        let store = self.reclamation.storage.store().as_ref();
        let disposed = CollectionRecords::new(store).is_disposed(database).await?;
        let roots = current_roots_unbounded(store, database, disposed).await?;
        let word = roots.word();
        let (at, digest) = match self.reclamation.claiming(self.points, database, disposed, &roots.cut.live).await? {
            None => return Ok((word, false)),
            Some(Claiming::Unread) => return Ok((word, true)),
            Some(Claiming::Root(root)) => root,
        };
        match self.births.probes.catalog_contains((database, at, digest), self.births.object).await {
            Err(error) if is_damaged(&error) || birth_page_went(&error) => {
                tracing::warn!(%database, position = at, code = %error.code.name,
                    "Keeping shared objects because the last complete recovery point cannot say what it names");
                self.points.note(database, Some(Claiming::Unread));
                Ok((word, true))
            }
            named => Ok((word, named?)),
        }
    }
}

impl Reachability<'_> {
    /// Whether the evidence of the last refresh shows that `db` has neither a parent nor a child. `false` says nothing.
    fn has_no_relative(&self, db: Uuid) -> bool {
        !self.stream_only && !self.evidence.incoming_birth.contains_key(&db)
            && self.evidence.outgoing_births.get(&db).is_some_and(|births| births.is_empty())
    }
}

impl Reclamation<'_> {
    /// The place from which no complete point of the family of `db` claims `key`, which no current root of it names. `None`
    /// where one does, so `key` stays. `issuers` are the erases that uploaded `key`: a patch can belong to a file that a
    /// descendant wrote after its birth, which no birth catalog names.
    ///
    /// Ask this last, because it withdraws the claim where an erase cannot wait for it any longer.
    pub(super) async fn outlives_points(
        &self, family: &Reachability<'_>, points: &mut FamilyPoints, db: Uuid, issuers: &BTreeSet<Uuid>, key: &ObjectKey,
    ) -> Result<Option<ReadSince>> {
        if !self.storage.store().has_recovery_history() || rtdb_unit_store::unit_name::exclusive_database(key).is_some() {
            return Ok(Some(points.since));
        }
        // Most databases have no relative, and then one answer serves every object of the pass.
        if issuers.is_empty() && family.has_no_relative(db)
            && self.claiming(points, db, family.disposed, &family.root_set.live).await?.is_none()
        {
            return Ok(Some(points.since));
        }
        let mut starts = BTreeSet::from([db]);
        for &issuer in issuers { starts.extend(super::super::erasure::erase_scope(self.storage, issuer).await?); }
        for start in starts {
            loop {
                let mut reads = PointReads {
                    reclamation: self, points: &*points,
                    births: PagedReads { probes: &family.probes, object: key, readers: ReachReaders::Any },
                };
                let Some(member) = super::super::reach::reader_of(&mut reads, start, key).await? else { break };
                let late = match points.late {
                    Some(late) => late,
                    None => {
                        let waits = Collector::over(self.storage, self.time.clone()).waits_for_collection(db).await?;
                        *points.late.insert(waits == Some(true))
                    }
                };
                // A point is withdrawn once. One that still claims the object after that is left to the next pass.
                if step(late, true, true) != Step::Withdraw || !points.withdrawn.insert(member) { return Ok(None); }
                self.withdraw_member_points(member, key).await?;
                points.forget(member);
            }
        }
        Ok(Some(points.since))
    }

    /// The standing claim of `db`, whose current roots are `live`, read once for `points`. A database that ended is not
    /// restored, so its points claim nothing.
    async fn claiming(
        &self, points: &FamilyPoints, db: Uuid, disposed: bool, live: &BTreeSet<CatalogRoot>,
    ) -> Result<Option<Claiming>> {
        if let Some(claiming) = points.noted(db) { return Ok(claiming); }
        let store = self.storage.store();
        let records = CollectionRecords::new(store.as_ref());
        let register = if disposed || records.has_final_retirement(db).await? { None } else { records.read_root_register(db).await? };
        let mut claiming = None;
        if let Some(register) = register && let Some(newest) = register.root_published().max() {
            let inventory = RootInventory::read(store.as_ref(), db, &register).await?;
            claiming = self.standing_claim(db, &Roots::of(db, &inventory, newest, live)).await?.map(|claimed| match claimed {
                Claimed::Point(point) => Claiming::Root(point.root),
                Claimed::Unread => Claiming::Unread,
            });
        }
        points.note(db, claiming);
        Ok(claiming)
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
        if self.last_point(&inventory).await?.is_none() {
            super::super::erasure::ErasureIncident::RecoveryPointLost { database: member, objects: String::new() }
                .raise(self.storage.incidents());
        }
        Ok(())
    }
}
