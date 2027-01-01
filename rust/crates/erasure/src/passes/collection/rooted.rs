//! The evidence that a current root holds an object, on which collection releases the object's upload claims.
//!
//! From the release on nothing but the root keeps the object, and the retirement record of the root that drops it lets it go.

use super::*;

use rtdb_gc::root_custody::{self as custody, Standing};

/// A published root, a birth or a pinned fork root of a current reader names the object. The three readings of this file
/// form one, each from the roots it read itself or that the pass refreshed after it listed the claims.
#[derive(Debug)]
pub(super) struct Rooted(ObjectKey);

impl Rooted {
    pub(super) fn object(&self) -> &ObjectKey { &self.0 }

    pub(super) fn indexed_pack(object: ObjectKey) -> Self { Self(object) }

    pub(super) fn landed(object: ObjectKey) -> Self { Self(object) }

    /// A test's stand-in for an object that no root of its fixture names. Production has no such call.
    #[cfg(test)]
    pub(super) fn assumed(object: ObjectKey) -> Self { Self(object) }
}

pub(super) enum RootCustody {
    Covered(Rooted),
    Held,
    Unheld(Option<ReadSince>),
}

impl Reachability<'_> {
    /// A provisional reader vetoes deletion but cannot take custody of an upload.
    /// Re-open the reader after the walk so a vanished hold leaves a retryable claim.
    pub(super) async fn takes_custody(&self, reader: Uuid, key: &ObjectKey) -> Result<Option<Rooted>> {
        let store = self.reclamation.storage.store().as_ref();
        let disposed = CollectionRecords::new(store).is_disposed(reader).await?;
        let roots = current_roots_unbounded(store, reader, disposed).await?;
        for root in roots.cut.live {
            if custody::reader_takes(
                roots.birth == Some(root), roots.fork_pins.contains(&root), root.0.as_u128(), reader.as_u128(),
                roots.cut.published.contains(&(root.1, root.2)),
            ) && self.probes.catalog_contains(root, key).await? {
                return Ok(Some(Rooted(key.clone())));
            }
        }
        Ok(None)
    }
}

impl Reclamation<'_> {
    /// Those of `candidates` that a published root of `db` names, by the roots that `family` holds.
    pub(super) async fn in_published_roots(
        &self, family: &Reachability<'_>, db: Uuid, mut candidates: BTreeSet<ObjectKey>,
    ) -> Result<Vec<Rooted>> {
        let mut rooted = Vec::new();
        for &(at, digest) in family.root_set.published.iter().rev() {
            if candidates.is_empty() { break; }
            visit_catalog_objects(self.storage, &[db_root(db, at, digest)], Names::Current, &family.probes.cache, |Reached { key, .. }| {
                if candidates.remove(&key) { rooted.push(Rooted(key)); }
                ready(Ok(!candidates.is_empty()))
            }).await?.whole()?;
        }
        Ok(rooted)
    }

    /// Keep the tag on a provisional object so fencing its writer leaves an orphan candidate.
    pub(super) async fn root_custody(&self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey) -> Result<RootCustody> {
        if !key.is_under(&durable_roots::roots_prefix_key(db)?) {
            return Ok(RootCustody::Unheld(None));
        }
        // Descendant birth references and open fork edges can keep a historical root object after
        // the owner's root register has moved past it.
        let store = self.storage.store().as_ref();
        let protected = root_objects::lineage_protected_roots(store, db).await?;
        let protected_since = protected.since();
        let (fork_edge_roots, birth_roots) = protected.into_value();
        let standing = |(at, catalog): RegisteredRoot| custody::standing(
            family.root_set.published.contains(&(at, catalog)), family.root_set.live.contains(&(db, at, catalog)),
            fork_edge_roots.contains(&(at, catalog)), birth_roots.contains(&(at, catalog)),
        );
        self.named_root_custody(family, db, key, protected_since, standing).await
    }

    async fn named_root_custody(
        &self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey, protected_since: ReadSince, standing: impl Fn(RegisteredRoot) -> Standing,
    ) -> Result<RootCustody> {
        // A root that nothing holds can go even when its object cannot be read.
        if let Some(identity) = durable_roots::root_key_identity(db, key)
            && matches!(standing(identity), Standing::Unheld)
        {
            return Ok(RootCustody::Unheld(Some(protected_since)));
        }
        self.stored_root_custody(family, db, key, protected_since, standing).await
    }

    /// The custody of a root object whose name something may hold, by what the store has under it.
    async fn stored_root_custody(
        &self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey, protected_since: ReadSince, standing: impl Fn(RegisteredRoot) -> Standing,
    ) -> Result<RootCustody> {
        let bytes = match self.storage.store().read_object(key, ObjectRead::Fresh).await {
            Ok(bytes) => bytes,
            Err(rtdb_unit_contract::error::Error::MissingObject(_)) => return self.missing_root_custody(family, db, key).await,
            Err(error) => return Err(error.into()),
        };
        self.decode_root_custody(family, db, key, &bytes, protected_since, standing).await
    }

    async fn decode_root_custody(
        &self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey, bytes: &[u8],
        protected_since: ReadSince, standing: impl Fn(RegisteredRoot) -> Standing,
    ) -> Result<RootCustody> {
        let opened = durable_roots::RootObject::stored(db, key, bytes).and_then(|image| Ok((image.decode()?, image)));
        let (decoded, image) = match opened {
            Ok(opened) => opened,
            // A root that is still held keeps its object and the claim on it, and the pass goes on without them.
            Err(error) => {
                tracing::warn!(database = %db, object = %key, code = error.code.name, "A held root object does not open");
                return Ok(RootCustody::Held);
            }
        };
        match decoded {
            rtdb_fold_persisted::durable_roots::ColdRoot::Root(root) =>
                self.opened_root_custody(family, db, key, (root, image), protected_since, standing).await,
            rtdb_fold_persisted::durable_roots::ColdRoot::Fork(_) | rtdb_fold_persisted::durable_roots::ColdRoot::Empty { .. }
            | rtdb_fold_persisted::durable_roots::ColdRoot::Imported(_) => Ok(RootCustody::Covered(Rooted(key.clone()))),
        }
    }

    /// The custody of a root that its object names. A published one covers the object only as the image that the register selects.
    async fn opened_root_custody(
        &self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey, (root, image): (durable_roots::RootRef, durable_roots::ColdImage),
        protected_since: ReadSince, standing: impl Fn(RegisteredRoot) -> Standing,
    ) -> Result<RootCustody> {
        match standing(history_floor::root_identity(&root)) {
            Standing::CheckPublication => self.publication_custody(family, db, key, &root, &image).await,
            Standing::Hold => Ok(RootCustody::Held),
            Standing::Unheld => Ok(RootCustody::Unheld(Some(protected_since))),
        }
    }

    async fn publication_custody(
        &self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey, root: &durable_roots::RootRef, image: &durable_roots::ColdImage,
    ) -> Result<RootCustody> {
        use collection_w50_step::PublicationCheck;
        let store = self.storage.store().as_ref();
        let Some(register) = CollectionRecords::new(store).read_root_register(db).await? else { return Ok(RootCustody::Held) };
        let binding = registered_image(&register, root, image).map(|entry| entry.object().is_some());
        match collection_w50_step::publication_check(register.epoch, family.root_set.registered_epoch, binding) {
            PublicationCheck::Hold => Ok(RootCustody::Held),
            PublicationCheck::Covered => Ok(RootCustody::Covered(Rooted(key.clone()))),
            PublicationCheck::Inventory => self.inventory_custody(db, key, root, &register).await,
        }
    }

    async fn inventory_custody(
        &self, db: Uuid, key: &ObjectKey, root: &durable_roots::RootRef, register: &RootRegister,
    ) -> Result<RootCustody> {
        let inventory = RootInventory::at(self.storage.store().as_ref(), db, register, Some(history_floor::root_identity(root))).await?;
        if inventory.selected().map(|(_, held)| held) != Some(root) { return Ok(RootCustody::Held); }
        Ok(RootCustody::Covered(Rooted(key.clone())))
    }

    /// The custody of a root object that the store does not have. That it is absent says nothing about who needs it, so the name
    /// of a root that is held stays open and a copy can be put back. One name goes: that of an upload that never arrived, or
    /// was beaten, where another object holds the same root.
    async fn missing_root_custody(&self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey) -> Result<RootCustody> {
        let Some(root) = durable_roots::root_key_identity(db, key) else {
            // A birth root is needed until the database publishes one of its own.
            return Ok(if family.root_set.published.is_empty() { RootCustody::Held } else { RootCustody::Unheld(None) });
        };
        self.missing_registered_custody(family, db, key, root).await
    }

    /// The custody of a missing root object whose name tells the root.
    async fn missing_registered_custody(
        &self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey, root: RegisteredRoot,
    ) -> Result<RootCustody> {
        let store = self.storage.store().as_ref();
        // The register is read after the object was found missing. A root that is not published can still wait for its upload.
        let Some(register) = self.published_register(family, db, root).await? else { return Ok(RootCustody::Held) };
        let inventory = RootInventory::at(store, db, &register, Some(root)).await?;
        if inventory.selected().is_some() { return Ok(RootCustody::Unheld(None)); }
        // A root leaves the register before its object goes, so one that still stands there has lost its object. A damaged copy
        // is told where it is read.
        if inventory.unopened(db, Some(root)).is_none() {
            self.report_missing_publication(family, db, key, root).await?;
        }
        Ok(RootCustody::Held)
    }

    async fn published_register(&self, family: &Reachability<'_>, db: Uuid, root: RegisteredRoot) -> Result<Option<RootRegister>> {
        let register = CollectionRecords::new(self.storage.store().as_ref()).read_root_register(db).await?;
        Ok(register.filter(|register| custody::still_published(
            register.epoch, family.root_set.registered_epoch, register.root_published().any(|published| published == root),
        )))
    }

    async fn report_missing_publication(&self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey, root: RegisteredRoot) -> Result<()> {
        if self.published_register(family, db, root).await?.is_some() {
            crate::passes::erasure::ErasureIncident::LostObjectNeeded { database: db, object: key.clone(), recovery_point: false }.raise(self.storage.incidents());
        }
        Ok(())
    }
}
