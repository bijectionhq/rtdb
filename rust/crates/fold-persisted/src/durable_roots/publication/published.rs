//! The cut of a published root. Its fields are private to this module, so only the two reads of the root register
//! below make one.

use rtdb_log::DurableRoot;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_catalog::publish::RootPublish;
use rtdb_reclaim_ledger::collection::{CollectionRecords, PublishedRoot, RootRegister, TrimEvidence};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

use super::super::root_identity::{
    owned_by, publication_checks, publication_order, publication_query, registered_cut, trim_checkpoint,
};
use super::super::{ColdImage, RootCut, RootNamed, malformed, object_keys_at, own_cut, select_listed};

/// The cut of a root its database published. Both constructors read the root register, so a root object that is
/// only certified (its `RootPublish` overtaken by an erase, or lost with its writer) never becomes one: such an object is
/// listed like any other, but leaves with its writer epoch's upload tag. A live writer trims its log to no other root.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PublishedCut {
    cut: RootCut,
    catalog: [u8; 32],
}

impl PublishedCut {
    /// The cut of `db`'s root `publish` names, stated by the object of exactly that publication. `None` while the
    /// register does not record the root as published, and when its object is absent.
    pub async fn of(store: &UnitStore, db: Uuid, publish: &RootPublish) -> Result<Option<Self>> {
        let Some(register) = CollectionRecords::new(store).read_root_register(db).await? else { return Ok(None) };
        let root = (publish.through.0, publish.root);
        let Some(entry) = register.publication(root) else { return Ok(None) };
        Ok(Self::carried_image(store, db, entry, RootNamed::Publication(publish), Err).await?.map(|(cut, _)| cut))
    }

    /// The newest published root whose object opens. A trim can name an older root or none, so an object that does not open
    /// is passed over.
    pub async fn newest(store: &UnitStore, db: Uuid) -> Result<Option<Self>> {
        let Some(register) = CollectionRecords::new(store).read_root_register(db).await? else { return Ok(None) };
        let mut roots: Vec<_> = register.published_objects().collect();
        roots.sort_unstable_by_key(|entry| publication_order(entry.root().0));
        for entry in roots {
            if let Some((published, _)) = Self::carried_image(store, db, entry, RootNamed::Catalog(entry.root().1), |_| Ok(())).await? {
                return Ok(Some(published));
            }
        }
        Ok(None)
    }

    /// The newest published root image at or below `through` whose object opens. Only entries covered in the root
    /// register qualify (never pending uploads whose publication may not have landed on the log).
    pub async fn newest_image_through(store: &UnitStore, db: Uuid, through: Lsn) -> Result<Option<ColdImage>> {
        let Some(register) = CollectionRecords::new(store).read_root_register(db).await? else { return Ok(None) };
        let mut roots: Vec<_> = register
            .published_objects()
            .filter(|entry| entry.root().0 <= through.0)
            .collect();
        roots.sort_unstable_by_key(|entry| publication_order(entry.root().0));
        for entry in roots {
            if let Some((_, image)) = Self::carried_image(store, db, entry, RootNamed::Catalog(entry.root().1), |_| Ok(())).await? {
                return Ok(Some(image));
            }
        }
        Ok(None)
    }

    /// Resolve the applied publication or an entry enumerated from this register. `damaged` judges an object of it that
    /// does not open, where no other object answers.
    async fn carried_image(
        store: &UnitStore, db: Uuid, entry: PublishedRoot<'_>, named: RootNamed<'_>,
        damaged: impl FnOnce(Anomaly) -> Result<()>,
    ) -> Result<Option<(Self, ColdImage)>> {
        let root = entry.root();
        let through = Lsn(root.0);
        let keys = object_keys_at(store, db, through).await?;
        let (selector, recheck) = publication_checks(named, entry.object().map(RootNamed::Object));
        let (image, error) = select_listed(store, db, keys, Some(selector), None).await?.or_older();
        let Some(image) = image else {
            error.map_or(Ok(()), damaged)?;
            return Ok(None);
        };
        // Only an object digest displaced the publication predicate during selection.
        if let Some(publication) = recheck && !publication.names(&image)? { return Ok(None); }
        let Some(cut) = own_cut(&image, through)?.copied() else { return Ok(None) };
        if !owned_by(db.as_u128(), Some(cut.database.as_u128())) {
            return Err(malformed("a published root is on a cut of another database"));
        }
        Ok(Some((Self { cut, catalog: root.1 }, image)))
    }

    /// What the ledger's trim decision checks against the register, where the log goes on from exactly this root.
    pub fn trim_evidence(&self, root: DurableRoot) -> Option<TrimEvidence> {
        let checkpoint = trim_checkpoint(RootCut::installed(&root) == self.cut, root)?;
        Some(TrimEvidence::Published { catalog: self.catalog, checkpoint })
    }
}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {
impl PublishedCut {
    pub closed spec fn selected(self) -> RootCut { self.cut }

    pub closed spec fn catalog_digest(self) -> [u8; 32] { self.catalog }

    pub open spec fn admitted(self, register: &RootRegister) -> bool {
        match register.lookup((self.selected().through.0, self.catalog_digest())) {
            None => false,
            Some(None) => true,
            Some(Some(seal)) => seal == self.selected().digest,
        }
    }
}
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl PublishedCut {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures *out == self.selected()))]
    pub fn cut(&self) -> &RootCut { &self.cut }

    /// Recheck this database's current registration before retirement.
    /// The register names the catalog, while the cut hashes the
    /// entire encoded root containing it. Both came from the selected object.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out == if self.admitted(register) { Some(self.selected()) } else { None },
    ))]
    pub fn still_published(&self, register: &RootRegister) -> Option<RootCut> {
        let (root, image) = publication_query(self.cut.through.0, self.catalog, &self.cut.digest);
        registered_cut(self.cut, register.published_image(root, image))
    }
}
