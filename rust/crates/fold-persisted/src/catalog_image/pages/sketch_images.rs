//! The sketch pages a catalog image names, each as one replica holds it, by table oid.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use imbl::OrdMap;
use rtdb_unit_contract::key::ObjectKey;
use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_storage_encoding::object::{ObjectName, ObjectRef, ObjectSpace},
};
use serde::{Deserialize, Serialize};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_list;
#[path = "sketch_images_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sketch_images_step;
use sketch_images_step::{Holding, Renaming};

use super::{BoundedCatalog, PageRef, PageStore, RootImage, corrupt, decode, encode, encoded, page_key};
use rtdb_catalog::TableCatalog;
use crate::catalog_image::decision::PageAllocation;

/// One table's sketch page as this replica holds it.
/// A root names a sketch page by the digest of its bytes as stored, sealed, which only the writer that stores it
/// learns, so that the digest confirms no guess at the registers once an erase punctures the page.
/// A replica that installed a root after an erase punctured the page cannot read the table's sketches, and holds none
/// for it, until a clear of the sketches it folds or a root it adopts the page from gives it one it reads.
#[derive(Clone, Debug)]
pub(super) enum SketchImage {
    /// The page as stored, and the plaintext the registry's sketches of the table encode to.
    Held { page: PageRef, bytes: Bytes },
    /// The page, punctured before this replica read it.
    Punctured(PageRef),
    /// A page named since the root this replica last folded, not yet stored, so no replica knows its digest: the
    /// writer learns it as it stores the page, and every replica takes it from the root that names the page when it
    /// folds that root's `RootPublish`. `bytes` is the plaintext, or `None` where this replica cannot read the sketches.
    Unsealed { name: ObjectName, bytes: Option<Bytes> },
}

impl SketchImage {
    pub(super) fn page(&self) -> Option<PageRef> {
        match self {
            Self::Held { page, .. } | Self::Punctured(page) => Some(*page),
            Self::Unsealed { .. } => None,
        }
    }
    fn holding(&self) -> Holding {
        match self {
            Self::Held { .. } => Holding::Stored,
            Self::Punctured(_) => Holding::Punctured,
            Self::Unsealed { bytes: Some(_), .. } => Holding::Named,
            Self::Unsealed { bytes: None, .. } => Holding::Unencodable,
        }
    }
    fn name(&self) -> ObjectName {
        match self {
            Self::Held { page, .. } | Self::Punctured(page) => page.name,
            Self::Unsealed { name, .. } => *name,
        }
    }
    /// What the registry's sketches of the table encode to, where this replica can read them.
    fn plaintext(&self) -> Option<Bytes> {
        match self {
            Self::Held { bytes, .. } => Some(bytes.clone()),
            Self::Punctured(_) => None,
            Self::Unsealed { bytes, .. } => bytes.clone(),
        }
    }
    fn readable(&self) -> bool { sketch_images_step::is_readable(self.holding()) }
    fn pending(&self) -> bool { sketch_images_step::is_pending(self.holding()) }
}

/// Every table holding sketches or whose sketches this replica cannot read, with its sketch page.
#[derive(Clone, Debug, Default)]
pub(super) struct SketchImages(OrdMap<u32, SketchImage>);

impl SketchImages {
    pub(super) async fn load(store: &PageStore, references: Vec<(u32, PageRef)>, fetches: usize)
        -> Result<(Self, BTreeMap<u32, BTreeMap<String, Vec<u8>>>)>
    {
        let read: Vec<(u32, (SketchImage, BTreeMap<String, Vec<u8>>))> = {
            use futures::{StreamExt as _, TryStreamExt as _};
            futures::stream::iter(references.into_iter().map(|(oid, page)| async move { Ok::<_, Anomaly>((oid, read_sketch_page(store, page).await?)) }))
                .buffer_unordered(fetches).try_collect().await?
        };
        let mut sketches = Self::default();
        let mut hlls_by_oid = BTreeMap::new();
        for (oid, (image, hlls)) in read {
            sketches.insert(oid, image);
            hlls_by_oid.insert(oid, hlls);
        }
        Ok((sketches, hlls_by_oid))
    }

    /// Names a new sketch page for each table whose sketches changed since `previous`, as its generation counts them,
    /// in registry order and ahead of the stats page, so that a replica that cannot read the table's sketches names exactly
    /// the pages its writer names. A table whose sketches were cleared since holds only what it took after the clear,
    /// which every replica reads alike; one whose sketches went or that holds none names no page.
    /// A named page is unsealed until its writer stores it or a root that names it gives its digest.
    /// The registry holds no sketch of a table whose page this replica cannot read.
    /// A table whose oid was renewed since `previous` takes its page across to the new oid as it is, held, punctured or
    /// unsealed, so a root names the sketches the registry still holds and every replica names the same page.
    pub(super) fn rename(&mut self, previous: &TableCatalog, registry: &TableCatalog, root: &mut RootImage) -> PageAllocation<Option<TableCatalog>> {
        let mut schema: Option<TableCatalog> = None;
        self.carry_renewed(previous, registry);
        self.keep_counted(registry);
        for entry in registry.entries() {
            let (oid, table) = (entry.oid, &entry.table);
            let Some(meta) = registry.metadata(table) else { continue };
            let before = previous.metadata(table).map(|meta| meta.sketched).unwrap_or_default();
            let (changed, cleared) = (meta.sketched != before, meta.sketched.cleared_since(before));
            let (unreadable, empty) = (self.is_unreadable(oid), meta.hlls.is_empty());
            self.rename_page(oid, sketch_images_step::renaming(changed, unreadable, cleared, empty), &meta.hlls, root)?;
            if sketch_images_step::forgets(changed, unreadable, cleared, empty) {
                schema.get_or_insert_with(|| (*registry).clone()).set_hlls(table, BTreeMap::new());
            }
        }
        Ok(schema)
    }

    /// Takes the page of each table whose oid was renewed since `previous` across to the new oid.
    fn carry_renewed(&mut self, previous: &TableCatalog, registry: &TableCatalog) {
        for entry in registry.entries() {
            let held = previous.entry(&entry.table).map(|held| held.oid);
            let Some(was) = sketch_images_step::renewed_from(held, entry.oid) else { continue };
            if let Some(image) = self.remove(&was) { self.insert(entry.oid, image); }
        }
    }

    /// Drops the page of each table that `registry` counts nothing of.
    fn keep_counted(&mut self, registry: &TableCatalog) {
        let counted: BTreeSet<u32> = registry.entries().filter(|entry| registry.metadata(&entry.table).is_some())
            .map(|entry| entry.oid).collect();
        self.retain(|oid| counted.contains(&oid));
    }

    fn rename_page(
        &mut self, oid: u32, renaming: Renaming, hlls: &BTreeMap<String, Vec<u8>>, root: &mut RootImage,
    ) -> PageAllocation<()> {
        match renaming {
            Renaming::Keep => {}
            Renaming::Drop => { self.remove(&oid); }
            Renaming::Blank => self.insert(oid, SketchImage::Unsealed { name: root.next_name()?, bytes: None }),
            Renaming::Encode => {
                let bytes = encoded(encode(&SketchPage { hlls: hlls.clone() }));
                self.insert(oid, SketchImage::Unsealed { name: root.next_name()?, bytes: Some(bytes) });
            }
        }
        Ok(())
    }

    fn is_unreadable(&self, oid: u32) -> bool { self.0.get(&oid).is_some_and(|image| !image.readable()) }

    #[cfg(test)]
    pub(super) fn get(&self, oid: &u32) -> Option<&SketchImage> { self.0.get(oid) }

    pub(super) fn insert(&mut self, oid: u32, image: SketchImage) { self.0.insert(oid, image); }

    fn remove(&mut self, oid: &u32) -> Option<SketchImage> { self.0.remove(oid) }

    fn retain(&mut self, keep: impl Fn(u32) -> bool) {
        let gone: Vec<u32> = self.0.keys().copied().filter(|oid| !keep(*oid)).collect();
        for oid in gone { self.0.remove(&oid); }
    }

    pub(super) fn localize(&mut self, root: &mut RootImage) -> PageAllocation<()> {
        let own = ObjectSpace::from(root.database_id);
        let inherited: Vec<_> = self.0.iter()
            .filter(|(_, image)| sketch_images_step::differs(image.page().map(|page| page.name.space == own)))
            .map(|(&oid, image)| (oid, image.plaintext())).collect();
        for (oid, bytes) in inherited {
            self.insert(oid, SketchImage::Unsealed { name: root.next_name()?, bytes });
        }
        Ok(())
    }

    pub(super) fn shift_fresh(
        &self,
        is_fresh: &impl Fn(&ObjectName) -> bool,
        shift_name: &impl Fn(ObjectName) -> Result<ObjectName>,
    ) -> Result<Self> {
        let mut next = Self::default();
        for (&oid, image) in self.0.iter() {
            let name = image.name();
            let shifted = if is_fresh(&name) {
                SketchImage::Unsealed { name: shift_name(name)?, bytes: image.plaintext() }
            } else {
                image.clone()
            };
            next.insert(oid, shifted);
        }
        Ok(next)
    }

    /// The stored pages, punctured or not.
    pub(super) fn pages(&self) -> impl Iterator<Item = PageRef> + '_ { self.0.values().filter_map(SketchImage::page) }

    pub(super) fn page(&self, oid: u32) -> Option<PageRef> { self.0.get(&oid).and_then(SketchImage::page) }

    /// The tables whose sketch page this replica cannot read: one an erase punctured, or one changed since.
    pub(super) fn unreadable(&self) -> impl Iterator<Item = u32> + '_ {
        self.0.iter().filter(|(_, image)| !image.readable()).map(|(oid, _)| *oid)
    }

    /// Whether any page is not held as stored: named since the last root, or punctured.
    pub(super) fn adopts(&self) -> bool { self.0.values().any(|image| sketch_images_step::awaits_root(image.holding())) }

    /// The tables whose sketches changed since their page was punctured, which this replica cannot encode.
    pub(super) fn pending(&self) -> impl Iterator<Item = u32> + '_ {
        self.0.iter().filter(|(_, image)| image.pending()).map(|(oid, _)| *oid)
    }

    /// The top page's entry for each page, every one of which must be stored.
    pub(super) fn top(&self) -> Result<Vec<TopSketch>> {
        self.0.iter().map(|(oid, image)| {
            let page = image.page().ok_or_else(|| Anomaly::from_code(crate::errors::SKETCH_UNSEALED,
                format!("Table oid {oid}'s sketch page is not stored yet, so its root has no digest for it")))?;
            Ok(TopSketch { oid: *oid, page })
        }).collect()
    }

    /// These pages with each unsealed one stored through `store` and named by the digest of its bytes as stored.
    /// A table whose sketches this replica cannot read refuses `rtdb.catalog/sketch-unreadable`.
    pub(super) async fn sealed(&self, store: &UnitStore) -> Result<Self> {
        let mut next = self.clone();
        for (oid, image) in self.0.iter() {
            let SketchImage::Unsealed { name, bytes } = image else { continue };
            let bytes = bytes.clone().ok_or_else(|| Anomaly::from_code(crate::errors::SKETCH_UNREADABLE,
                format!("Table oid {oid}'s sketch page changed since it was punctured, and this replica cannot encode it")))?;
            let digest = crate::catalog_image::put_page(store, page_key(name)?, bytes.clone()).await?.sha256;
            next.0.insert(*oid, SketchImage::Held { page: PageRef { name: *name, digest }, bytes });
        }
        Ok(next)
    }

    /// These pages with each one not held as stored replaced by the checked top page for its table, where that page is the
    /// one held or named and, where this replica reads the table's sketches, opens to the same plaintext; with the
    /// sketches each adopted page holds, by oid.
    async fn adopted(&self, store: &PageStore, pages: Vec<TopSketch>)
        -> Result<(Self, Vec<(u32, BTreeMap<String, Vec<u8>>)>)> {
        let named: BTreeMap<u32, PageRef> = pages.into_iter().map(|sketch| (sketch.oid, sketch.page)).collect();
        let mut next = self.clone();
        let mut hlls_by_oid = Vec::new();
        for (oid, image) in self.0.iter() {
            let Some(page) = named.get(oid).copied() else { continue };
            if !sketch_images_step::takes_page(image.holding(), image.page() == Some(page), image.name() == page.name) { continue; }
            let (adopted, hlls) = read_sketch_page(store, page).await?;
            let same = image.plaintext().zip(adopted.plaintext()).map(|(held, read)| held == read);
            if sketch_images_step::differs(same) { continue; }
            hlls_by_oid.push((*oid, hlls));
            next.0.insert(*oid, adopted);
        }
        Ok((next, hlls_by_oid))
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct TopSketch {
    pub(super) oid: u32,
    pub(super) page: PageRef,
}

/// One table's column sketches, keyed by column name.
/// A sketch's registers are a function of the column's hashed values, so they are held in a sealed unit of their own.
#[derive(Serialize, Deserialize)]
pub(super) struct SketchPage {
    pub(super) hlls: BTreeMap<String, Vec<u8>>,
}

/// The sketch page `page`, as this replica holds it, with the sketches it reads there: none where an erase punctured it.
/// The page is checked against the digest of its bytes as stored, which is what its root commits to.
async fn read_sketch_page(store: &PageStore, page: PageRef) -> Result<(SketchImage, BTreeMap<String, Vec<u8>>)> {
    let expected = rtdb_store::ExpectedObject { sha256: page.digest, length: None };
    match store.objects.read_object(&store.key(page)?, ObjectRead::Sealed(&expected)).await {
        Ok(bytes) => {
            let bytes = match &store.memory {
                Some(memory) => memory.retain_sketch(bytes)?,
                None => bytes,
            };
            let SketchPage { hlls } = decode(&bytes)?;
            if hlls.is_empty() { return Err(corrupt("A sketch page holds no sketch")); }
            Ok((SketchImage::Held { page, bytes }, hlls))
        }
        Err(rtdb_unit_contract::error::Error::KeyPunctured { .. }) => Ok((SketchImage::Punctured(page), BTreeMap::new())),
        Err(error) => Err(error.into()),
    }
}

impl crate::sketch::SketchCatalog for BoundedCatalog {
    fn reached_sketch(
        &self, table: &TableRef, issuer: rtdb_storage_encoding::coord::SpaceId, position: rtdb_storage_encoding::coord::Version, t_e: Timestamp,
    ) -> Result<Option<ObjectKey>> {
        let Some(oid) = self.table_catalog().entry(table).map(|entry| entry.oid) else { return Ok(None); };
        let own = self.database_id() == issuer;
        let undropped = self.undropped_oids(std::slice::from_ref(table), t_e).contains(&oid);
        if !sketch_images_step::may_hold_erased(own, self.at() < position, undropped) { return Ok(None); }
        self.sketch_page_key(oid)
    }
}

impl BoundedCatalog {
    /// The object key of the sketch page this image names for the table `oid`, if it names one.
    pub fn sketch_page_key(&self, oid: u32) -> Result<Option<ObjectKey>> {
        self.sketches.page(oid).map(|page| self.store.key(page)).transpose()
    }

    /// Whether this replica holds a table's sketch page it cannot read: one an erase punctured, or one changed since.
    #[cfg(test)]
    pub fn sketches_unavailable(&self) -> bool { self.sketches.unreadable().next().is_some() }

    /// Whether this image names a sketch page it does not hold as stored: one named since its last root, whose digest
    /// its writer learns as it stores it, or one an erase punctured. Such an image takes those pages from the root that
    /// names them before it is compared with that root ([`BoundedCatalog::for_publication`]).
    pub fn adopts_sketches(&self) -> bool { self.sketches.adopts() }

    /// The tables whose sketches a writer drops before it publishes a root: those `erased` names past their last drop,
    /// those that may hold a value of a closed unit that no entry names ([`TableCatalog::unnamed_sketches`]), where
    /// `undone` marks the newest restore and `earlier` the tables whose name an earlier table had, and those whose sketch
    /// page this replica cannot read, which it could not encode the next change of.
    pub fn sketch_drops(
        &self, erased: &rtdb_fold_core::erasure::LineageErasures, undone: Option<rtdb_storage_encoding::coord::Version>,
        earlier: impl Fn(&TableRef) -> bool,
    ) -> Vec<rtdb_format::catalog::entry::DroppedSketches> {
        let named = self.schema.sketch_drops(|table| erased.inherited_t_e(table)).iter().map(|drop| (drop.oid, drop.through)).collect();
        let erase = erased.newest_erase().filter(|_| erased.has_closed_units());
        let unnamed: Vec<u32> = erase.into_iter()
            .flat_map(|t_e| self.schema.unnamed_sketches(t_e, undone, &earlier)).map(|entry| entry.oid).collect();
        let unreadable: Vec<u32> = self.sketches.unreadable().collect();
        let mut drops = drop_list::sketch_drops(named, &unnamed, erase.map_or(0, |t_e| t_e.0), &unreadable);
        drops.sort_by_key(|(oid, _)| *oid);
        drops.into_iter().map(|(oid, through)| rtdb_format::catalog::entry::DroppedSketches { oid, through }).collect()
    }

    /// This image with each sketch page named since its last root stored through `store`, and named by the digest of
    /// its bytes as stored: what a writer does before it writes the root that names them.
    /// A page that already holds the same plaintext, stored by an earlier attempt at the same root, keeps its digest.
    /// A table whose sketches this replica cannot read refuses `rtdb.catalog/sketch-unreadable`: a writer drops those
    /// sketches before it cuts a root.
    pub async fn with_sealed_sketches(&self, store: &UnitStore) -> Result<Self> {
        Ok(Self { sketches: self.sketches.sealed(store).await?, ..self.clone() })
    }

    /// Prepare a private candidate from a single authenticated top. Never take a
    /// sketch from a different name or a conflicting legible plaintext.
    /// The caller compares both digests before installing any part of it.
    pub(super) async fn with_publication_pages(&self, base: u64, root: ObjectRef) -> Result<Option<Self>> {
        let (top, _) = match self.store.read_top(PageRef::from(root)).await {
            // A removal takes the key of the page before the page.
            Err(error) if error.code.is_one_of(&[rtdb_unit_contract::error::MISSING_OBJECT, rtdb_unit_contract::error::UNIT_UNREADABLE]) => return Err(Anomaly::from_code(
                crate::errors::ROOT_COLLECTED, "The page of a published root was collected before this replay reached its record",
            )),
            read => read?,
        };
        let Some(shift) = rtdb_catalog::page_names::readback::published_shift(base, self.next_page(), top.next_page) else {
            return Ok(None);
        };
        let mut next = self.with_shifted_fresh_pages(base, shift).await?;
        next.root.salt = top.salt;
        if next.adopts_sketches() { next = next.with_adopted_sketches(top.sketches).await?; }
        Ok(Some(next))
    }

    /// This image with each page not held as stored taken from `pages`, and the sketches that those pages hold.
    async fn with_adopted_sketches(mut self, pages: Vec<TopSketch>) -> Result<Self> {
        let (sketches, adopted) = self.sketches.adopted(&self.store, pages).await?;
        let schema = Arc::make_mut(&mut self.schema);
        for (oid, hlls) in adopted {
            if let Some(table) = schema.table_of(oid).cloned() {
                schema.set_hlls(&table, hlls);
            }
        }
        self.sketches = sketches;
        Ok(self)
    }

    /// Whether this replica folded a change of a table's sketches since their page was punctured, whose page it cannot
    /// encode, so cannot store, until it takes the page from a root.
    pub fn sketches_pending(&self) -> bool {
        self.sketches.pending().next().is_some()
    }

    /// This catalog with the sketches of each table whose sketch page it cannot encode cleared, as an erase clears them.
    pub fn without_pending_sketches(&self) -> Result<Self> {
        let mut registry = (*self.schema).clone();
        for oid in self.sketches.pending() {
            if let Some(table) = self.schema.table_of(oid) { registry = registry.without_sketches(table); }
        }
        self.with_table_catalog(Arc::new(registry))
    }

    /// The oids of the tables among `tables` whose sketches this catalog took before it dropped them for an erase
    /// admitted at `t_e`: those whose sketch page it names may hold that erase's values. A table whose last
    /// `SketchesDropped` covers `t_e` was sketched again only from rows applied after it.
    pub fn undropped_oids(&self, tables: &[TableRef], t_e: Timestamp) -> BTreeSet<u32> {
        tables.iter().filter_map(|table| {
            let entry = self.schema.entry(table)?;
            let predate = self.schema.metadata(table).map(|meta| meta.sketches_predate(t_e));
            sketch_images_step::sketched_before(predate).then_some(entry.oid)
        }).collect()
    }
}
