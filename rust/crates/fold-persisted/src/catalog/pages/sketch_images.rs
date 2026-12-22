//! The sketch pages a catalog image names, each as one replica holds it, by table oid.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use rtdb_layout::FIXED;
use rtdb_unit_store::unit_name::UnitName;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use imbl::OrdMap;
use rtdb_blob::key::ObjectKey;
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp}, rtdb_value::object::{ObjectName, ObjectRef, ObjectSpace}};
use serde::{Deserialize, Serialize};

use super::{BoundedCatalog, PageRef, PageStore, RootImage, corrupt, decode, encode, page_key};
use rtdb_catalog::TableCatalog;
use crate::catalog::decision::PageAllocation;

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
    fn readable(&self) -> bool { matches!(self, Self::Held { .. } | Self::Unsealed { bytes: Some(_), .. }) }
    fn pending(&self) -> bool { matches!(self, Self::Unsealed { bytes: None, .. }) }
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
        for entry in registry.entries() {
            let Some(was) = previous.entry(&entry.table).map(|held| held.oid).filter(|was| *was != entry.oid) else { continue };
            if let Some(image) = self.remove(&was) { self.insert(entry.oid, image); }
        }
        let counted: BTreeSet<u32> = registry.entries().filter(|entry| registry.metadata(&entry.table).is_some())
            .map(|entry| entry.oid).collect();
        self.retain(|oid| counted.contains(&oid));
        for entry in registry.entries() {
            let (oid, table) = (entry.oid, &entry.table);
            let Some(meta) = registry.metadata(table) else { continue };
            let before = previous.metadata(table).map(|meta| meta.sketched).unwrap_or_default();
            let unreadable = self.0.get(&oid).is_some_and(|image| !image.readable());
            if meta.sketched == before {
                if unreadable && !meta.hlls.is_empty() {
                    schema.get_or_insert_with(|| (*registry).clone()).set_hlls(table, BTreeMap::new());
                }
                continue;
            }
            if unreadable && !meta.sketched.cleared_since(before) {
                let name = root.next_name()?;
                self.insert(oid, SketchImage::Unsealed { name, bytes: None });
                if !meta.hlls.is_empty() {
                    schema.get_or_insert_with(|| (*registry).clone()).set_hlls(table, BTreeMap::new());
                }
            } else if meta.hlls.is_empty() {
                self.remove(&oid);
            } else {
                let bytes = encode(&SketchPage { hlls: meta.hlls.clone() }).expect("catalog pages are plain data and always encode");
                let name = root.next_name()?;
                self.insert(oid, SketchImage::Unsealed { name, bytes: Some(bytes) });
            }
        }
        Ok(schema)
    }

    #[cfg(test)]
    pub(super) fn get(&self, oid: &u32) -> Option<&SketchImage> { self.0.get(oid) }

    pub(super) fn insert(&mut self, oid: u32, image: SketchImage) { self.0.insert(oid, image); }

    fn remove(&mut self, oid: &u32) -> Option<SketchImage> { self.0.remove(oid) }

    fn retain(&mut self, keep: impl Fn(u32) -> bool) {
        let gone: Vec<u32> = self.0.keys().copied().filter(|oid| !keep(*oid)).collect();
        for oid in gone { self.0.remove(&oid); }
    }

    pub(super) fn localize(&mut self, root: &mut RootImage) -> PageAllocation<()> {
        let inherited: Vec<_> = self.0.iter().filter_map(|(&oid, image)| {
            let page = image.page()?;
            if page.name.space == ObjectSpace::from(root.database_id) { return None; }
            let bytes = match image {
                SketchImage::Held { bytes, .. } => Some(bytes.clone()),
                _ => None,
            };
            Some((oid, bytes))
        }).collect();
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
            let shifted = match image {
                SketchImage::Unsealed { name, bytes } if is_fresh(name) => {
                    SketchImage::Unsealed { name: shift_name(*name)?, bytes: bytes.clone() }
                }
                SketchImage::Held { page, bytes } if is_fresh(&page.name) => {
                    SketchImage::Unsealed { name: shift_name(page.name)?, bytes: Some(bytes.clone()) }
                }
                SketchImage::Punctured(page) if is_fresh(&page.name) => {
                    SketchImage::Unsealed { name: shift_name(page.name)?, bytes: None }
                }
                _ => image.clone(),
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
    pub(super) fn adopts(&self) -> bool { self.0.values().any(|image| !matches!(image, SketchImage::Held { .. })) }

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
            let digest = store.put_unit(&UnitName::new(page_key(name)?)?, &FIXED, bytes.clone()).await?.sha256;
            next.0.insert(*oid, SketchImage::Held { page: PageRef { name: *name, digest }, bytes });
        }
        Ok(next)
    }

    /// These pages with each one not held as stored replaced by the page `root` names for its table, where that page is the
    /// one held or named and, where this replica reads the table's sketches, opens to the same plaintext; with the
    /// sketches each adopted page holds, by oid.
    async fn adopted(&self, store: &PageStore, root: ObjectRef)
        -> Result<(Self, Vec<(u32, BTreeMap<String, Vec<u8>>)>)> {
        let super::root::CheckedTop { top, .. } = store.checked_top(PageRef::from(root)).await?;
        let named: BTreeMap<u32, PageRef> = top.sketches.into_iter().map(|sketch| (sketch.oid, sketch.page)).collect();
        let mut next = self.clone();
        let mut hlls_by_oid = Vec::new();
        for (oid, image) in self.0.iter() {
            let Some(page) = named.get(oid).copied() else { continue };
            let held = match image {
                SketchImage::Held { .. } => continue,
                SketchImage::Punctured(held) if *held == page => None,
                SketchImage::Unsealed { name, bytes } if *name == page.name => bytes.as_ref(),
                SketchImage::Punctured(_) | SketchImage::Unsealed { .. } => continue,
            };
            let (adopted, hlls) = read_sketch_page(store, page).await?;
            if let (Some(held), SketchImage::Held { bytes, .. }) = (held, &adopted) && held != bytes { continue; }
            hlls_by_oid.push((*oid, hlls));
            next.0.insert(*oid, adopted);
        }
        Ok((next, hlls_by_oid))
    }

    /// These pages holding each page `sealed` stores where these name the same page unstored with the same plaintext.
    pub(super) fn sealed_as(&self, sealed: &SketchImages) -> Self {
        let mut next = self.clone();
        for (oid, image) in self.0.iter() {
            let SketchImage::Unsealed { name, bytes: Some(bytes) } = image else { continue };
            if let Some(SketchImage::Held { page, bytes: stored }) = sealed.0.get(oid)
                && page.name == *name && stored == bytes
            {
                next.0.insert(*oid, SketchImage::Held { page: *page, bytes: stored.clone() });
            }
        }
        next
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
            let SketchPage { hlls } = decode(&bytes)?;
            if hlls.is_empty() { return Err(corrupt("A sketch page holds no sketch")); }
            Ok((SketchImage::Held { page, bytes }, hlls))
        }
        Err(rtdb_blob::error::Error::KeyPunctured { .. }) => Ok((SketchImage::Punctured(page), BTreeMap::new())),
        Err(error) => Err(error.into()),
    }
}

impl crate::sketch::SketchCatalog for BoundedCatalog {
    fn reached_sketch(
        &self, table: &TableRef, issuer: rtdb_value::coord::SpaceId, position: rtdb_value::coord::Version, t_e: Timestamp,
    ) -> Result<Option<ObjectKey>> {
        let Some(oid) = self.table_catalog().entry(table).map(|entry| entry.oid) else { return Ok(None); };
        let undropped = if self.database_id() != issuer {
            self.undropped_oids(std::slice::from_ref(table), t_e).contains(&oid)
        } else {
            self.at() < position
        };
        if !undropped { return Ok(None); }
        self.sketch_page_key(oid)
    }
}

impl BoundedCatalog {
    /// The object key of the sketch page this image names for the table `oid`, if it names one.
    pub fn sketch_page_key(&self, oid: u32) -> Result<Option<ObjectKey>> {
        self.sketches.page(oid).map(|page| self.store.key(page)).transpose()
    }

    /// Whether this replica holds a table's sketch page it cannot read: one an erase punctured, or one changed since.
    pub fn sketches_unavailable(&self) -> bool { self.sketches.unreadable().next().is_some() }

    /// Whether this image names a sketch page it does not hold as stored: one named since its last root, whose digest
    /// its writer learns as it stores it, or one an erase punctured. Such an image takes those pages from the root that
    /// names them before it is compared with that root ([`BoundedCatalog::with_adopted_sketches`]).
    pub fn adopts_sketches(&self) -> bool { self.sketches.adopts() }

    /// The tables whose sketches a writer drops before it publishes a root: those `erased` names past their last drop,
    /// and those whose sketch page this replica cannot read, which it could not encode the next change of.
    pub fn sketch_drops(&self, erased: &rtdb_fold_core::erasure::LineageErasures) -> Vec<rtdb_format::catalog::entry::DroppedSketches> {
        let mut drops = self.schema.sketch_drops(|table| erased.inherited_t_e(table));
        for oid in self.sketches.unreadable() {
            if drops.iter().any(|drop| drop.oid == oid) { continue; }
            drops.push(rtdb_format::catalog::entry::DroppedSketches { oid, through: 0 });
        }
        drops.sort_by_key(|drop| drop.oid);
        drops
    }

    /// This image with each sketch page named since its last root stored through `store`, and named by the digest of
    /// its bytes as stored: what a writer does before it writes the root that names them.
    /// A page that already holds the same plaintext, stored by an earlier attempt at the same root, keeps its digest.
    /// A table whose sketches this replica cannot read refuses `rtdb.catalog/sketch-unreadable`: a writer drops those
    /// sketches before it cuts a root.
    pub async fn with_sealed_sketches(&self, store: &UnitStore) -> Result<Self> {
        Ok(Self { sketches: self.sketches.sealed(store).await?, ..self.clone() })
    }

    /// This catalog taking, for each sketch page it does not hold as stored, the page `root` names for the table, and
    /// reading it where it still opens: what every replica, the writer included, does before it compares its image with
    /// `root`'s, since only the writer that stored a page learns its digest.
    /// A page this replica named takes the root's only where the root names it by the same name and, where this replica
    /// reads the table's sketches, the root's page opens to the same plaintext, so a root it disagrees with is refused.
    /// A replica that installed a root whose sketch page an erase punctured folds the table's later changes without the
    /// registers its writer merged them into, so it takes those from the root's page.
    pub async fn with_adopted_sketches(&self, root: ObjectRef) -> Result<Self> {
        if !self.adopts_sketches() { return Ok(self.clone()); }
        let (sketches, adopted) = self.sketches.adopted(&self.store, root).await?;
        let mut schema = (*self.schema).clone();
        for (oid, hlls) in adopted {
            if let Some(table) = schema.table_of(oid).cloned() {
                schema.set_hlls(&table, hlls);
            }
        }
        Ok(Self { sketches, schema: Arc::new(schema), ..self.clone() })
    }

    /// This image holding each sketch page `sealed`, an image of the same catalog, stores where this one names the same
    /// page unstored: a writer's head once the root it cut from that page is written.
    pub fn with_sealed_sketches_of(&self, sealed: &BoundedCatalog) -> Self {
        Self { sketches: self.sketches.sealed_as(&sealed.sketches), ..self.clone() }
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
            let dropped = self.schema.metadata(table).and_then(|meta| meta.sketches_dropped);
            dropped.is_none_or(|drop| !drop.covers(t_e)).then_some(entry.oid)
        }).collect()
    }
}
