//! The sketch pages a catalog image names, each as one replica holds it, by table oid.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use imbl::OrdMap;
use rtdb_format::page_layout::ObjectForm;
use rtdb_storage::{ObjectStore, UnitName};
use rtdb_types::{Anomaly, Result, kernel::ObjectName};

use super::{PageRef, PageStore, TopSketch, WireRef, page_key, read_sketch_page};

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
    pub(super) fn readable(&self) -> bool { matches!(self, Self::Held { .. } | Self::Unsealed { bytes: Some(_), .. }) }
    fn pending(&self) -> bool { matches!(self, Self::Unsealed { bytes: None, .. }) }
}

/// Every table holding sketches or whose sketches this replica cannot read, with its sketch page.
#[derive(Clone, Debug, Default)]
pub(super) struct SketchImages(OrdMap<u32, SketchImage>);

impl SketchImages {
    pub(super) fn get(&self, oid: &u32) -> Option<&SketchImage> { self.0.get(oid) }

    pub(super) fn insert(&mut self, oid: u32, image: SketchImage) { self.0.insert(oid, image); }

    pub(super) fn remove(&mut self, oid: &u32) -> Option<SketchImage> { self.0.remove(oid) }

    /// Keeps only the tables `keep` admits.
    pub(super) fn retain(&mut self, keep: impl Fn(u32) -> bool) {
        let gone: Vec<u32> = self.0.keys().copied().filter(|oid| !keep(*oid)).collect();
        for oid in gone { self.0.remove(&oid); }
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
            let page = image.page().ok_or_else(|| Anomaly::fault("rtdb.catalog/sketch-unsealed",
                format!("Table oid {oid}'s sketch page is not stored yet, so its root has no digest for it")))?;
            Ok(TopSketch { oid: *oid, page: WireRef::of(page) })
        }).collect()
    }

    /// These pages with each unsealed one stored through `store` and named by the digest of its bytes as stored.
    /// A table whose sketches this replica cannot read refuses `rtdb.catalog/sketch-unreadable`.
    pub(super) async fn sealed(&self, store: &Arc<dyn ObjectStore>) -> Result<Self> {
        let mut next = self.clone();
        for (oid, image) in self.0.iter() {
            let SketchImage::Unsealed { name, bytes } = image else { continue };
            let bytes = bytes.clone().ok_or_else(|| Anomaly::fault("rtdb.catalog/sketch-unreadable",
                format!("Table oid {oid}'s sketch page changed since it was punctured, and this replica cannot encode it")))?;
            let stored = store.put_unit(&UnitName::new(page_key(name)?)?, ObjectForm::Opaque, bytes.clone()).await?;
            next.0.insert(*oid, SketchImage::Held { page: PageRef { name: *name, digest: stored.sha256 }, bytes });
        }
        Ok(next)
    }

    /// These pages with each one not held as stored replaced by the page `named` gives its table, where that page is the
    /// one held or named and, where this replica reads the table's sketches, opens to the same plaintext; with the
    /// sketches each adopted page holds, by oid.
    pub(super) async fn adopted(&self, store: &PageStore, named: &BTreeMap<u32, PageRef>)
        -> Result<(Self, Vec<(u32, BTreeMap<String, Vec<u8>>)>)> {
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
