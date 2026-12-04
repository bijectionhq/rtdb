//! A patched view of a unit: the unit as stored, with some of its pages read from the patch pages an erase recorded
//! as their successors. A patch page holds exactly its original's plaintext length, so every byte offset into the unit
//! stands and the view is read below the page reader, through a key of its own.
//!
//! The key names the base unit and the overlay, so that two readers of different overlays of one unit never share a
//! cached page, and a reader that follows a later successor reads under a new key.

use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_format::log::proto::publication;

use crate::{Error, ObjectKey, Result};

/// The path segment that separates a view key's base unit from its encoded overlay.
const VIEW: &str = "~view";

const ENCODING: u8 = 1;

/// One page of a view read from a patch: page `page` of the patch unit `patch`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PatchPage {
    pub patch: ObjectKey,
    pub page: u32,
}

/// A unit with the pages `pages` names read from patch pages in their place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageView {
    base: ObjectKey,
    pages: BTreeMap<u32, PatchPage>,
}

impl PageView {
    /// `base` read through `pages`, refusing an empty overlay, which is no view but the unit itself.
    pub fn new(base: ObjectKey, pages: BTreeMap<u32, PatchPage>) -> Result<Self> {
        if pages.is_empty() || Self::parse(&base)?.is_some() {
            return Err(Error::InvalidKey(format!("{base} is no base of a page view")));
        }
        Ok(Self { base, pages })
    }

    /// `base` read through the overlay a reader's view of a published object records.
    pub fn of(base: ObjectKey, overlay: &publication::PageOverlay) -> Result<Self> {
        let pages = overlay.pages.iter().map(|page| {
            let patch = ObjectKey::new(page.patch.clone().ok_or_else(|| malformed("an overlaid page names no patch"))?)?;
            Ok((page.page.ok_or_else(|| malformed("an overlaid page names no page"))?,
                PatchPage { patch, page: page.patch_page.ok_or_else(|| malformed("an overlaid page names no patch page"))? }))
        }).collect::<Result<BTreeMap<_, _>>>()?;
        if pages.len() != overlay.pages.len() { return Err(malformed("an overlay names one page twice")) }
        Self::new(base, pages)
    }

    /// The overlay a reader's view of a published object records for this view.
    pub fn overlay(&self) -> publication::PageOverlay {
        publication::PageOverlay {
            pages: self.pages.iter().map(|(page, patch)| publication::OverlaidPage {
                page: Some(*page), patch: Some(patch.patch.as_str().to_owned()), patch_page: Some(patch.page),
            }).collect(),
        }
    }

    pub fn base(&self) -> &ObjectKey { &self.base }

    pub fn pages(&self) -> &BTreeMap<u32, PatchPage> { &self.pages }

    /// The key the view is read under: its base's, then the overlay, encoded.
    pub fn key(&self) -> Result<ObjectKey> {
        let mut patches: Vec<&ObjectKey> = Vec::new();
        let mut entries = Vec::with_capacity(self.pages.len());
        for (page, patch) in &self.pages {
            let index = match patches.iter().position(|known| *known == &patch.patch) {
                Some(index) => index,
                None => {
                    patches.push(&patch.patch);
                    patches.len() - 1
                }
            };
            entries.push((*page, u16::try_from(index).map_err(|_| malformed("an overlay names too many patches"))?, patch.page));
        }
        let mut bytes = vec![ENCODING];
        bytes.extend_from_slice(&u16::try_from(patches.len()).map_err(|_| malformed("an overlay names too many patches"))?.to_le_bytes());
        for patch in patches {
            let name = patch.as_str().as_bytes();
            bytes.extend_from_slice(&u16::try_from(name.len()).map_err(|_| malformed("a patch key is too long"))?.to_le_bytes());
            bytes.extend_from_slice(name);
        }
        bytes.extend_from_slice(&u32::try_from(entries.len()).map_err(|_| malformed("an overlay names too many pages"))?.to_le_bytes());
        for (page, patch, patch_page) in entries {
            bytes.extend_from_slice(&page.to_le_bytes());
            bytes.extend_from_slice(&patch.to_le_bytes());
            bytes.extend_from_slice(&patch_page.to_le_bytes());
        }
        ObjectKey::new(format!("{}/{VIEW}/{}", self.base, URL_SAFE_NO_PAD.encode(bytes)))
    }

    /// The view `key` names, `None` for a key that names no view.
    pub fn parse(key: &ObjectKey) -> Result<Option<Self>> {
        let Some((base, encoded)) = key.as_str().split_once(&format!("/{VIEW}/")) else { return Ok(None) };
        let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| malformed("a view key's overlay is not base64"))?;
        let mut reader = Reader { bytes: &bytes, at: 0 };
        if reader.take::<1>()? != [ENCODING] { return Err(malformed("a view key's overlay has an unknown encoding")) }
        let mut patches = Vec::new();
        for _ in 0..u16::from_le_bytes(reader.take()?) {
            let length = usize::from(u16::from_le_bytes(reader.take()?));
            let name = std::str::from_utf8(reader.slice(length)?).map_err(|_| malformed("a patch key is not text"))?;
            patches.push(ObjectKey::new(name)?);
        }
        let mut pages = BTreeMap::new();
        for _ in 0..u32::from_le_bytes(reader.take()?) {
            let page = u32::from_le_bytes(reader.take()?);
            let patch = patches.get(usize::from(u16::from_le_bytes(reader.take()?))).ok_or_else(|| malformed("an overlaid page names no patch"))?;
            let patch_page = u32::from_le_bytes(reader.take()?);
            if pages.insert(page, PatchPage { patch: patch.clone(), page: patch_page }).is_some() {
                return Err(malformed("an overlay names one page twice"));
            }
        }
        if reader.at != bytes.len() { return Err(malformed("a view key's overlay has trailing bytes")) }
        Ok(Some(Self::new(ObjectKey::new(base)?, pages)?))
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn slice(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self.at.checked_add(length).filter(|end| *end <= self.bytes.len()).ok_or_else(|| malformed("a view key's overlay is truncated"))?;
        let slice = &self.bytes[self.at..end];
        self.at = end;
        Ok(slice)
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.slice(N)?.try_into().expect("a slice of N bytes"))
    }
}

fn malformed(reason: &str) -> Error {
    Error::InvalidKey(format!("Malformed page view: {reason}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str) -> ObjectKey { ObjectKey::new(name).unwrap() }

    fn view() -> PageView {
        PageView::new(key("~objects/a/7"), BTreeMap::from([
            (2, PatchPage { patch: key("data/d/patches/i/0000000000000001-p.pages"), page: 1 }),
            (5, PatchPage { patch: key("data/d/patches/i/0000000000000002-q.pages"), page: 3 }),
            (6, PatchPage { patch: key("data/d/patches/i/0000000000000001-p.pages"), page: 2 }),
        ])).unwrap()
    }

    #[test]
    fn a_view_key_names_its_base_and_its_overlay_and_parses_back() {
        let view = view();
        let named = view.key().unwrap();
        assert!(named.as_str().starts_with("~objects/a/7/~view/"));
        assert_eq!(PageView::parse(&named).unwrap(), Some(view.clone()));
        assert_eq!(PageView::parse(&key("~objects/a/7")).unwrap(), None);
        assert_eq!(PageView::of(key("~objects/a/7"), &view.overlay()).unwrap(), view);
    }

    #[test]
    fn two_overlays_of_one_unit_are_read_under_two_keys() {
        let mut pages = view().pages.clone();
        pages.insert(9, PatchPage { patch: key("data/d/patches/i/0000000000000003-r.pages"), page: 1 });
        let wider = PageView::new(key("~objects/a/7"), pages).unwrap();
        assert_ne!(wider.key().unwrap(), view().key().unwrap(), "the cache identity of a view is its overlay");
    }

    #[test]
    fn an_empty_overlay_or_a_view_of_a_view_is_refused() {
        assert!(PageView::new(key("~objects/a/7"), BTreeMap::new()).is_err());
        assert!(PageView::new(view().key().unwrap(), view().pages.clone()).is_err());
    }
}
