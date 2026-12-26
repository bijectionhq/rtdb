//! A patched view of a unit: the unit as stored, with some of its pages read from the patch pages an erase recorded
//! as their successors. A patch page holds exactly its original's plaintext length, so every byte offset into the unit
//! stands and the view is read through the unit store's typed view API.
//!
//! Each overlay carries its base unit and patched pages, so two readers of different overlays of one unit never share
//! a cached page, and writing to a view is unrepresentable in the unit-write API.

use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

use rtdb_blob::{error::{Error, Result}, key::ObjectKey};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod overlay;

use overlay::{Entry, Excess, Overlay, Unsound};

#[path = "page_view_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_view_step;
use page_view_step::{self as step, Slot};

/// Basis-point denominator (`10_000` = 100%) which a setting of the patch share may not exceed.
pub const PATCH_RATIO_DENOMINATOR: u64 = 10_000;

/// The default of the cold tier's setting of the share of patched pages (25%). No erase reads it: a cold file is
/// always replaced whole.
pub const DEFAULT_MAX_PATCH_RATIO_BPS: u32 = 2_500;

/// The path segment that separates a view key's base unit from its encoded overlay.
const VIEW_SEPARATOR: &str = "/~view/";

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

/// A typed unit read source: either a plain unit key or an overlaid [`PageView`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnitSource<'a> {
    Unit(&'a ObjectKey),
    View(&'a PageView),
}

impl<'a> UnitSource<'a> {
    pub fn base(&self) -> &'a ObjectKey {
        match self {
            Self::Unit(key) => key,
            Self::View(view) => view.base(),
        }
    }
}

impl PageView {
    /// `base` read through `pages`, refusing an empty overlay, which is no view but the unit itself.
    pub fn new(base: ObjectKey, pages: BTreeMap<u32, PatchPage>) -> Result<Self> {
        if step::is_empty_overlay(pages.len()) || Self::parse(&base)?.is_some() {
            return Err(Error::InvalidKey(format!("{base} is no base of a page view")));
        }
        Ok(Self { base, pages })
    }

    pub fn base(&self) -> &ObjectKey { &self.base }

    pub fn pages(&self) -> &BTreeMap<u32, PatchPage> { &self.pages }

    /// The cache key identifying this base unit and overlay.
    pub fn key(&self) -> Result<ObjectKey> {
        let (patches, entries) = numbered(&self.pages)?;
        let patches: Vec<&[u8]> = patches.into_iter().map(|patch| patch.as_str().as_bytes()).collect();
        let bytes = overlay::write(&patches, &entries).map_err(|excess| malformed(excess_reason(excess)))?;
        ObjectKey::new(format!("{}{VIEW_SEPARATOR}{}", self.base, URL_SAFE_NO_PAD.encode(bytes)))
    }

    /// The view `key` names, `None` for a key that names no view. Only the key that [`Self::key`] gives a view names it.
    pub fn parse(key: &ObjectKey) -> Result<Option<Self>> {
        let Some((base, encoded)) = key.as_str().split_once(VIEW_SEPARATOR) else { return Ok(None) };
        let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| malformed("a view key's overlay is not base64"))?;
        let overlay = overlay::read(&bytes).map_err(|why| malformed(unsound_reason(why)))?;
        let pages = patched_pages(overlay)?;
        Ok(Some(Self::new(ObjectKey::new(base)?, pages)?))
    }
}

/// The patches of an overlay in the order of their first use, and its entries by their numbers.
fn numbered(pages: &BTreeMap<u32, PatchPage>) -> Result<(Vec<&ObjectKey>, Vec<Entry>)> {
    let mut patches: Vec<&ObjectKey> = Vec::new();
    let mut entries = Vec::with_capacity(pages.len());
    for (page, patch) in pages {
        let at = match step::patch_slot(patches.iter().position(|known| *known == &patch.patch), patches.len()) {
            Slot::Known(at) => at,
            Slot::Next(at) => {
                patches.push(&patch.patch);
                at
            }
        };
        let number = step::patch_number(at).ok_or_else(|| malformed("an overlay names too many patches"))?;
        entries.push(Entry { page: *page, patch: number, patch_page: patch.page });
    }
    Ok((patches, entries))
}

/// The pages that an overlay names, each with the key of its patch.
fn patched_pages(overlay: Overlay<'_>) -> Result<BTreeMap<u32, PatchPage>> {
    let patches = overlay.patches.into_iter().map(patch_key).collect::<Result<Vec<_>>>()?;
    let mut pages = BTreeMap::new();
    for entry in overlay.entries {
        let patch = step::named_patch(entry.patch, patches.len()).and_then(|at| patches.get(at))
            .ok_or_else(|| malformed("an overlaid page names no patch"))?;
        pages.insert(entry.page, PatchPage { patch: patch.clone(), page: entry.patch_page });
    }
    Ok(pages)
}

fn patch_key(patch: &[u8]) -> Result<ObjectKey> {
    ObjectKey::new(std::str::from_utf8(patch).map_err(|_| malformed("a patch key is not text"))?)
}

fn excess_reason(excess: Excess) -> &'static str {
    match excess {
        Excess::Patches => "an overlay names too many patches",
        Excess::Key => "a patch key is too long",
        Excess::Pages => "an overlay names too many pages",
    }
}

fn unsound_reason(why: Unsound) -> &'static str {
    match why {
        Unsound::Encoding => "a view key's overlay has an unknown encoding",
        Unsound::Truncated => "a view key's overlay is truncated",
        Unsound::Trailing => "a view key's overlay has trailing bytes",
        Unsound::Repeated => "an overlay names one patch twice",
        Unsound::Twice => "an overlay names one page twice",
        Unsound::Pages => "an overlay's pages do not ascend",
        Unsound::Unnamed => "an overlaid page names no patch",
        Unsound::Patches => "an overlay's patches are not in the order of their first use",
        Unsound::Unused => "no overlaid page names a patch",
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
        assert_eq!(UnitSource::View(&view).base(), view.base());
        assert_eq!(UnitSource::Unit(view.base()).base(), view.base());
    }

    #[test]
    fn a_view_has_one_key_and_every_other_form_of_its_overlay_is_refused() {
        let (p, q) = (&b"data/d/p.pages"[..], &b"data/d/q.pages"[..]);
        let entry = |page, patch, patch_page| Entry { page, patch, patch_page };
        let parsed = |patches: &[&[u8]], entries: &[Entry]| {
            let bytes = overlay::write(patches, entries).unwrap();
            let named = key(&format!("~objects/a/7{VIEW_SEPARATOR}{}", URL_SAFE_NO_PAD.encode(bytes)));
            PageView::parse(&named).map(|view| assert_eq!(view.unwrap().key().unwrap(), named)).map_err(|error| error.to_string())
        };
        assert_eq!(parsed(&[p, q], &[entry(2, 0, 1), entry(5, 1, 3), entry(6, 0, 2)]), Ok(()));
        let refused: [(&[&[u8]], &[Entry], &str); 6] = [
            (&[p, q], &[entry(5, 0, 3), entry(2, 1, 1)], "an overlay's pages do not ascend"),
            (&[p], &[entry(2, 0, 1), entry(2, 0, 2)], "an overlay names one page twice"),
            (&[p, q], &[entry(2, 1, 1), entry(5, 0, 3)], "an overlay's patches are not in the order of their first use"),
            (&[p, q], &[entry(2, 0, 1)], "no overlaid page names a patch"),
            (&[p, p], &[entry(2, 0, 1), entry(5, 1, 3)], "an overlay names one patch twice"),
            (&[p], &[entry(2, 1, 1)], "an overlaid page names no patch"),
        ];
        for (patches, entries, reason) in refused {
            let refusal = parsed(patches, entries).unwrap_err();
            assert!(refusal.contains(reason), "{refusal}: {reason}");
        }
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
