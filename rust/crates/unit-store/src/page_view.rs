//! A patched view of a unit: the unit as stored, with some of its pages read from the patch pages an erase recorded
//! as their successors. A patch page holds exactly its original's plaintext length, so every byte offset into the unit
//! stands and the view is read through the unit store's typed view API.
//!
//! Each overlay carries its base unit and patched pages, so two readers of different overlays of one unit never share
//! a cached page, and writing to a view is unrepresentable in the unit-write API.

use std::collections::{BTreeMap, BTreeSet};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;

use rtdb_blob::{error::{Error, Result}, key::ObjectKey};
use rtdb_format::zone_map::PageDirectoryZoneMaps;
use rtdb_layout::{Chunk, ChunkOf, PageLayout, Paging, ReadSeek, errors::PAGE_LAYOUT};
use rtdb_value::error::Anomaly;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod overlay;

use overlay::{Entry, Excess, Unsound};

/// Basis-point denominator (`10_000` = 100%) used for exact integer patch-ratio checks.
pub const PATCH_RATIO_DENOMINATOR: u64 = 10_000;

/// Default maximum share of patched pages (25% = 2,500 bps) before falling back from an in-place
/// [`PageView`] overlay to a whole-file rewrite.
pub const DEFAULT_MAX_PATCH_RATIO_BPS: u32 = 2_500;

/// Byte-length sizing input for one page or Row Group selected for in-place redaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PagePatchCandidate {
    /// Zero-based page or Row Group ordinal within the base unit.
    pub page: u32,
    /// Exact plaintext byte length of the base page before redaction.
    pub orig_len: u64,
    /// Exact plaintext byte length of the redacted replacement before trailing zero-padding.
    pub redacted_len: u64,
}

impl PagePatchCandidate {
    /// Number of trailing zero bytes needed so the redacted page matches `orig_len`, or `None` if it grew.
    pub const fn padding_bytes(&self) -> Option<u64> {
        self.orig_len.checked_sub(self.redacted_len)
    }
}

/// One page authorized for an in-place [`PageView`] patch, with the trailing zero-padding
/// required to preserve the base page's exact plaintext byte length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PaddedPagePlan {
    pub page: u32,
    pub orig_len: u64,
    pub redacted_len: u64,
    pub padding_bytes: u64,
}

/// Why an in-place [`PageView`] patch cannot replace the affected pages and a whole-file rewrite is required.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RewriteReason {
    /// The unit reports zero pages, so no page-level patch ratio is defined.
    EmptyUnit,
    /// A redacted page exceeded its original plaintext byte length and cannot keep downstream file offsets intact.
    PageGrowth { page: u32, orig_len: u64, redacted_len: u64 },
    /// The share of patched pages (including any prior overlay pages) exceeded the configured threshold.
    PatchRatioExceeded { patched_pages: usize, total_pages: usize, max_ratio_bps: u32 },
    /// The unit lacks per-page zone-map evidence, so affected pages cannot be narrowed safely.
    MissingZoneMaps,
}

/// Decision between an in-place zero-padded [`PageView`] overlay and a whole-file rewrite.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PagePatchDecision {
    /// Every affected page fits within its original byte length and the patched share stays within budget.
    InPlacePadded { patch_pages: Vec<PaddedPagePlan> },
    /// At least one constraint failed; rewrite the entire file instead of publishing a patch overlay.
    FullRewrite(RewriteReason),
}

/// Evaluates whether `candidates` on a unit with `total_pages` pages can be applied as an in-place
/// zero-padded [`PageView`] overlay under `max_patch_ratio_bps` (in basis points out of `10_000`).
#[cfg(test)]
pub fn decide_page_patch(
    total_pages: usize,
    candidates: &[PagePatchCandidate],
    max_patch_ratio_bps: u32,
) -> PagePatchDecision {
    decide_page_patch_with_existing(total_pages, &BTreeSet::new(), candidates, max_patch_ratio_bps)
}

/// Evaluates whether `candidates` can be applied as an in-place zero-padded [`PageView`] overlay under
/// `max_patch_ratio_bps`, accounting for `existing_patched` overlay pages already present on the base unit
/// so repeated erasures cannot silently accumulate beyond `max_patch_ratio_bps`.
pub fn decide_page_patch_with_existing(
    total_pages: usize,
    existing_patched: &BTreeSet<u32>,
    candidates: &[PagePatchCandidate],
    max_patch_ratio_bps: u32,
) -> PagePatchDecision {
    if total_pages == 0 {
        return PagePatchDecision::FullRewrite(RewriteReason::EmptyUnit);
    }
    let capped_bps = max_patch_ratio_bps.min(PATCH_RATIO_DENOMINATOR as u32);
    let mut combined = existing_patched.clone();
    let mut ordered = BTreeMap::<u32, PaddedPagePlan>::new();
    for candidate in candidates {
        let Some(padding_bytes) = candidate.padding_bytes() else {
            return PagePatchDecision::FullRewrite(RewriteReason::PageGrowth {
                page: candidate.page,
                orig_len: candidate.orig_len,
                redacted_len: candidate.redacted_len,
            });
        };
        combined.insert(candidate.page);
        ordered.insert(
            candidate.page,
            PaddedPagePlan {
                page: candidate.page,
                orig_len: candidate.orig_len,
                redacted_len: candidate.redacted_len,
                padding_bytes,
            },
        );
    }
    let patched_pages = combined.len();
    if patch_ratio_exceeded(patched_pages, total_pages, capped_bps) {
        return PagePatchDecision::FullRewrite(RewriteReason::PatchRatioExceeded {
            patched_pages,
            total_pages,
            max_ratio_bps: capped_bps,
        });
    }
    PagePatchDecision::InPlacePadded {
        patch_pages: ordered.into_values().collect(),
    }
}

/// Exact integer check for `patched_pages / total_pages > max_ratio_bps / 10_000`.
pub const fn patch_ratio_exceeded(patched_pages: usize, total_pages: usize, max_ratio_bps: u32) -> bool {
    if total_pages == 0 {
        return true;
    }
    (patched_pages as u128) * (PATCH_RATIO_DENOMINATOR as u128)
        > (total_pages as u128) * (max_ratio_bps as u128)
}

/// Zero-pads `redacted` to `orig_len` bytes so the replacement page preserves [`PageView`]'s
/// exact-plaintext-length invariant without shifting any downstream byte offset.
/// Returns `None` when `redacted.len() > orig_len` (callers must fall back to a full rewrite).
pub fn pad_redacted_page(redacted: &[u8], orig_len: usize) -> Option<Vec<u8>> {
    if redacted.len() > orig_len {
        return None;
    }
    let mut padded = Vec::with_capacity(orig_len);
    padded.extend_from_slice(redacted);
    padded.resize(orig_len, 0u8);
    Some(padded)
}

/// Selects the zero-based page / Row Group ordinals whose [`rtdb_format::zone_map::PageZoneMap`]
/// may contain at least one row attached to any erasure unit in `closed_units`.
/// Pages with no overlap are skipped with zero false negatives.
pub fn affected_pages_from_zone_maps(
    zone_maps: &PageDirectoryZoneMaps,
    closed_units: &[[u8; 32]],
) -> Vec<u32> {
    if closed_units.is_empty() {
        return Vec::new();
    }
    let mut affected = Vec::new();
    for (ordinal, zm) in zone_maps.pages.iter().enumerate() {
        if zm.may_contain_any_erasure_unit(&zone_maps.zone_map_salt, closed_units) {
            if let Ok(page) = u32::try_from(ordinal) {
                affected.push(page);
            }
        }
    }
    affected
}

/// Maps a zero-based Parquet Row Group ordinal `g` to its sealed [`rtdb_format::parquet::PARQUET_FILE`]
/// physical page ordinal (`g + 1`, skipping Page 0's leading `"PAR1"` magic).
pub const fn parquet_row_group_page(row_group_ordinal: u32) -> Option<u32> {
    row_group_ordinal.checked_add(1)
}

/// Maps a Parquet file's Row Group count to its sealed [`rtdb_format::parquet::PARQUET_FILE`]
/// footer page ordinal (`num_row_groups + 1`).
pub fn parquet_footer_page(num_row_groups: usize) -> Option<u32> {
    u32::try_from(num_row_groups).ok()?.checked_add(1)
}

/// Explicit per-page byte-length [`Paging`] policy for sealing concatenated [`PageView`] patch pages
/// so each patch page carries the exact plaintext byte length of the base page it replaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PatchPagesPaging {
    page_lengths: Vec<u64>,
}

impl PatchPagesPaging {
    pub fn new(page_lengths: Vec<u64>) -> Self {
        Self { page_lengths }
    }

    pub fn page_lengths(&self) -> &[u64] {
        &self.page_lengths
    }
}

impl Paging for PatchPagesPaging {
    fn layout(&self, _reader: &mut dyn ReadSeek, length: u64) -> rtdb_value::error::Result<PageLayout> {
        let total = self.page_lengths.iter().try_fold(0u64, |acc, &len| acc.checked_add(len)).ok_or_else(|| {
            Anomaly::from_code(PAGE_LAYOUT, "Patch page layout length overflow")
        })?;
        if total != length {
            return Err(Anomaly::from_code(
                PAGE_LAYOUT,
                format!("Patch page layout length {total} differs from payload length {length}"),
            ));
        }
        let mut pages = Vec::with_capacity(self.page_lengths.len());
        for &page_len in &self.page_lengths {
            let mut chunks = Vec::new();
            let mut left = page_len;
            while left > 0 {
                let take = left.min(u64::from(u32::MAX));
                chunks.push(Chunk { length: take as u32, of: ChunkOf::Page });
                left -= take;
            }
            if chunks.is_empty() {
                chunks.push(Chunk { length: 0, of: ChunkOf::Page });
            }
            pages.push(chunks);
        }
        PageLayout::new(pages)
    }
}

/// Packs exact-length patch pages into one contiguous buffer plus its matching [`PatchPagesPaging`]
/// ready to seal via `UnitStore::put_unit`.
pub fn pack_patch_pages(pages: &[Vec<u8>]) -> (Bytes, PatchPagesPaging) {
    let total: usize = pages.iter().map(Vec::len).sum();
    let mut payload = Vec::with_capacity(total);
    let mut lengths = Vec::with_capacity(pages.len());
    for page in pages {
        payload.extend_from_slice(page);
        lengths.push(page.len() as u64);
    }
    (Bytes::from(payload), PatchPagesPaging::new(lengths))
}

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
        if pages.is_empty() || Self::parse(&base)?.is_some() {
            return Err(Error::InvalidKey(format!("{base} is no base of a page view")));
        }
        Ok(Self { base, pages })
    }

    pub fn base(&self) -> &ObjectKey { &self.base }

    pub fn pages(&self) -> &BTreeMap<u32, PatchPage> { &self.pages }

    /// The cache key identifying this base unit and overlay.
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
            let index = u16::try_from(index).map_err(|_| malformed("an overlay names too many patches"))?;
            entries.push(Entry { page: *page, patch: index, patch_page: patch.page });
        }
        let patches: Vec<&[u8]> = patches.into_iter().map(|patch| patch.as_str().as_bytes()).collect();
        let bytes = overlay::write(&patches, &entries).map_err(|excess| malformed(match excess {
            Excess::Patches => "an overlay names too many patches",
            Excess::Key => "a patch key is too long",
            Excess::Pages => "an overlay names too many pages",
        }))?;
        ObjectKey::new(format!("{}{VIEW_SEPARATOR}{}", self.base, URL_SAFE_NO_PAD.encode(bytes)))
    }

    /// The view `key` names, `None` for a key that names no view. Only the key that [`Self::key`] gives a view names it.
    pub fn parse(key: &ObjectKey) -> Result<Option<Self>> {
        let Some((base, encoded)) = key.as_str().split_once(VIEW_SEPARATOR) else { return Ok(None) };
        let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| malformed("a view key's overlay is not base64"))?;
        let overlay = overlay::read(&bytes).map_err(|why| malformed(match why {
            Unsound::Encoding => "a view key's overlay has an unknown encoding",
            Unsound::Truncated => "a view key's overlay is truncated",
            Unsound::Trailing => "a view key's overlay has trailing bytes",
            Unsound::Repeated => "an overlay names one patch twice",
            Unsound::Twice => "an overlay names one page twice",
            Unsound::Pages => "an overlay's pages do not ascend",
            Unsound::Unnamed => "an overlaid page names no patch",
            Unsound::Patches => "an overlay's patches are not in the order of their first use",
            Unsound::Unused => "no overlaid page names a patch",
        }))?;
        let patches = overlay.patches.into_iter().map(|patch| {
            ObjectKey::new(std::str::from_utf8(patch).map_err(|_| malformed("a patch key is not text"))?)
        }).collect::<Result<Vec<_>>>()?;
        let mut pages = BTreeMap::new();
        for entry in overlay.entries {
            let patch = patches.get(usize::from(entry.patch)).ok_or_else(|| malformed("an overlaid page names no patch"))?;
            pages.insert(entry.page, PatchPage { patch: patch.clone(), page: entry.patch_page });
        }
        Ok(Some(Self::new(ObjectKey::new(base)?, pages)?))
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

    #[test]
    fn patch_decision_selects_in_place_padded_at_or_below_threshold_when_pages_fit() {
        let candidates = [
            PagePatchCandidate { page: 5, orig_len: 4096, redacted_len: 3000 },
            PagePatchCandidate { page: 2, orig_len: 2048, redacted_len: 2048 },
        ];
        // 2 / 8 = 25.00% <= 25.00%, and every page has redacted_len <= orig_len.
        assert_eq!(
            decide_page_patch(8, &candidates, DEFAULT_MAX_PATCH_RATIO_BPS),
            PagePatchDecision::InPlacePadded {
                patch_pages: vec![
                    PaddedPagePlan { page: 2, orig_len: 2048, redacted_len: 2048, padding_bytes: 0 },
                    PaddedPagePlan { page: 5, orig_len: 4096, redacted_len: 3000, padding_bytes: 1096 },
                ],
            }
        );
    }

    #[test]
    fn patch_decision_falls_back_to_full_rewrite_on_page_growth() {
        let candidates = [
            PagePatchCandidate { page: 1, orig_len: 4096, redacted_len: 2000 },
            PagePatchCandidate { page: 3, orig_len: 4096, redacted_len: 4097 },
        ];
        assert_eq!(
            decide_page_patch(100, &candidates, DEFAULT_MAX_PATCH_RATIO_BPS),
            PagePatchDecision::FullRewrite(RewriteReason::PageGrowth {
                page: 3,
                orig_len: 4096,
                redacted_len: 4097,
            })
        );
    }

    #[test]
    fn patch_decision_falls_back_to_full_rewrite_when_ratio_exceeds_threshold() {
        let candidates = [
            PagePatchCandidate { page: 0, orig_len: 1024, redacted_len: 512 },
            PagePatchCandidate { page: 1, orig_len: 1024, redacted_len: 512 },
        ];
        // 2 / 7 = 28.57% > 25.00%.
        assert_eq!(
            decide_page_patch(7, &candidates, DEFAULT_MAX_PATCH_RATIO_BPS),
            PagePatchDecision::FullRewrite(RewriteReason::PatchRatioExceeded {
                patched_pages: 2,
                total_pages: 7,
                max_ratio_bps: DEFAULT_MAX_PATCH_RATIO_BPS,
            })
        );

        // Existing overlay pages count toward the cumulative patched-page budget.
        let existing = BTreeSet::from([4u32, 6u32]);
        let one_more = [PagePatchCandidate { page: 2, orig_len: 1024, redacted_len: 400 }];
        // (2 existing + 1 new) / 8 = 37.5% > 25%.
        assert_eq!(
            decide_page_patch_with_existing(8, &existing, &one_more, DEFAULT_MAX_PATCH_RATIO_BPS),
            PagePatchDecision::FullRewrite(RewriteReason::PatchRatioExceeded {
                patched_pages: 3,
                total_pages: 8,
                max_ratio_bps: DEFAULT_MAX_PATCH_RATIO_BPS,
            })
        );

        // Re-patching an already overlaid page does not double-count it.
        let repatch = [PagePatchCandidate { page: 4, orig_len: 1024, redacted_len: 300 }];
        assert_eq!(
            decide_page_patch_with_existing(8, &existing, &repatch, DEFAULT_MAX_PATCH_RATIO_BPS),
            PagePatchDecision::InPlacePadded {
                patch_pages: vec![PaddedPagePlan {
                    page: 4,
                    orig_len: 1024,
                    redacted_len: 300,
                    padding_bytes: 724,
                }],
            }
        );

        // Zero-page unit cannot compute a patch ratio.
        assert_eq!(
            decide_page_patch(0, &[], DEFAULT_MAX_PATCH_RATIO_BPS),
            PagePatchDecision::FullRewrite(RewriteReason::EmptyUnit)
        );
    }

    #[test]
    fn pad_redacted_page_zero_pads_exact_length_and_rejects_growth() {
        let padded = pad_redacted_page(b"parq", 8).unwrap();
        assert_eq!(padded, b"parq\0\0\0\0");
        assert_eq!(pad_redacted_page(b"exact", 5).unwrap(), b"exact");
        assert_eq!(pad_redacted_page(b"too-long", 4), None);
    }

    #[test]
    fn affected_pages_from_zone_maps_selects_only_matching_row_groups() {
        use rtdb_format::zone_map::{PageZoneMap, unit_bit};

        let salt = [0xAB; 32];
        let unit_a = [0x01; 32];
        let bit_a = unit_bit(&salt, &unit_a);
        let unit_b = (2u8..=255)
            .map(|seed| [seed; 32])
            .find(|u| unit_bit(&salt, u) != bit_a)
            .expect("distinct bloom bit for unit_b");
        let bit_b = unit_bit(&salt, &unit_b);
        let unit_c = (2u8..=255)
            .map(|seed| [seed; 32])
            .find(|u| (unit_bit(&salt, u) & (bit_a | bit_b)) == 0)
            .expect("disjoint bloom bit for unit_c");
        let page_with = |unit: &[u8; 32]| PageZoneMap {
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: unit_bit(&salt, unit),
            all_erased_before_epoch: None,
            min_valid_from: 0,
            max_valid_to: 10,
            flags: 0,
            single_unit_salted_tag: None,
        };
        let zms = PageDirectoryZoneMaps {
            zone_map_salt: salt,
            pages: vec![
                page_with(&unit_b),
                page_with(&unit_a),
                PageZoneMap::empty(),
                page_with(&unit_b),
                page_with(&unit_a),
            ],
        };
        assert_eq!(affected_pages_from_zone_maps(&zms, &[unit_a]), vec![1, 4]);
        assert!(affected_pages_from_zone_maps(&zms, &[]).is_empty());
        assert!(affected_pages_from_zone_maps(&zms, &[unit_c]).is_empty());
    }

    #[test]
    fn patch_pages_paging_tiles_exact_page_lengths_and_maps_parquet_ordinals() {
        let pages = vec![vec![1u8; 64], vec![2u8; 128], vec![3u8; 40]];
        let (payload, paging) = pack_patch_pages(&pages);
        assert_eq!(payload.len(), 232);
        let layout = paging.layout_bytes(&payload).unwrap();
        assert_eq!(layout.page_count(), 3);
        assert_eq!(layout.length(), 232);
        assert_eq!(layout.pages()[0][0].length, 64);
        assert_eq!(layout.pages()[1][0].length, 128);
        assert_eq!(layout.pages()[2][0].length, 40);
        assert!(paging.layout_bytes(&payload[..200]).is_err());

        assert_eq!(parquet_row_group_page(0), Some(1));
        assert_eq!(parquet_row_group_page(3), Some(4));
        assert_eq!(parquet_footer_page(4), Some(5));
    }
}
