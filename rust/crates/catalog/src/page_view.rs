use std::collections::BTreeMap;

use crate::proto::publication;
use rtdb_unit_contract::{error::Error, key::ObjectKey, error::Result};
use rtdb_unit_contract::page_view::{PageView, PatchPage};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_view_step;
use page_view_step::{self as step, Gap};

/// `base` read through the overlay a reader's view of a published object records.
pub fn page_view(base: ObjectKey, overlay: &publication::PageOverlay) -> Result<PageView> {
    let pages = overlay.pages.iter().map(patched).collect::<Result<BTreeMap<_, _>>>()?;
    if step::names_twice(pages.len(), overlay.pages.len()) { return Err(malformed("an overlay names one page twice")) }
    PageView::new(base, pages)
}

/// The page that `entry` replaces, and the patch page read in its place.
fn patched(entry: &publication::OverlaidPage) -> Result<(u32, PatchPage)> {
    let missing = |gap| malformed(step::reason(gap));
    let patch = ObjectKey::new(entry.patch.clone().ok_or_else(|| missing(Gap::Patch))?)?;
    let (replaced, page) = step::coordinates(entry.page, entry.patch_page).map_err(missing)?;
    Ok((replaced, PatchPage { patch, page }))
}

/// The overlay a reader's view of a published object records for this view.
pub fn page_overlay(view: &PageView) -> publication::PageOverlay {
    publication::PageOverlay {
        pages: view.pages().iter().map(|(page, patch)| overlaid(*page, patch)).collect(),
    }
}

fn overlaid(page: u32, patch: &PatchPage) -> publication::OverlaidPage {
    let (page, patch_page) = step::recorded(page, patch.page);
    publication::OverlaidPage { page, patch: Some(patch.patch.as_str().to_owned()), patch_page }
}

fn malformed(message: &str) -> Error {
    Error::InvalidKey(format!("Malformed page view: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publication_overlays_round_trip_and_refuse_duplicate_pages() {
        let base = ObjectKey::new("~objects/a/7").unwrap();
        let patch = ObjectKey::new("~objects/a/8").unwrap();
        let view = PageView::new(base.clone(), BTreeMap::from([(1, PatchPage { patch, page: 2 })])).unwrap();
        let mut overlay = page_overlay(&view);
        assert_eq!(page_view(base.clone(), &overlay).unwrap(), view);

        overlay.pages.push(overlay.pages[0].clone());
        assert!(page_view(base, &overlay).is_err());
    }

    #[test]
    fn an_overlaid_page_says_which_part_it_leaves_out() {
        let whole = publication::OverlaidPage { page: Some(1), patch: Some("~objects/a/8".into()), patch_page: Some(2) };
        assert!(patched(&whole).is_ok());
        for (entry, reason) in [
            (publication::OverlaidPage { patch: None, page: None, ..whole.clone() }, "names no patch"),
            (publication::OverlaidPage { page: None, patch_page: None, ..whole.clone() }, "names no page"),
            (publication::OverlaidPage { patch_page: None, ..whole.clone() }, "names no patch page"),
        ] {
            assert!(patched(&entry).unwrap_err().to_string().ends_with(reason));
        }
    }
}
