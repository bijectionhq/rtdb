use std::collections::BTreeMap;

use rtdb_format::log::proto::publication;
use rtdb_store::{error::Error, key::ObjectKey, error::Result};
use rtdb_unit_store::page_view::{PageView, PatchPage};

/// `base` read through the overlay a reader's view of a published object records.
pub fn page_view(base: ObjectKey, overlay: &publication::PageOverlay) -> Result<PageView> {
    let pages = overlay.pages.iter().map(|page| {
        let patch = ObjectKey::new(page.patch.clone().ok_or_else(|| malformed("an overlaid page names no patch"))?)?;
        Ok((page.page.ok_or_else(|| malformed("an overlaid page names no page"))?,
            PatchPage { patch, page: page.patch_page.ok_or_else(|| malformed("an overlaid page names no patch page"))? }))
    }).collect::<Result<BTreeMap<_, _>>>()?;
    if pages.len() != overlay.pages.len() { return Err(malformed("an overlay names one page twice")) }
    PageView::new(base, pages)
}

/// The overlay a reader's view of a published object records for this view.
pub fn page_overlay(view: &PageView) -> publication::PageOverlay {
    publication::PageOverlay {
        pages: view.pages().iter().map(|(page, patch)| publication::OverlaidPage {
            page: Some(*page), patch: Some(patch.patch.as_str().to_owned()), patch_page: Some(patch.page),
        }).collect(),
    }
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
}
