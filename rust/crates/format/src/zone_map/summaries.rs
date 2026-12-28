//! The summaries of a directory's pages, one stored entry behind the other in page order.
//! `verification/verus/directory_parts` mounts this file.

#![allow(unexpected_cfgs)]

use super::entry::{PAGE_ZONE_MAP_LEN, PageZoneMap, Unsound, read_entry};
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use {
    super::entry::{sound, stored},
    rtdb_storage_encoding::field::{a_take_splits, joined, one_more_entry},
    vstd::prelude::*,
};

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn entries_of(pages: Seq<PageZoneMap>) -> Seq<Seq<u8>> {
    Seq::new(pages.len(), |i: int| stored(pages[i]))
}

}

/// Takes the summaries of the next `count` pages. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(pages) ==> pages@.len() == count
        && (forall|i: int| 0 <= i < count ==> sound(#[trigger] pages@[i]))
        && (*old(input))@ == joined(entries_of(pages@)) + (*final(input))@,
    out is Err ==> *final(input) == *old(input),
))]
pub(super) fn read_summaries<'a>(input: &mut &'a [u8], count: usize) -> Result<Vec<PageZoneMap>, Unsound> {
    let mut rest: &'a [u8] = *input;
    let mut pages: Vec<PageZoneMap> = Vec::with_capacity(count);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entries_of(pages@) =~= Seq::<Seq<u8>>::empty());
        assert((*old(input))@ =~= joined(entries_of(pages@)) + rest@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            *input == *old(input), pages@.len() <= count,
            forall|i: int| 0 <= i < pages@.len() ==> sound(#[trigger] pages@[i]),
            (*old(input))@ == joined(entries_of(pages@)) + rest@,
        decreases count - pages@.len(),
    ))]
    while pages.len() < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost held = pages@;
            let ghost before = rest@;
        }
        let entry = match field::array::<PAGE_ZONE_MAP_LEN>(&mut rest) { Some(entry) => entry, None => return Err(Unsound::Truncated) };
        let page = match read_entry(&entry) { Ok(page) => page, Err(why) => return Err(why) };
        pages.push(page);
        #[cfg(verus_keep_ghost)]
        proof! {
            a_take_splits(before, PAGE_ZONE_MAP_LEN as int);
            assert(entries_of(pages@) =~= entries_of(held).push(stored(page)));
            one_more_entry(entries_of(held), stored(page));
            assert(joined(entries_of(held)) + (stored(page) + rest@) =~= joined(entries_of(held)) + stored(page) + rest@);
        }
    }
    *input = rest;
    Ok(pages)
}
