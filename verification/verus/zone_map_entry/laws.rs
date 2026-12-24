// What the writer and the reader of a page directory rely on for the summary of a page.

use crate::entry::{
    an_instant_keeps_its_bits, fields_of, one_reading, read_entry, same, sound, sound_flags_are_told, stored, write_entry,
    PageZoneMap, PAGE_ZONE_MAP_LEN,
};
use vstd::prelude::*;

verus! {

/// Two sound summaries with the same bytes say the same.
proof fn bytes_name_one_summary(a: PageZoneMap, b: PageZoneMap)
    requires sound(a), sound(b), stored(a) == stored(b),
    ensures same(a, b),
{
    one_reading(fields_of(a), fields_of(b));
    an_instant_keeps_its_bits(a.min_valid_from);
    an_instant_keeps_its_bits(b.min_valid_from);
    an_instant_keeps_its_bits(a.max_valid_to);
    an_instant_keeps_its_bits(b.max_valid_to);
}

/// A sound summary is written as its stored form.
fn a_sound_summary_is_stored(page: &PageZoneMap)
    requires sound(*page),
{
    let mut out: Vec<u8> = Vec::new();
    write_entry(&mut out, page);
    proof {
        sound_flags_are_told(*page);
        assert(out@ =~= stored(*page));
    }
}

/// The stored form of a sound summary reads back as that summary.
fn a_stored_summary_reads_back(page: &PageZoneMap, bytes: &[u8; PAGE_ZONE_MAP_LEN])
    requires sound(*page), bytes@ == stored(*page),
{
    match read_entry(bytes) {
        Ok(read) => {
            proof { bytes_name_one_summary(read, *page); }
            assert(same(read, *page));
        }
        Err(_) => { assert(false); }
    }
}

}
