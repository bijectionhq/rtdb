//! What a point read of the entity history charges for, how many files it reads at a time, and when it reads again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A number of bytes, or the most that the count holds.
pub(super) open spec fn capped(total: int) -> int { if total <= usize::MAX { total } else { usize::MAX as int } }

/// The bytes that so many versions take, with the keys that they name.
pub(super) open spec fn versions_take(rows: int, key_bytes: int) -> int { capped(4096 + 384 * rows + key_bytes) }

/// The bytes that a charge grows to, so that it doubles at least.
pub(super) open spec fn grown_to(held: int, needed: int) -> int { if needed > capped(2 * held) { needed } else { capped(2 * held) } }

}

/// A number of bytes, or the most that the count holds. A count that is too large stays too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(total as int)))]
pub(super) fn bounded(total: u128) -> usize {
    if total <= usize::MAX as u128 { total as usize } else { usize::MAX }
}

/// Whether the entity history answers a read: of one valid and one system time, in a table whose history is still kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !retired && one_system_time && one_valid_time))]
pub(super) fn answers(retired: bool, one_system_time: bool, one_valid_time: bool) -> bool {
    !retired && one_system_time && one_valid_time
}

/// Whether a read that ran out of memory is made again, without what it held beyond its rows. A read that held nothing more
/// would run out again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exhausted && (read_ahead || keeps_pages)))]
pub(super) fn reads_again(exhausted: bool, read_ahead: bool, keeps_pages: bool) -> bool {
    exhausted && (read_ahead || keeps_pages)
}

/// Whether the reads under way are awaited before the error is told, so that the read that follows has their memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> read_ahead && exhausted))]
pub(super) fn awaits_reads(read_ahead: bool, exhausted: bool) -> bool {
    read_ahead && exhausted
}

/// Whether another file may be opened beside those that are being read. Eight are read at a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> under_way + 1 <= 8))]
pub(super) fn opens_more(under_way: usize) -> bool {
    under_way < 8
}

/// Whether a directory kept in memory is the one that the catalog names: its lease still serves, and it was read for this
/// owner, under this root and from this range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted && same_owner && same_root && same_range))]
pub(super) fn serves_directory(admitted: bool, same_owner: bool, same_root: bool, same_range: bool) -> bool {
    admitted && same_owner && same_root && same_range
}

/// Whether a page kept in memory is the one that the directory names: its lease still serves, and it was read under this root
/// and from this range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted && same_root && same_range))]
pub(super) fn serves_page(admitted: bool, same_root: bool, same_range: bool) -> bool {
    admitted && same_root && same_range
}

/// Two counts together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(held + more)))]
pub(super) fn sum(held: usize, more: usize) -> usize {
    bounded(held as u128 + more as u128)
}

/// The bytes that a read takes for the keys that it is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(4096 + 480 * keys)))]
pub(super) fn keys_charge(keys: usize) -> usize {
    bounded(4096 + 480 * (keys as u128))
}

/// The bytes that the versions held so far take.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == versions_take(rows as int, key_bytes as int)))]
pub(super) fn versions_charge(rows: usize, key_bytes: usize) -> usize {
    bounded(4096 + 384 * (rows as u128) + key_bytes as u128)
}

/// The bytes that a directory takes once it is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(4096 + 2 * length)))]
pub(super) fn directory_charge(length: usize) -> usize {
    bounded(4096 + 2 * (length as u128))
}

/// The bytes that a page of history takes once it is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(4096 + 4 * length)))]
pub(super) fn page_charge(length: usize) -> usize {
    bounded(4096 + 4 * (length as u128))
}

/// What a charge must grow to. None where it covers the need already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> needed <= held,
        out matches Some(bytes) ==> bytes == grown_to(held as int, needed as int),
))]
pub(super) fn grown(held: usize, needed: usize) -> Option<usize> {
    if needed <= held { return None; }
    let doubled = sum(held, held);
    if needed > doubled { Some(needed) } else { Some(doubled) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_charge_never_starts_again_and_doubles_as_it_grows() {
        assert_eq!((keys_charge(2), versions_charge(3, 5)), (4096 + 960, 4096 + 1152 + 5));
        assert_eq!((directory_charge(10), page_charge(10)), (4116, 4136));
        assert_eq!((keys_charge(usize::MAX), versions_charge(usize::MAX, usize::MAX), sum(usize::MAX, 1)), (usize::MAX, usize::MAX, usize::MAX));
        assert_eq!((grown(10, 10), grown(10, 11), grown(10, 21), grown(usize::MAX - 1, usize::MAX)), (None, Some(20), Some(21), Some(usize::MAX)));
    }

    #[test]
    fn a_read_is_made_again_only_where_it_held_more_than_its_rows() {
        assert!(reads_again(true, true, false) && reads_again(true, false, true));
        assert!(!reads_again(true, false, false) && !reads_again(false, true, true));
        assert!(opens_more(7) && !opens_more(8));
    }
}
