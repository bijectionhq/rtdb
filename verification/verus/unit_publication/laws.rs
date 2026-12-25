//! When a unit counts as stored, and which writes a disposal finds.

use crate::{
    answer_step::{compared, read_back, unless, Content},
    family::KeyFamily,
    writer_kind::{announcement, Announcement, EndMark},
};
use vstd::prelude::*;

verus! {

/// A read that failed says neither that the object is gone nor that it is there.
fn a_failed_read_says_nothing_of_the_object(lost: u8) {
    let missing = |error: &u8| -> (out: bool) ensures out == (*error == 0) { *error == 0 };
    let read: Result<u64, u8> = Err(lost);
    let answer = unless(read, missing);
    assert(lost != 0 ==> answer is Err);
    assert(lost == 0 ==> answer == Ok::<Option<u64>, u8>(None));
}

/// An upload is spared only where the object under the name has the size and the digest of the unit.
fn other_bytes_never_count_as_the_unit(size: u64, listed: Option<[u8; 32]>, same: bool, read: u64, digest: [u8; 32], own_size: u64, own: [u8; 32])
{
    let mut content = compared(size, listed.as_ref(), own_size, &own);
    if let Content::Unread = content { content = read_back(same, read, &digest, own_size, &own); }
    assert(content is Same ==> size == own_size && (listed matches Some(known) ==> known@ =~= own@)
        && (listed is None ==> same && read == own_size && digest@ =~= own@));
}

/// Each name whose object is deleted through a register was announced before its first byte.
fn nothing_is_stored_unannounced(family: KeyFamily) {
    let announced = announcement(family);
    assert((family.storage() is Unit || family is RootOfPositions) ==> !(announced is Nothing));
}

/// What a relative reads of the erases, and writes there, ends only with the later mark. A root ends with the writers.
fn the_erase_ledger_outlives_the_writers(family: KeyFamily) {
    if let Announcement::Name(kind) = announcement(family) {
        let mark = kind.ended_by();
        assert((mark is Erases) == (family is EraseLedger || family is EraseProgress));
    }
}

}
