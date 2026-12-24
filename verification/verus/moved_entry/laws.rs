//! Laws of the index entries of a record that moves to another position.

use crate::moved_entry::{moved, replace_version, sliced_key, version_at, EntryStamps, Stamp, SLICE, VERSION};
use vstd::prelude::*;

verus! {

/// The stamps that the derivation gives an entry of the record at `at`: of the record's own version, or of an earlier one that
/// the record ends.
spec fn derived(at: Stamp, ended: Option<Stamp>) -> EntryStamps {
    EntryStamps { written: at, version: match ended { Some(version) => version, None => at } }
}

/// MOVED-ENTRY-1: a moved entry has the stamps that the derivation gives at the new position, so a replay, which derives the
/// entries there, has the same ones. An entry that ends an earlier version still names that version.
fn a_moved_entry_is_the_derived_one(entry: EntryStamps, ended: Option<Stamp>, old: Stamp, new: Stamp) -> (out: Option<EntryStamps>)
    requires
        entry == derived(old, ended),
        ended matches Some(version) ==> version.position < old.position,
    ensures out == Some(derived(new, ended)),
{
    moved(entry, old, new)
}

/// MOVED-ENTRY-2: an entry that another record wrote is refused, and none is moved in part.
fn an_entry_of_another_record_is_refused(entry: EntryStamps, old: Stamp, new: Stamp) -> (out: Option<EntryStamps>)
    requires entry.written != old,
    ensures out is None,
{
    moved(entry, old, new)
}

/// MOVED-ENTRY-3: the key of a sliced section is after the move the key with the new version in it. Its prefix and its valid
/// slice stay.
fn a_moved_key_is_the_derived_one(
    key: &mut [u8], old_version: &[u8; VERSION], new_version: &[u8; VERSION], Ghost(before): Ghost<Seq<u8>>, Ghost(slice): Ghost<Seq<u8>>,
) -> (out: bool)
    requires sliced_key(old(key)@, before, old_version@, slice),
    ensures out, sliced_key(final(key)@, before, new_version@, slice),
{
    proof {
        let start = version_at(key@);
        assert(start == before.len());
        assert(key@.subrange(start, key@.len() - SLICE) =~= old_version@);
        assert(key@.subrange(0, start) =~= before);
        assert(key@.subrange(key@.len() - SLICE, key@.len() as int) =~= slice);
    }
    replace_version(key, old_version, new_version)
}

}
