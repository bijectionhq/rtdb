//! The stamps of an index entry whose record moves to another position before it is appended.
//!
//! A decision derives its entries at the position and time that it expects. Where another record takes that position first, the
//! entries move and are not derived again. A replay derives them at the position that the log holds, so a moved entry must
//! equal the entry that the derivation gives there. The head and a reopened head would list different versions otherwise.
//!
//! An entry carries the stamp of the record that wrote it and the stamp of the row version that it comes from. A sliced section
//! also has the encoded version inside the key, before the sixteen bytes of the valid slice.
//!
//! The Verus area `moved_entry` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of a valid slice at the end of a sliced key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const SLICE: usize = 16;
/// The bytes of an encoded version ([`crate::projection::VersionId::ENCODED`]).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const VERSION: usize = 40;

/// A log position and the system time of its record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stamp {
    pub position: u64,
    pub time: i64,
}

/// The two stamps of an entry.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EntryStamps {
    /// The record that wrote the entry.
    pub written: Stamp,
    /// The row version that the entry comes from. For a retraction it can be older than the record.
    pub version: Stamp,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The record at `old` wrote the entry, and a version at the position of `old` has its time.
pub open spec fn carries(entry: EntryStamps, old: Stamp) -> bool {
    entry.written == old && (entry.version.position == old.position ==> entry.version == old)
}

pub open spec fn moved_spec(entry: EntryStamps, old: Stamp, new: Stamp) -> EntryStamps {
    EntryStamps { written: new, version: if entry.version == old { new } else { entry.version } }
}

/// `key` is `before`, the version `version` and a valid slice `slice`.
pub open spec fn sliced_key(key: Seq<u8>, before: Seq<u8>, version: Seq<u8>, slice: Seq<u8>) -> bool {
    version.len() == VERSION && slice.len() == SLICE && key == before + version + slice
}

/// Where the version of a sliced key begins.
pub open spec fn version_at(key: Seq<u8>) -> int { key.len() - SLICE - VERSION }

pub open spec fn holds_version_spec(key: Seq<u8>, version: Seq<u8>) -> bool {
    version_at(key) >= 0 && key.subrange(version_at(key), key.len() - SLICE) == version
}

}

/// The stamps of `entry` once its record moved from `old` to `new`. `None` where the record at `old` did not write it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if carries(entry, old) { Some(moved_spec(entry, old, new)) } else { None },
))]
pub fn moved(entry: EntryStamps, old: Stamp, new: Stamp) -> Option<EntryStamps> {
    if entry.written.position != old.position || entry.written.time != old.time { return None; }
    if entry.version.position != old.position { return Some(EntryStamps { written: new, version: entry.version }); }
    if entry.version.time != old.time { return None; }
    Some(EntryStamps { written: new, version: new })
}

/// Whether the sliced `key` holds the encoded `version` before its valid slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds_version_spec(key@, version@)))]
pub fn holds_version(key: &[u8], version: &[u8; VERSION]) -> bool {
    if key.len() < VERSION + SLICE { return false; }
    let start = key.len() - SLICE - VERSION;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= VERSION, start == version_at(key@), start + VERSION + SLICE == key@.len(), key@.len() <= usize::MAX,
            forall|i: int| 0 <= i < at ==> #[trigger] key@[start + i] == version@[i],
        decreases VERSION - at,
    ))]
    while at < VERSION {
        if key[start + at] != version[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(key@.subrange(start as int, key@.len() - SLICE)[at as int] != version@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < VERSION implies key@.subrange(start as int, key@.len() - SLICE)[i] == version@[i] by {
            assert(key@[start + i] == version@[i]);
        }
        assert(key@.subrange(start as int, key@.len() - SLICE) =~= version@);
    }
    true
}

/// Writes `new` over the version `old` in a sliced `key`. Whether it held `old`; a key that did not is unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == holds_version_spec(old(key)@, prior@),
        !out ==> final(key)@ == old(key)@,
        out ==> final(key)@ == old(key)@.subrange(0, version_at(old(key)@)) + new@
            + old(key)@.subrange(old(key)@.len() - SLICE, old(key)@.len() as int),
))]
pub fn replace_version(key: &mut [u8], prior: &[u8; VERSION], new: &[u8; VERSION]) -> bool {
    if !holds_version(key, prior) { return false; }
    let start = key.len() - SLICE - VERSION;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost first: Seq<u8> = key@; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= VERSION, start == version_at(first), start + VERSION + SLICE == first.len(), key@.len() == first.len(), first.len() <= usize::MAX,
            forall|i: int| 0 <= i < first.len() ==> #[trigger] key@[i]
                == if start <= i < start + at { new@[i - start] } else { first[i] },
        decreases VERSION - at,
    ))]
    while at < VERSION {
        key[start + at] = new[at];
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(key@ =~= first.subrange(0, start as int) + new@ + first.subrange(first.len() - SLICE, first.len() as int));
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_moved_entry_has_the_stamps_of_its_new_position() {
        let (old, new, earlier) = (Stamp { position: 7, time: 70 }, Stamp { position: 9, time: 90 }, Stamp { position: 3, time: 30 });
        let own = EntryStamps { written: old, version: old };
        assert_eq!(moved(own, old, new), Some(EntryStamps { written: new, version: new }));
        let retraction = EntryStamps { written: old, version: earlier };
        assert_eq!(moved(retraction, old, new), Some(EntryStamps { written: new, version: earlier }));
        assert_eq!(moved(retraction, earlier, new), None);
        assert_eq!(moved(EntryStamps { written: old, version: Stamp { position: 7, time: 71 } }, old, new), None);
    }

    #[test]
    fn the_version_in_a_sliced_key_is_the_only_part_that_changes() {
        let (old, new) = ([1; VERSION], [2; VERSION]);
        let key = |version: &[u8; VERSION]| [&[8, 9][..], version, &[3; SLICE]].concat();
        let mut held = key(&old);
        assert!(replace_version(&mut held, &old, &new));
        assert_eq!(held, key(&new));
        assert!(!replace_version(&mut held, &old, &new));
        assert_eq!(held, key(&new));
        assert!(!holds_version(&old, &old));
    }
}
