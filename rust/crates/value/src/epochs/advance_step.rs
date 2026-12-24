//! What one entry of a committed record advances, and how far.
//!
//! The persisted fold and the embedded engine each say what their own writes are ([`Entry`]) and take the rest from here,
//! so one rule decides it for both. An entry that changes a row of a declaring table advances its domain: the whole of a
//! whole domain, and of a partitioned one the bucket of the row's key and of each value that the row is left with. A row
//! that leaves a value does not advance the bucket of that value. Lean `RTDB.Read.EpochSlice` proves what a reader may
//! conclude from an epoch that stood still. `verification/verus/epoch_step` mounts this file; the link area of the same
//! name binds `advances_domain`, `advances_erasure`, `advances_catalog` and `raise`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one entry of a committed record does to its table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: epoch_step
pub enum Entry {
    /// Defines or drops the table.
    Defines,
    /// Fixes how the table is placed.
    Places,
    /// Puts or deletes the row of one key.
    Row,
    /// Puts an image that names no readable key.
    Unnamed,
    /// Erases the row of one key, or some of its versions.
    Erases,
    /// Closes units, and names no row that carried one.
    Closes,
    /// Changes no row: a count, a binding, an index entry, or expired events folded into a kept total.
    Keeps,
}

/// How one change advances one domain: a whole domain by one, or the named buckets of a partitioned one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DomainAdvance {
    Whole,
    /// Bit i advances bucket i; [`DomainAdvance::EVERY_BUCKET`] advances them all.
    Partitioned { buckets: u64 },
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: epoch_step = RTDB.Read.EpochSlice.advancesCatalog
pub open spec fn advances_catalog(entry: Entry) -> bool {
    match entry {
        Entry::Defines => true,
        Entry::Places => true,
        Entry::Row => false,
        Entry::Unnamed => false,
        Entry::Erases => false,
        Entry::Closes => false,
        Entry::Keeps => false,
    }
}

/// `gates` says that the rows of the table decide what an erase reaches.
// lean-link: epoch_step = RTDB.Read.EpochSlice.advancesErasure
pub open spec fn advances_erasure(entry: Entry, gates: bool) -> bool {
    match entry {
        Entry::Defines => false,
        Entry::Places => false,
        Entry::Row => gates,
        Entry::Unnamed => gates,
        Entry::Erases => true,
        Entry::Closes => true,
        Entry::Keeps => false,
    }
}

/// Whether the entry advances one coordinate of the table's domain: the whole domain, or one bucket of a partitioned one.
/// `keyed` says that the bucket is the row key's, `valued` that a value of the image has it.
// lean-link: epoch_step = RTDB.Read.EpochSlice.advancesDomain
pub open spec fn advances_domain(entry: Entry, partitioned: bool, keyed: bool, valued: bool) -> bool {
    match entry {
        Entry::Defines => true,
        Entry::Places => false,
        Entry::Row => !partitioned || keyed || valued,
        Entry::Unnamed => true,
        Entry::Erases => !partitioned || keyed || valued,
        Entry::Closes => false,
        Entry::Keeps => false,
    }
}

/// The epoch after a record. It stays where it cannot rise.
// lean-link: epoch_step = RTDB.Read.EpochSlice.raise
pub open spec fn raise(epoch: nat, moved: bool) -> nat {
    if moved && epoch < u64::MAX { epoch + 1 } else { epoch }
}

/// Bucket `at` is in the set `buckets`.
pub open spec fn named(buckets: u64, at: u8) -> bool { (buckets >> (at as u64)) & 1u64 == 1u64 }

/// One of the values has the bucket `at`.
pub open spec fn leaves(values: Seq<Option<u8>>, at: u8) -> bool {
    exists|i: int| 0 <= i < values.len() && #[trigger] values[i] == Some(at)
}

pub open spec fn in_range(values: Seq<Option<u8>>) -> bool {
    forall|i: int| 0 <= i < values.len() && (#[trigger] values[i]) is Some ==> values[i]->0 < 64
}

/// The advance reaches the coordinate `at` of its domain, whose only coordinate is every `at` where it is whole.
pub open spec fn reaches(advance: Option<DomainAdvance>, at: u8) -> bool {
    match advance {
        None => false,
        Some(DomainAdvance::Whole) => true,
        Some(DomainAdvance::Partitioned { buckets }) => named(buckets, at),
    }
}

pub open spec fn fits(advance: Option<DomainAdvance>, partitioned: bool) -> bool {
    match advance {
        None => true,
        Some(DomainAdvance::Whole) => !partitioned,
        Some(DomainAdvance::Partitioned { buckets }) => partitioned,
    }
}

proof fn every_bucket(at: u8)
    requires at < 64,
    ensures named(u64::MAX, at),
{
    let shift = at as u64;
    assert(u64::MAX == 0xffff_ffff_ffff_ffffu64);
    assert((0xffff_ffff_ffff_ffffu64 >> shift) & 1u64 == 1u64) by (bit_vector) requires shift < 64u64;
}

proof fn one_more_value(values: Seq<Option<u8>>, next: int, at: u8)
    requires 0 <= next < values.len(),
    ensures leaves(values.take(next + 1), at) <==> leaves(values.take(next), at) || values[next] == Some(at),
{
    let held = values.take(next);
    let more = values.take(next + 1);
    if leaves(held, at) {
        let i = choose|i: int| 0 <= i < held.len() && #[trigger] held[i] == Some(at);
        assert(more[i] == Some(at));
    }
    if values[next] == Some(at) { assert(more[next] == Some(at)); }
    if leaves(more, at) {
        let i = choose|i: int| 0 <= i < more.len() && #[trigger] more[i] == Some(at);
        if i < next { assert(held[i] == Some(at)); }
    }
}

} // verus!

/// Whether bucket `at` is in the set `buckets`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < 64,
    ensures out == named(buckets, at),
))]
pub fn holds(buckets: u64, at: u8) -> bool { (buckets >> (at as u64)) & 1 == 1 }

/// The buckets of either set.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|at: u8| at < 64 ==> (#[trigger] named(out, at) <==> named(left, at) || named(right, at)),
))]
pub fn joined(left: u64, right: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: u8| at < 64 implies (#[trigger] named(left | right, at) <==> named(left, at) || named(right, at)) by {
            let shift = at as u64;
            assert(((left | right) >> shift) & 1u64 == 1u64 <==> (left >> shift) & 1u64 == 1u64 || (right >> shift) & 1u64 == 1u64)
                by (bit_vector) requires shift < 64u64;
        }
    }
    left | right
}

/// The buckets of `left` that `right` does not hold.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|at: u8| at < 64 ==> (#[trigger] named(out, at) <==> named(left, at) && !named(right, at)),
))]
pub fn beyond(left: u64, right: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: u8| at < 64 implies (#[trigger] named(left & !right, at) <==> named(left, at) && !named(right, at)) by {
            let shift = at as u64;
            assert(((left & !right) >> shift) & 1u64 == 1u64 <==> (left >> shift) & 1u64 == 1u64 && !((right >> shift) & 1u64 == 1u64))
                by (bit_vector) requires shift < 64u64;
        }
    }
    left & !right
}

/// The set of one bucket.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bucket < 64,
    ensures forall|at: u8| at < 64 ==> (#[trigger] named(out, at) <==> at == bucket),
))]
pub fn single(bucket: u8) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: u8| at < 64 implies (#[trigger] named(1u64 << (bucket as u64), at) <==> at == bucket) by {
            let shift = at as u64;
            let set = bucket as u64;
            assert(((1u64 << set) >> shift) & 1u64 == 1u64 <==> shift == set) by (bit_vector)
                requires shift < 64u64, set < 64u64;
        }
    }
    1u64 << (bucket as u64)
}

/// The buckets of a row: its key's, and that of each value that it is left with.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key < 64, in_range(values@),
    ensures forall|at: u8| at < 64 ==> (#[trigger] named(out, at) <==> at == key || leaves(values@, at)),
))]
fn row_buckets(key: u8, values: &[Option<u8>]) -> u64 {
    let mut buckets = single(key);
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= values@.len(), in_range(values@),
            forall|at: u8| at < 64 ==> (#[trigger] named(buckets, at) <==> at == key || leaves(values@.take(next as int), at)),
        decreases values@.len() - next,
    ))]
    while next < values.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: u8| at < 64 implies (#[trigger] leaves(values@.take(next + 1), at)
                <==> leaves(values@.take(next as int), at) || values@[next as int] == Some(at)) by {
                one_more_value(values@, next as int, at);
            }
        }
        if let Some(bucket) = values[next] { buckets = joined(buckets, single(bucket)); }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(values@.take(next as int) =~= values@); }
    buckets
}

/// Whether the entry advances the catalog epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advances_catalog(entry)))]
pub fn moves_catalog(entry: Entry) -> bool { matches!(entry, Entry::Defines | Entry::Places) }

/// Whether the entry advances the erasure epoch. `gates` says that the rows of its table decide what an erase reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advances_erasure(entry, gates)))]
pub fn moves_erasure(entry: Entry, gates: bool) -> bool {
    match entry {
        Entry::Erases | Entry::Closes => true,
        Entry::Row | Entry::Unnamed => gates,
        Entry::Defines | Entry::Places | Entry::Keeps => false,
    }
}

/// How the entry advances its table's domain, `None` where it does not. `key` is the bucket of the row's key, and `values`
/// those of the values that the entry leaves in the partition columns, none for a removal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key < 64, in_range(values@),
    ensures
        fits(out, partitioned),
        forall|at: u8| at < 64 ==>
            (#[trigger] reaches(out, at) <==> advances_domain(entry, partitioned, at == key, leaves(values@, at))),
))]
pub fn domain_advance(entry: Entry, partitioned: bool, key: u8, values: &[Option<u8>]) -> Option<DomainAdvance> {
    match entry {
        Entry::Places | Entry::Closes | Entry::Keeps => None,
        Entry::Row | Entry::Erases =>
            Some(if partitioned { DomainAdvance::Partitioned { buckets: row_buckets(key, values) } } else { DomainAdvance::Whole }),
        Entry::Defines | Entry::Unnamed =>
            Some(every(partitioned)),
    }
}

/// The advance of every epoch of a domain: what a definition of its table and a restore do to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        fits(Some(out), partitioned),
        forall|at: u8| at < 64 ==> #[trigger] reaches(Some(out), at),
))]
pub fn every(partitioned: bool) -> DomainAdvance {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: u8| at < 64 implies #[trigger] named(u64::MAX, at) by { every_bucket(at); }
    }
    if partitioned { DomainAdvance::Partitioned { buckets: u64::MAX } } else { DomainAdvance::Whole }
}

/// Advances the epoch of each bucket in the set `moved`, and no other.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|at: u8| at < 64 ==>
        (#[trigger] final(epochs)@[at as int]) as nat == raise(old(epochs)@[at as int] as nat, named(moved, at)),
))]
pub fn advance_buckets(epochs: &mut [u64; 64], moved: u64) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost was = epochs@; }
    let mut at = 0u8;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 64, epochs@.len() == 64, was.len() == 64,
            forall|i: u8| at <= i < 64 ==> #[trigger] epochs@[i as int] == was[i as int],
            forall|i: u8| i < at ==> (#[trigger] epochs@[i as int]) as nat == raise(was[i as int] as nat, named(moved, i)),
        decreases 64 - at,
    ))]
    while at < 64 {
        let bucket = at as usize;
        let epoch = next_epoch(epochs[bucket], holds(moved, at));
        epochs[bucket] = epoch;
        at += 1;
    }
}

/// The epoch after a record that moved it, or did not.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as nat == raise(epoch as nat, moved)))]
pub fn next_epoch(epoch: u64, moved: bool) -> u64 { if moved && epoch < u64::MAX { epoch + 1 } else { epoch } }
