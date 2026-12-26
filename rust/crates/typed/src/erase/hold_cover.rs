//! Which versions an erase under a hold copies.
//!
//! An erase closes every version that carries one of its units, and its hold is on some units of its own. The copies are exactly
//! the versions that carry one of these: one too few is evidence lost, one too many keeps what nobody holds. Lean
//! `RTDB.Erase.HeldCopy` proves what that choice gives a hold. The Verus area is `hold_cover`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: hold_cover = RTDB.Erase.HeldCopy.shown
pub open spec fn shown(source: bool, suffix: Option<usize>) -> bool {
    source || suffix == Some(32usize)
}

// lean-link: hold_cover = RTDB.Erase.HeldCopy.ordinary
pub open spec fn ordinary(held: bool, preparation: bool, visible: bool, generation: bool) -> bool {
    !held && !preparation && !visible && !generation
}

// lean-link: hold_cover = RTDB.Erase.HeldCopy.header
pub open spec fn header(width: usize, limit: usize, subjects: usize) -> bool {
    0 < width && width <= limit && 0 < subjects
}

// lean-link: hold_cover = RTDB.Erase.HeldCopy.record
pub open spec fn record(width: usize, limit: usize, copies: bool, bindings: bool) -> bool {
    0 < width && width <= limit && !copies && !bindings
}

// lean-link: hold_cover = RTDB.Erase.HeldCopy.erasable
pub open spec fn erasable(preparation: bool, source: bool, keeping: bool, paired: Option<bool>) -> bool {
    !preparation && !source && (paired == None || (paired == Some(true) && !keeping))
}

// lean-link: hold_cover = RTDB.Erase.HeldCopy.keyWidth
pub open spec fn key_width(width: usize, limit: usize) -> bool {
    0 < width && width <= limit
}

// lean-link: hold_cover = RTDB.Erase.HeldCopy.identifies
pub open spec fn identifies(hold_width: usize, same_source: bool) -> bool {
    0 < hold_width && same_source
}

// lean-link: hold_cover = RTDB.Erase.HeldCopy.attached
pub open spec fn attached(only_expected: bool, omitted_generations_only: bool) -> bool {
    only_expected && omitted_generations_only
}

pub type Held<V> = spec_fn(V) -> bool;

/// The versions that `covers` holds for, each as often as it stands in `versions` and in the same order.
pub open spec fn under<V>(versions: Seq<V>, covers: spec_fn(V) -> bool) -> Seq<V>
    decreases versions.len()
{
    if versions.len() == 0 {
        Seq::empty()
    } else {
        let before = under(versions.drop_last(), covers);
        if covers(versions.last()) { before.push(versions.last()) } else { before }
    }
}

pub open spec fn total_covers<V, C: Fn(&V) -> bool>(covers: C) -> bool {
    &&& forall|version: &V| #[trigger] call_requires(covers, (version,))
    &&& forall|version: &V, a: bool, b: bool|
        #[trigger] call_ensures(covers, (version,), a) && #[trigger] call_ensures(covers, (version,), b) ==> a == b
}

pub open spec fn held_of<V, C: Fn(&V) -> bool>(covers: C) -> Held<V> {
    |version: V| choose|answer: bool| call_ensures(covers, (&version,), answer)
}

proof fn total_covers_projects<V, C: Fn(&V) -> bool>(covers: C)
    requires total_covers(covers),
    ensures
        forall|version: &V, answer: bool| #[trigger] call_ensures(covers, (version,), answer) ==> answer == held_of(covers)(*version),
{
    assert forall|version: &V, answer: bool| #[trigger] call_ensures(covers, (version,), answer)
        implies answer == held_of(covers)(*version) by {
        assert(exists|y: bool| call_ensures(covers, (version,), y));
        let c = choose|y: bool| call_ensures(covers, (version,), y);
        assert(call_ensures(covers, (version,), c));
        assert(held_of(covers)(*version) == c);
    }
}

}

/// Only a record marker or the complete digest following the hold tag is public.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shown(source, suffix)))]
pub(crate) fn copy_member(source: bool, suffix: Option<usize>) -> bool {
    source || matches!(suffix, Some(32))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ordinary(held, preparation, visible, generation)))]
pub(crate) fn hold_subject(held: bool, preparation: bool, visible: bool, generation: bool) -> bool {
    !(held || preparation || visible || generation)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == header(width, limit, subjects)))]
pub(crate) fn hold_header(width: usize, limit: usize, subjects: usize) -> bool {
    width != 0 && width <= limit && subjects != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == record(width, limit, copies, bindings)))]
pub(crate) fn hold_record(width: usize, limit: usize, copies: bool, bindings: bool) -> bool {
    width != 0 && width <= limit && !(copies || bindings)
}

/// A held digest needs its own companion in the erase and excludes keeping copies.
/// A direct unit has no companion question.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == erasable(preparation, source, keeping, paired)))]
pub(crate) fn erase_target(preparation: bool, source: bool, keeping: bool, paired: Option<bool>) -> bool {
    if preparation || source { return false; }
    match paired {
        None => true,
        Some(named) => !keeping && named,
    }
}

/// The source id, place and each unit of a decoded held image all obey this bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_width(width, limit)))]
pub(crate) fn image_key(width: usize, limit: usize) -> bool {
    width >= 1 && width <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == identifies(hold_width, same_source)))]
pub(crate) fn copy_identity(hold_width: usize, same_source: bool) -> bool {
    same_source && hold_width != 0
}

/// The stored units may differ from the full attachment set only by omitted generations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == attached(only_expected, omitted_generations_only)))]
pub(crate) fn copy_attachments(only_expected: bool, omitted_generations_only: bool) -> bool {
    omitted_generations_only && only_expected
}

/// The versions that `covers` answers for, in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_covers(covers),
    ensures out@ == under(versions@, held_of(covers)),
))]
pub fn covered<V: Copy, C: Fn(&V) -> bool>(versions: &[V], covers: C) -> Vec<V> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost held = held_of(covers); }
    #[cfg(verus_keep_ghost)]
    proof! { total_covers_projects(covers); }
    let mut out: Vec<V> = Vec::new();
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= versions@.len(),
            forall|version: &V| #[trigger] call_requires(covers, (version,)),
            forall|version: &V, answer: bool| #[trigger] call_ensures(covers, (version,), answer) ==> answer == held(*version),
            out@ == under(versions@.take(next as int), held),
        decreases versions@.len() - next,
    ))]
    while next < versions.len() {
        let version = versions[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            let longer = versions@.take(next + 1);
            assert(longer.drop_last() =~= versions@.take(next as int));
            assert(longer.last() == version);
        }
        if covers(&version) { out.push(version); }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(versions@.take(next as int) =~= versions@); }
    out
}

#[cfg(test)]
mod tests {
    use super::covered;

    #[test]
    fn each_covered_version_is_taken_once_in_its_order_and_no_other() {
        assert_eq!(covered(&[5, 2, 7, 2, 4], |version| version % 2 == 0), [2, 2, 4]);
        assert_eq!(covered(&[1, 2], |_| false), Vec::<i32>::new());
        assert_eq!(covered(&[1, 2], |_| true), [1, 2]);
        assert_eq!(covered(&[], |_: &i32| true), Vec::<i32>::new());
    }
}
