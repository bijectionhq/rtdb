//! A checkpoint can store sections on separate pages. Family lookup
//! observes the first matching frame, while re-encoding a page also
//! observes relative order within that page.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::schema::Framed;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Entry {
    pub(super) sections: Vec<Framed>,
}

#[allow(clippy::derivable_impls, reason = "The mounted proof needs the empty entry contract.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Entry {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.frames().len() == 0))]
    fn default() -> Self { Self { sections: Vec::new() } }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Entry {
        pub closed spec fn frames(&self) -> Seq<Framed> { self.sections@ }

        pub(super) proof fn as_frames(&self)
            ensures self.frames() == self.sections@,
        {}
    }

    pub open spec fn member(key: Seq<char>, names: Seq<&str>) -> bool {
        exists|i: int| 0 <= i < names.len() && #[trigger] names[i]@ == key
    }

    #[verifier::opaque]
    pub open spec fn lookup(xs: Seq<Framed>, key: Seq<char>) -> Option<Framed>
        decreases xs.len(),
    {
        if xs.len() == 0 { None }
        else {
            let prev = lookup(xs.drop_last(), key);
            if prev is None && xs.last().fields().0 == key { Some(xs.last()) }
            else { prev }
        }
    }

    pub open spec fn page(xs: Seq<Framed>, names: Seq<&str>, side: bool) -> Seq<Framed> {
        xs.filter(|f: Framed| member(f.fields().0, names) == side)
    }

    pub open spec fn placed(xs: Seq<Framed>, names: Seq<&str>, side: bool) -> bool {
        forall|i: int| 0 <= i < xs.len() ==> member(#[trigger] xs[i].fields().0, names) == side
    }

    pub proof fn concatenated(xs: Seq<Framed>, ys: Seq<Framed>, key: Seq<char>)
        ensures lookup(xs + ys, key) == if lookup(xs, key) is Some { lookup(xs, key) } else { lookup(ys, key) },
        decreases ys.len(),
    {
        reveal(lookup);
        if ys.len() > 0 {
            concatenated(xs, ys.drop_last(), key);
            assert((xs + ys).drop_last() =~= xs + ys.drop_last());
            assert((xs + ys).last() == ys.last());
        } else {
            assert(xs + ys =~= xs);
        }
    }
    // A caller can impose any per-family admission rule. Splitting
    // and joining must preserve that rule and uniqueness together.
    #[verifier::opaque]
    pub open spec fn admitted(xs: Seq<Framed>, accepts: spec_fn(Seq<char>) -> bool) -> bool
        decreases xs.len(),
    {
        if xs.len() == 0 { true } else {
            let key = xs.last().fields().0;
            accepts(key) && lookup(xs.drop_last(), key) is None && admitted(xs.drop_last(), accepts)
        }
    }

    pub proof fn on_side(xs: Seq<Framed>, names: Seq<&str>, side: bool, key: Seq<char>)
        ensures
            placed(page(xs, names, side), names, side),
            lookup(page(xs, names, side), key) ==
                if member(key, names) == side { lookup(xs, key) } else { None },
        decreases xs.len(),
    {
        reveal(lookup);
        reveal(Seq::filter);
        if xs.len() == 0 { return; }
        let prev = xs.drop_last();
        let last = xs.last();
        on_side(prev, names, side, key);
        if member(last.fields().0, names) == side {
            let keep = page(prev, names, side);
            let result = page(xs, names, side);
            assert(result == keep.push(last));
            assert(result.drop_last() =~= keep);
            assert forall|i: int| 0 <= i < result.len() implies
                member(#[trigger] result[i].fields().0, names) == side by {
                if i < keep.len() { assert(result[i] == keep[i]); }
            }
        }
    }

    pub proof fn admitted_side(xs: Seq<Framed>, names: Seq<&str>, side: bool,
        accepts: spec_fn(Seq<char>) -> bool)
        requires admitted(xs, accepts),
        ensures admitted(page(xs, names, side), accepts),
        decreases xs.len(),
    {
        reveal(admitted);
        reveal(Seq::filter);
        if xs.len() == 0 { return; }
        let prev = xs.drop_last();
        let last = xs.last();
        admitted_side(prev, names, side, accepts);
        if member(last.fields().0, names) == side {
            on_side(prev, names, side, last.fields().0);
            let keep = page(prev, names, side);
            let result = page(xs, names, side);
            assert(result == keep.push(last));
            assert(result.drop_last() =~= keep);
        }
    }

    pub proof fn excluded(xs: Seq<Framed>, names: Seq<&str>, side: bool, key: Seq<char>)
        requires placed(xs, names, side), member(key, names) != side,
        ensures lookup(xs, key) == None,
        decreases xs.len(),
    {
        reveal(lookup);
        if xs.len() == 0 { return; }
        let prev = xs.drop_last();
        assert forall|i: int| 0 <= i < prev.len() implies
            member(#[trigger] prev[i].fields().0, names) == side by { assert(prev[i] == xs[i]); }
        assert(member(xs[xs.len() - 1].fields().0, names) == side);
        excluded(prev, names, side, key);
    }

    pub proof fn admitted_join(xs: Seq<Framed>, ys: Seq<Framed>, names: Seq<&str>,
        accepts: spec_fn(Seq<char>) -> bool)
        requires placed(xs, names, false), placed(ys, names, true),
            admitted(xs, accepts), admitted(ys, accepts),
        ensures admitted(xs + ys, accepts),
        decreases ys.len(),
    {
        reveal(admitted);
        if ys.len() == 0 { assert(xs + ys =~= xs); return; }
        let prev = ys.drop_last();
        let key = ys.last().fields().0;
        assert forall|i: int| 0 <= i < prev.len() implies
            member(#[trigger] prev[i].fields().0, names) == true by { assert(prev[i] == ys[i]); }
        assert(member(ys[ys.len() - 1].fields().0, names));
        admitted_join(xs, prev, names, accepts);
        excluded(xs, names, false, key);
        concatenated(xs, prev, key);
        assert((xs + ys).drop_last() =~= xs + prev);
        assert((xs + ys).last() == ys.last());
    }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == member(key@, names@),))]
fn listed(key: &str, names: &[&str]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= names.len(), forall|j: int| 0 <= j < i ==> #[trigger] names@[j]@ != key@,
        decreases names.len() - i,
    ))]
    while i < names.len() {
        if names[i] == key { return true; }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Entry {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.frames(),))]
    pub fn sections(&self) -> &[Framed] { self.sections.as_slice() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.frames().len() == 0),))]
    pub fn is_empty(&self) -> bool { self.sections.is_empty() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(f) => lookup(self.frames(), family@) == Some(*f),
            None => lookup(self.frames(), family@) == None,
        },
    ))]
    pub fn section(&self, family: &str) -> Option<&Framed> {
        let sections = self.sections();
        let mut i = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(lookup(sections@.take(0), family@) == None) by { reveal(lookup); } }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                sections@ == self.frames(), i <= sections.len(),
                lookup(sections@.take(i as int), family@) == None,
            decreases sections.len() - i,
        ))]
        while i < sections.len() {
            let f = &sections[i];
            #[cfg(verus_keep_ghost)]
            proof! {
                let more = sections@.take(i + 1);
                assert(more.drop_last() =~= sections@.take(i as int));
                assert(more.last() == *f);
                assert(lookup(more, family@) == (if f.fields().0 == family@ { Some(*f) } else { None }))
                    by { reveal(lookup); }
            }
            if f.family() == family {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let later = sections@.skip(i + 1);
                    concatenated(sections@.take(i + 1), later, family@);
                    assert(sections@.take(i + 1) + later =~= sections@);
                }
                return Some(f);
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(sections@.take(i as int) =~= sections@); }
        None
    }

    /// Take all listed families into the second entry. Both entries keep
    /// the original relative order and move every payload exactly once.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0.frames() == page(self.frames(), names@, false),
        out.1.frames() == page(self.frames(), names@, true),
        out.0.frames().len() + out.1.frames().len() == self.frames().len(),
    ))]
    pub fn split(self, names: &[&str]) -> (Self, Self) {
        let mut pending = self.sections.into_iter();
        let mut other = Vec::new();
        let mut named = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = IteratorSpec::remaining(&pending);
            let ghost mut i: int = 0;
        }
        #[cfg(verus_keep_ghost)]
        proof! { reveal(Seq::filter); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                all == self.frames(), 0 <= i <= all.len(), other@.len() + named@.len() == i,
                other@ == page(all.take(i), names@, false), named@ == page(all.take(i), names@, true),
                IteratorSpec::remaining(&pending) == all.skip(i),
                IteratorSpec::obeys_prophetic_iter_laws(&pending),
                IteratorSpec::decrease(&pending) is Some,
            decreases IteratorSpec::decrease(&pending)->Some_0,
        ))]
        loop {
            let Some(frame) = pending.next() else {
                #[cfg(verus_keep_ghost)]
                proof! { assert(all.take(i) =~= all); }
                return (Self { sections: other }, Self { sections: named });
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(frame == all[i]);
                assert(all.take(i + 1) =~= all.take(i).push(frame));
                all.take(i).lemma_filter_push(frame, |f: Framed| member(f.fields().0, names@) == false);
                all.take(i).lemma_filter_push(frame, |f: Framed| member(f.fields().0, names@) == true);
                i = i + 1;
            }
            if listed(frame.family(), names) { named.push(frame); }
            else { other.push(frame); }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed(self.frames(), names@, side),))]
    fn on_page(&self, names: &[&str], side: bool) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant i <= self.sections.len(),
                forall|j: int| 0 <= j < i ==> member(#[trigger] self.sections@[j].fields().0, names@) == side,
            decreases self.sections.len() - i,
        ))]
        while i < self.sections.len() {
            if listed(self.sections[i].family(), names) != side { return false; }
            i += 1;
        }
        true
    }

    /// Reject any misplaced section. Each page already has unique
    /// families, and the two accepted sets of families are disjoint.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (placed(self.frames(), names@, false) && placed(named.frames(), names@, true)),
        out matches Some(e) ==> e.frames() == self.frames() + named.frames(),
    ))]
    pub fn join(mut self, mut named: Self, names: &[&str]) -> Option<Self> {
        if !self.on_page(names, false) || !named.on_page(names, true) { return None; }
        self.sections.append(&mut named.sections);
        Some(self)
    }
}
