//! The caps of a database's inherited files. The Verus area is `settled_values`.

#![allow(unexpected_cfgs)]

use rtdb_catalog::ForkCap;
#[cfg(all(verus_keep_ghost, fold_area))]
use vstd::prelude::*;

/// The caps of the restores first and those of the births after them. A birth cap can have exactly the coordinates of a restore
/// cap, so the count of the first tells them apart.
#[cfg_attr(all(verus_keep_ghost, fold_area), verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Caps {
    all: Vec<ForkCap>,
    restores: usize,
}

#[cfg(all(verus_keep_ghost, fold_area))]
verus! {
impl Caps {
    pub(crate) closed spec fn restored(self) -> Seq<ForkCap> { self.all@.take(self.restores as int) }

    pub(crate) closed spec fn born(self) -> Seq<ForkCap> { self.all@.skip(self.restores as int) }

    pub(crate) closed spec fn is_split(self) -> bool { self.restores <= self.all@.len() }
}

/// The caps that still hold once every file admitted through `at` was rewritten.
pub(crate) open spec fn later(caps: Seq<ForkCap>, at: u64) -> Seq<ForkCap> { caps.filter(|cap: ForkCap| cap.at > at) }

proof fn one_more(caps: Seq<ForkCap>, at: u64, i: int)
    requires 0 <= i < caps.len(),
    ensures later(caps.take(i + 1), at) == if caps[i].at > at { later(caps.take(i), at).push(caps[i]) } else { later(caps.take(i), at) },
{
    reveal(Seq::filter);
    assert(caps.take(i + 1).drop_last() =~= caps.take(i));
}
}

#[allow(clippy::derivable_impls, reason = "Verus needs the initial split between restore and birth caps.")]
#[cfg_attr(all(verus_keep_ghost, fold_area), verus_verify)]
impl Default for Caps {
    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out => ensures
        out.is_split(), out.restored().len() == 0, out.born().len() == 0,
    ))]
    fn default() -> Self {
        Self { all: Vec::new(), restores: 0 }
    }
}

#[cfg_attr(all(verus_keep_ghost, fold_area), verus_verify)]
impl Caps {
    /// The caps `all`, of which the first `restores` are of restores. None where there are not as many.
    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out => ensures
        out is Some <==> restores <= all@.len(),
        out matches Some(caps) ==> caps.is_split() && caps.restored() == all@.take(restores as int) && caps.born() == all@.skip(restores as int),
    ))]
    pub(crate) fn split(all: Vec<ForkCap>, restores: usize) -> Option<Self> {
        if restores <= all.len() { Some(Self { all, restores }) } else { None }
    }

    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out => requires self.is_split(), ensures out@ == self.restored() + self.born()))]
    pub(crate) fn all(&self) -> &[ForkCap] {
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! { assert(self.all@ =~= self.restored() + self.born()); }
        self.all.as_slice()
    }

    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out => requires self.is_split(), ensures out == self.restored().len()))]
    pub(crate) fn restore_count(&self) -> usize { self.restores }

    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out => requires self.is_split(), ensures out@ == self.born()))]
    pub(crate) fn births(&self) -> &[ForkCap] {
        let all = self.all.as_slice();
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! { assert(all@.subrange(self.restores as int, all@.len() as int) =~= self.born()); };
        &all[self.restores..]
    }

    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(
        requires old(self).is_split(),
        ensures
            final(self).is_split(),
            final(self).restored() == old(self).restored().push(cap),
            final(self).born() == old(self).born(),
    ))]
    pub(crate) fn add_restore(&mut self, cap: ForkCap) {
        self.all.insert(self.restores, cap);
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! { assert(self.restores < self.all.len()); }
        self.restores += 1;
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! {
            assert(self.restored() =~= old(self).restored().push(cap));
            assert(self.born() =~= old(self).born());
        }
    }

    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(
        requires old(self).is_split(),
        ensures
            final(self).is_split(),
            final(self).restored() == old(self).restored(),
            final(self).born() == old(self).born().push(cap),
    ))]
    pub(crate) fn add_birth(&mut self, cap: ForkCap) {
        self.all.push(cap);
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! {
            assert(self.restored() =~= old(self).restored());
            assert(self.born() =~= old(self).born().push(cap));
        }
    }

    /// Drops the caps at or below `at`.
    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(
        requires old(self).is_split(),
        ensures
            final(self).is_split(),
            final(self).restored() == later(old(self).restored(), at),
            final(self).restored() + final(self).born() == later(old(self).restored() + old(self).born(), at),
    ))]
    pub(crate) fn clear(&mut self, at: u64) {
        let mut kept: Vec<ForkCap> = Vec::new();
        let mut restores: usize = 0;
        let mut i: usize = 0;
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! {
            reveal(Seq::filter);
            assert(self.all@.take(0) =~= Seq::empty());
            assert(kept@.take(0) =~= Seq::empty());
        }
        #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(
            invariant
                *self == *old(self),
                self.restores <= self.all@.len(),
                i <= self.all@.len(),
                restores <= kept@.len(),
                kept@ == later(self.all@.take(i as int), at),
                i <= self.restores ==> restores == kept@.len(),
                i >= self.restores ==> kept@.take(restores as int) == later(self.restored(), at),
            decreases self.all@.len() - i,
        ))]
        while i < self.all.len() {
            let cap = self.all[i];
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof_decl! { let ghost before = kept@; }
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! { one_more(self.all@, at, i as int); }
            if cap.at > at {
                kept.push(cap);
                if i < self.restores { restores += 1; }
            }
            i += 1;
            #[cfg(all(verus_keep_ghost, fold_area))]
            proof! {
                if i > self.restores { assert(kept@.take(restores as int) =~= before.take(restores as int)); }
                if i == self.restores { assert(kept@.take(restores as int) =~= kept@); }
            }
        }
        #[cfg(all(verus_keep_ghost, fold_area))]
        proof! {
            assert(self.all@.take(i as int) =~= self.restored() + self.born());
            assert(kept@ =~= kept@.take(restores as int) + kept@.skip(restores as int));
        }
        self.all = kept;
        self.restores = restores;
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn a_rewritten_file_drops_its_caps_and_restores_stay_before_births() {
        let cap = |at| ForkCap { at, position: at, system_time: Timestamp(0), valid_time: None };
        let mut caps = Caps::default();
        assert!(caps.all().is_empty());
        assert_eq!(caps.restore_count(), 0);
        assert!(caps.births().is_empty());
        for at in [3, 9] { caps.add_birth(cap(at)); }
        for at in [5, 9] { caps.add_restore(cap(at)); }
        assert_eq!((caps.all(), caps.births()), (&[cap(5), cap(9), cap(3), cap(9)][..], &[cap(3), cap(9)][..]));
        caps.clear(5);
        assert_eq!((caps.restore_count(), caps.births()), (1, &[cap(9)][..]));
        caps.clear(9);
        assert_eq!(caps, Caps::default());
        assert!(Caps::split(vec![cap(1)], 2).is_none());
    }
}
