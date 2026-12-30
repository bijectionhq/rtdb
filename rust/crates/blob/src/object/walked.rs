//! What a walk over linked objects may claim about the names it did not meet. Verus area `blob_evidence`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The names a walk collected, and whether it followed every link.
///
/// A name that is present is evidence in both cases. A name that is absent is evidence only in [`Walked::Whole`]: an
/// object that was gone, or could not be opened, may have been the only one that led to it. A decision that deletes,
/// closes, certifies or stops counting work as owed takes [`Self::whole`]. A question whose "yes" only makes the caller
/// ask more or keep more takes [`Self::may_hold`].
#[must_use]
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub enum Walked<T, G = ()> {
    /// Every link was followed.
    Whole(T),
    /// At least one link was not followed. `G` says why.
    Gapped(T, G),
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T, G> Walked<T, G> {
    pub open spec fn names(self) -> T {
        match self {
            Walked::Whole(seen) => seen,
            Walked::Gapped(seen, _) => seen,
        }
    }

    /// Only here is a name that was not met evidence that no link leads to it.
    pub open spec fn is_whole(self) -> bool { self is Whole }

    pub open spec fn gap(self) -> Option<G> {
        match self {
            Walked::Whole(_) => None,
            Walked::Gapped(_, gap) => Some(gap),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Default, G> Default for Walked<T, G> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_whole(), call_ensures(T::default, (), out.names()),
    ))]
    fn default() -> Self { Self::new(T::default(), None) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, G> Walked<T, G> {
    /// What was collected, followed as far as `gap` allowed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.names() == seen, out.gap() == gap, out.is_whole() <==> gap is None))]
    pub fn new(seen: T, gap: Option<G>) -> Self {
        match gap {
            None => Self::Whole(seen),
            Some(gap) => Self::Gapped(seen, gap),
        }
    }

    /// The collected names, only where the absence of a name says that no link leads to it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.is_whole(),
        out matches Ok(seen) ==> seen == self.names(),
        out matches Err(gap) ==> self.gap() == Some(gap),
    ))]
    pub fn whole(self) -> std::result::Result<T, G> {
        match self {
            Self::Whole(seen) => Ok(seen),
            Self::Gapped(_, gap) => Err(gap),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.is_whole()))]
    pub fn is_gapped(&self) -> bool { matches!(self, Self::Gapped(..)) }

    /// The collected names. They prove presence and never absence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.names()))]
    pub fn seen(&self) -> &T {
        match self { Self::Whole(seen) | Self::Gapped(seen, _) => seen }
    }

    /// Editing the collected names cannot repair a missing link or change its cause.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        *out == old(self).names(),
        final(self).names() == *final(out),
        final(self).gap() == old(self).gap(),
    ))]
    pub fn seen_mut(&mut self) -> &mut T {
        match self {
            Self::Whole(seen) => seen,
            Self::Gapped(seen, _) => seen,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(derive, (self.names(),)),
        ensures out.gap() == self.gap(), call_ensures(derive, (self.names(),), out.names()),
    ))]
    pub fn map<U>(self, derive: impl FnOnce(T) -> U) -> Walked<U, G> {
        match self {
            Self::Whole(seen) => Walked::Whole(derive(seen)),
            Self::Gapped(seen, gap) => Walked::Gapped(derive(seen), gap),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.names() == self.names(), out.is_whole() == self.is_whole()))]
    pub fn without_cause(self) -> Walked<T> {
        match self {
            Self::Whole(seen) => Walked::Whole(seen),
            Self::Gapped(seen, _) => Walked::Gapped(seen, ()),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<G> Walked<bool, G> {
    /// Whether the answer is yes or could be yes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out ==> self.is_whole() && !self.names(), self.names() ==> out, !self.is_whole() ==> out))]
    pub fn may_hold(&self) -> bool { self.is_gapped() || *self.seen() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_default_walk_starts_whole_with_the_default_collection() {
        assert_eq!(Walked::<Vec<u8>>::default().whole(), Ok(Vec::new()));
        assert!(!Walked::<bool>::default().may_hold());
    }

    #[test]
    fn editing_names_preserves_the_original_gap() {
        let mut whole = Walked::<u32, &str>::Whole(2);
        let mut gapped = Walked::Gapped(2, "missing");
        *whole.seen_mut() += 1;
        *gapped.seen_mut() += 1;
        assert_eq!(whole.whole(), Ok(3));
        assert_eq!(gapped, Walked::Gapped(3, "missing"));
    }

    #[test]
    fn a_gap_never_proves_an_absence() {
        assert_eq!(Walked::<bool>::Whole(false).whole(), Ok(false));
        assert_eq!(Walked::Gapped(false, "missing").whole(), Err("missing"));
        assert!(!Walked::<bool>::Whole(false).may_hold());
        assert!(Walked::<bool>::Whole(true).may_hold());
        assert!(Walked::Gapped(false, ()).may_hold());
        assert_eq!(Walked::new(3, Some("missing")).map(|count| count + 1), Walked::Gapped(4, "missing"));
        assert_eq!(Walked::new(3, None::<()>), Walked::Whole(3));
    }
}
