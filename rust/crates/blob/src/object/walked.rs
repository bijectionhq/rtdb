//! What a walk over linked objects may claim about the names it did not meet.

/// The names a walk collected, and whether it followed every link.
///
/// A name that is present is evidence in both cases. A name that is absent is evidence only in [`Walked::Whole`]: an
/// object that was gone, or could not be opened, may have been the only one that led to it. A decision that deletes,
/// closes, certifies or stops counting work as owed takes [`Self::whole`]. A question whose "yes" only makes the caller
/// ask more or keep more takes [`Self::may_hold`].
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Walked<T, G = ()> {
    /// Every link was followed.
    Whole(T),
    /// At least one link was not followed. `G` says why.
    Gapped(T, G),
}

impl<T: Default, G> Default for Walked<T, G> {
    fn default() -> Self { Self::Whole(T::default()) }
}

impl<T, G> Walked<T, G> {
    /// What was collected, followed as far as `gap` allowed.
    pub fn new(seen: T, gap: Option<G>) -> Self {
        match gap {
            None => Self::Whole(seen),
            Some(gap) => Self::Gapped(seen, gap),
        }
    }

    /// The collected names, only where the absence of a name says that no link leads to it.
    pub fn whole(self) -> std::result::Result<T, G> {
        match self {
            Self::Whole(seen) => Ok(seen),
            Self::Gapped(_, gap) => Err(gap),
        }
    }

    pub fn is_gapped(&self) -> bool { matches!(self, Self::Gapped(..)) }

    /// The collected names. They prove presence and never absence.
    pub fn seen(&self) -> &T {
        match self { Self::Whole(seen) | Self::Gapped(seen, _) => seen }
    }

    pub fn seen_mut(&mut self) -> &mut T {
        match self { Self::Whole(seen) | Self::Gapped(seen, _) => seen }
    }

    pub fn map<U>(self, derive: impl FnOnce(T) -> U) -> Walked<U, G> {
        match self {
            Self::Whole(seen) => Walked::Whole(derive(seen)),
            Self::Gapped(seen, gap) => Walked::Gapped(derive(seen), gap),
        }
    }

    pub fn without_cause(self) -> Walked<T> {
        match self {
            Self::Whole(seen) => Walked::Whole(seen),
            Self::Gapped(seen, _) => Walked::Gapped(seen, ()),
        }
    }
}

impl<G> Walked<bool, G> {
    /// Whether the answer is yes or could be yes.
    pub fn may_hold(&self) -> bool { self.is_gapped() || *self.seen() }
}

#[cfg(test)]
mod tests {
    use super::*;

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
