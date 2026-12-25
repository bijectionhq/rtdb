//! What is to replace the content of a head, kept with the head that it was made from.
//!
//! A publication is sent with the version of the head that it was staged over, and the register refuses it over any other. That
//! protects nothing where the version comes from a later read than the content. So the head goes in with what was read from
//! it, a change keeps it, and the sender takes the version from there. `verification/verus/staged_over` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Content for the head `H`, read from it or staged over it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[must_use = "nothing is published until it is sent"]
pub struct Staged<H, T> {
    over: H,
    value: T,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<H, T> Staged<H, T> {
    /// The head that it was read from.
    pub closed spec fn head(self) -> H { self.over }

    pub closed spec fn content(self) -> T { self.value }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<H, T> Staged<H, T> {
    /// `value` as `over` holds it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.head() == over, out.content() == value))]
    pub(crate) fn read(over: H, value: T) -> Self { Self { over, value } }

    /// The head that takes it, and the only one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.head()))]
    pub fn over(&self) -> &H { &self.over }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.content()))]
    pub fn value(&self) -> &T { &self.value }

    /// `value`, staged from what was read, for the same head.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.head() == self.head(), out.content() == value))]
    pub(crate) fn with<U>(self, value: U) -> Staged<H, U> { Staged { over: self.over, value } }

    /// Both, for the one call that sends them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.head(), out.1 == self.content()))]
    pub(crate) fn into_parts(self) -> (H, T) { (self.over, self.value) }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<H, T> Staged<H, T> {
    /// The content, to change in place. The head stays.
    pub(crate) fn value_mut(&mut self) -> &mut T { &mut self.value }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_keeps_the_head_that_it_was_read_from() {
        let mut read = Staged::read(7, vec![1]);
        read.value_mut().push(2);
        assert_eq!((read.over(), read.value()), (&7, &vec![1, 2]));
        assert_eq!(read.with("next").into_parts(), (7, "next"));
    }
}
