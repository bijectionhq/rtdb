//! A walk over the positions of a log from `first` to `last`, as a value.
//!
//! The walk takes the positions in their order, each once. It is over only once it took `last`, so a page that ends early goes
//! on, and one that leaves a position out is refused before the caller acts on what follows the hole.
//! `verification/verus/whole_walk` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct SpanWalk {
    /// The next position. `None` once the last one was taken.
    next: Option<u64>,
    last: u64,
}

/// A run that does not begin at the next position, holds nothing or goes past the last one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct OutOfPlace;

#[cfg(verus_keep_ghost)]
verus! {

impl SpanWalk {
    pub closed spec fn next_at(&self) -> Option<u64> { self.next }

    pub closed spec fn end(&self) -> u64 { self.last }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SpanWalk {
    /// The walk over `first..=last`, which is over at once where `first` lies past `last`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.end() == last, out.next_at() == if first <= last { Some(first) } else { None::<u64> },
    ))]
    pub fn over(first: u64, last: u64) -> Self { Self { next: if first <= last { Some(first) } else { None }, last } }

    /// The position to read from. `None` says that every position was taken.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.next_at(),
    ))]
    pub fn asks(&self) -> Option<u64> { self.next }

    /// Takes the positions `first..=last`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> old(self).next_at() == Some(first) && first <= last <= old(self).end(),
            final(self).end() == old(self).end(),
            out is Ok ==> final(self).next_at() == if last < old(self).end() { Some((last + 1) as u64) } else { None::<u64> },
            out is Err ==> final(self).next_at() == old(self).next_at(),
    ))]
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
    pub fn take(&mut self, first: u64, last: u64) -> Result<(), OutOfPlace> {
        let Some(next) = self.next else { return Err(OutOfPlace); };
        if first != next || last < first || last > self.last { return Err(OutOfPlace); }
        self.next = if last < self.last { Some(last + 1) } else { None };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_walk_takes_every_position_once_and_ends_at_the_last() {
        let mut walk = SpanWalk::over(3, 6);
        assert_eq!(walk.asks(), Some(3));
        assert_eq!(walk.take(4, 4), Err(OutOfPlace), "a hole");
        walk.take(3, 4).unwrap();
        assert_eq!(walk.take(4, 5), Err(OutOfPlace), "a position that was taken");
        assert_eq!(walk.take(5, 7), Err(OutOfPlace), "past the end");
        assert_eq!(walk.take(5, 4), Err(OutOfPlace), "nothing");
        assert_eq!(walk.asks(), Some(5), "a refusal moves nothing");
        walk.take(5, 5).unwrap();
        walk.take(6, 6).unwrap();
        assert_eq!(walk.asks(), None);
        assert_eq!(walk.take(7, 7), Err(OutOfPlace));
    }

    #[test]
    fn a_walk_ends_at_the_last_position_there_is_and_an_empty_one_at_once() {
        let mut walk = SpanWalk::over(u64::MAX, u64::MAX);
        walk.take(u64::MAX, u64::MAX).unwrap();
        assert_eq!(walk.asks(), None);
        assert_eq!(SpanWalk::over(2, 1).asks(), None);
    }
}
