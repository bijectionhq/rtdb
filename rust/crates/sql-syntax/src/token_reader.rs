//! The one way through the tokens of a text.
//!
//! A step passes exactly one token, and at the end it passes none. The end is no token: it comes after the last one and
//! only there, so a text is read to its end or the token that is left is refused by name. The Verus area `token_reader`
//! mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct TokenReader<T> {
    tokens: Vec<T>,
    /// What is read past the last token. It names the place where the text ends.
    end: T,
    at: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> TokenReader<T> {
    pub(crate) closed spec fn tokens(&self) -> Seq<T> { self.tokens@ }

    pub(crate) closed spec fn end(&self) -> T { self.end }

    /// How many tokens were passed.
    pub(crate) closed spec fn passed(&self) -> int { self.at as int }

    #[verifier::type_invariant]
    closed spec fn within(&self) -> bool { self.at <= self.tokens@.len() }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> TokenReader<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.tokens() == tokens@, out.end() == end, out.passed() == 0,
    ))]
    pub(crate) fn new(tokens: Vec<T>, end: T) -> Self { Self { tokens, end, at: 0 } }

    /// The token that is `offset` places ahead, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures *out == if self.passed() + offset < self.tokens().len() { self.tokens()[self.passed() + offset] } else { self.end() },
    ))]
    #[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
    pub(crate) fn peek(&self, offset: usize) -> &T {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        if offset < self.tokens.len() - self.at { &self.tokens[self.at + offset] } else { &self.end }
    }

    /// Whether every token was passed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.passed() == self.tokens().len())))]
    pub(crate) fn at_end(&self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        self.at >= self.tokens.len()
    }

    /// The token passed last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is None) == (self.passed() == 0),
            out matches Some(token) ==> *token == self.tokens()[self.passed() - 1],
    ))]
    #[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
    pub(crate) fn previous(&self) -> Option<&T> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        if self.at == 0 { None } else { Some(&self.tokens[self.at - 1]) }
    }

    /// Passes one token, and says whether there was one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).tokens() == old(self).tokens(),
            final(self).end() == old(self).end(),
            out == (old(self).passed() < old(self).tokens().len()),
            final(self).passed() == old(self).passed() + if out { 1int } else { 0int },
    ))]
    pub(crate) fn step(&mut self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        if self.at < self.tokens.len() {
            self.at += 1;
            true
        } else {
            false
        }
    }

    /// The place to come back to with [`TokenReader::go_to`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.passed()))]
    pub(crate) fn place(&self) -> usize { self.at }

    /// Goes to a place of this text, to read it from there in another way.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).tokens() == old(self).tokens(),
            final(self).end() == old(self).end(),
            final(self).passed() == if place <= old(self).tokens().len() { place as int } else { old(self).tokens().len() as int },
    ))]
    pub(crate) fn go_to(&mut self, place: usize) {
        self.at = if place <= self.tokens.len() { place } else { self.tokens.len() };
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn each_token_is_passed_once_and_the_end_never() {
        let mut reader = TokenReader::new(vec!['a', 'b'], '.');
        assert_eq!((reader.previous(), *reader.peek(1), *reader.peek(2)), (None, 'b', '.'));
        assert!(reader.step() && !reader.at_end());
        let place = reader.place();
        assert!(reader.step() && reader.at_end() && !reader.step());
        assert_eq!((reader.previous(), *reader.peek(0)), (Some(&'b'), '.'));
        reader.go_to(place);
        assert_eq!(*reader.peek(0), 'b');
    }
}
