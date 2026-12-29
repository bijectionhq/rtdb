//! Whether a text is LIKE a pattern, once the pattern is cut into its runs at each `%`.
//!
//! The first run stands at the start, the last at the end, and the others between them in order. Taking each at the first
//! place where it fits decides that, since a later place leaves less text for the rest: [`like`] proves it. How a run is
//! found in a text is asked of the caller, and what those questions must answer stands in `finds_start`, `finds_end` and
//! `finds_first`. Verus area `like_runs`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::like_step::{admits_literal, i_variant, in_class};

/// One Unicode scalar of a compiled run.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Place {
    Any,
    Char(char),
    FoldedI,
    OneOf(Vec<char>),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn admits_scalar(place: Place, ch: char) -> bool {
    match place {
        Place::Any => true,
        Place::Char(wanted) => wanted == ch,
        Place::FoldedI => ch == 'I' || ch == 'i' || ch == 'İ' || ch == 'ı',
        Place::OneOf(cases) => cases@.contains(ch),
    }
}

pub(crate) open spec fn matches_next(place: Place, next: Option<char>) -> bool {
    next matches Some(ch) && admits_scalar(place, ch)
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Place {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admits_scalar(*self, ch)))]
    pub(crate) fn admits(&self, ch: char) -> bool {
        match self {
            Self::Any => true,
            Self::Char(wanted) => admits_literal(*wanted, ch),
            Self::FoldedI => i_variant(ch),
            Self::OneOf(cases) => in_class(cases.as_slice(), ch),
        }
    }

    /// Even a wildcard needs a scalar at the requested end of the run.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == matches_next(*self, next)))]
    pub(crate) fn fits_next(&self, next: Option<char>) -> bool {
        match next {
            Some(ch) => self.admits(ch),
            None => false,
        }
    }

    /// Only a literal place can participate in the exact string fast path.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> ((*self) is Char),
        out matches Some(ch) ==> *self == Place::Char(ch),
    ))]
    pub(crate) fn literal(&self) -> Option<char> {
        match self {
            Self::Char(ch) => Some(*ch),
            Self::Any | Self::FoldedI | Self::OneOf(_) => None,
        }
    }
}

/// Without a percent, the final run is the entire pattern.
/// Otherwise only the runs strictly between the two anchors are searched for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    complete@.len() == 0 ==> out == (last, None),
    complete@.len() > 0 ==> (out.0 == complete@[0] && (out.1 is Some)),
    out.1 matches Some(pair) ==> (complete@.len() > 0 && pair.0@ == complete@.remove(0) && pair.1 == last),
))]
pub(crate) fn finish_runs<R>(complete: Vec<R>, last: R) -> (R, Option<(Vec<R>, R)>) {
    if complete.is_empty() { return (last, None); }
    let mut middle = complete;
    let first = middle.remove(0);
    (first, Some((middle, last)))
}

/// One step at a pattern character outside an escape pair.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Token { Escape, FinishRun, RepeatedPercent, Any, Literal }

/// Escape takes precedence even when the escape character is itself a wildcard.
/// Preserve a leading empty run, but coalesce adjacent percent signs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Escape <==> escape == Some(ch),
    out is FinishRun <==> (escape != Some(ch) && ch == '%' && (first || !empty)),
    out is RepeatedPercent <==> (escape != Some(ch) && ch == '%' && !first && empty),
    out is Any <==> (escape != Some(ch) && ch == '_'),
    out is Literal <==> (escape != Some(ch) && ch != '%' && ch != '_'),
))]
pub(crate) fn token(ch: char, escape: Option<char>, first: bool, empty: bool) -> Token {
    if let Some(marker) = escape {
        if marker == ch { return Token::Escape; }
    }
    if ch == '%' {
        if first || !empty { Token::FinishRun } else { Token::RepeatedPercent }
    } else if ch == '_' {
        Token::Any
    } else {
        Token::Literal
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn each_place_consumes_one_admitted_scalar() {
    assert!(!Place::Any.fits_next(None));
    assert!(Place::Any.fits_next(Some('\0')));
    assert_eq!(Place::Char('_').literal(), Some('_'));
    assert_eq!(Place::Any.literal(), None);
    assert_eq!(Place::FoldedI.literal(), None);
    assert_eq!(Place::OneOf(vec!['Σ', 'σ']).literal(), None);
    assert!(Place::Any.admits('\n'));
    assert!(!Place::Char('i').admits('I'));
    for ch in ['I', 'i', 'İ', 'ı'] {
        assert!(Place::FoldedI.admits(ch));
    }
    assert!(!Place::FoldedI.admits('j'));
    let sigma = Place::OneOf(vec!['Σ', 'σ', 'ς']);
    assert!(sigma.admits('ς'));
    assert!(!sigma.admits('S'));
    assert!(!Place::OneOf(Vec::new()).admits('x'));
}

#[cfg(verus_keep_ghost)]
verus! {

/// The characters of a text. Nothing is known of it here but what the questions answer, so the proof holds for any reading.
pub uninterp spec fn letters<T>(text: T) -> Seq<char>;

/// A reader visits the scalars in the same direction as the places.
pub open spec fn reading<T>(text: T, backwards: bool) -> Seq<char> {
    if backwards { letters(text).reverse() } else { letters(text) }
}

pub open spec fn reads_scalar<T, F: Fn(T) -> (Option<char>, T)>(read: F, backwards: bool) -> bool {
    &&& forall|text: T| #[trigger] read.requires((text,))
    &&& forall|text: T, pair: (Option<char>, T)| #[trigger] read.ensures((text,), pair) ==> {
        let s = reading(text, backwards);
        match pair.0 {
            None => s.len() == 0,
            Some(ch) => s.len() > 0 && ch == s[0] && reading(pair.1, backwards) == s.drop_first(),
        }
    }
}

pub(crate) open spec fn accepts_at(places: Seq<Place>, s: Seq<char>, backwards: bool, at: int) -> bool {
    let index = if backwards { places.len() - 1 - at } else { at };
    at < s.len() && admits_scalar(places[index], s[at])
}

/// Whether a run matches these characters, all of them.
pub uninterp spec fn fits<R>(run: R, part: Seq<char>) -> bool;

/// A run matches characters of one number only: each of its places takes one character.
pub open spec fn one_length<R>() -> bool {
    forall|run: R, a: Seq<char>, b: Seq<char>| #[trigger] fits(run, a) && #[trigger] fits(run, b) ==> a.len() == b.len()
}

/// The run matches the characters of `s` from `from` up to `to`.
pub open spec fn fit_at<R>(run: R, s: Seq<char>, from: int, to: int) -> bool { fits(run, s.subrange(from, to)) }

/// The runs stand in `s` between `from` and `to`, in order and apart.
#[verifier::opaque]
pub open spec fn inside<R>(s: Seq<char>, from: int, to: int, runs: Seq<R>) -> bool
    decreases runs.len(),
{
    if runs.len() == 0 {
        from <= to
    } else {
        exists|n: int, m: int| from <= n <= m <= to && #[trigger] fit_at(runs[0], s, n, m) && inside(s, m, to, runs.drop_first())
    }
}

/// The definition of LIKE. `after` holds the runs that follow the first `%`: those between two of them, and the last.
pub open spec fn is_like<R>(s: Seq<char>, first: R, after: Option<(Seq<R>, R)>) -> bool {
    match after {
        None => fit_at(first, s, 0, s.len() as int),
        Some((middle, last)) => exists|n: int, m: int| 0 <= n <= m <= s.len() && #[trigger] fit_at(first, s, 0, n)
            && #[trigger] fit_at(last, s, m, s.len() as int) && inside(s, n, m, middle),
    }
}

/// `f` gives the text after a run at its start, and `None` exactly where the text does not start with the run.
pub open spec fn finds_start<R, T, F: Fn(&R, T) -> Option<T>>(f: F) -> bool {
    &&& forall|run: &R, text: T| #[trigger] f.requires((run, text))
    &&& forall|run: &R, text: T, out: Option<T>| #[trigger] f.ensures((run, text), out) ==> match out {
        Some(rest) => exists|n: int| 0 <= n <= letters(text).len() && #[trigger] fit_at(*run, letters(text), 0, n)
            && letters(rest) == letters(text).subrange(n, letters(text).len() as int),
        None => forall|n: int| 0 <= n <= letters(text).len() ==> !#[trigger] fit_at(*run, letters(text), 0, n),
    }
}

/// `f` gives the text before a run at its end, and `None` exactly where the text does not end with the run.
pub open spec fn finds_end<R, T, F: Fn(&R, T) -> Option<T>>(f: F) -> bool {
    &&& forall|run: &R, text: T| #[trigger] f.requires((run, text))
    &&& forall|run: &R, text: T, out: Option<T>| #[trigger] f.ensures((run, text), out) ==> match out {
        Some(rest) => exists|n: int| 0 <= n <= letters(text).len()
            && #[trigger] fit_at(*run, letters(text), n, letters(text).len() as int)
            && letters(rest) == letters(text).subrange(0, n),
        None => forall|n: int| 0 <= n <= letters(text).len()
            ==> !#[trigger] fit_at(*run, letters(text), n, letters(text).len() as int),
    }
}

/// The run stands in `s` from `n` up to `m`, no fit of it ends before `m`, and `rest` is what follows.
pub open spec fn first_fit<R>(run: R, s: Seq<char>, rest: Seq<char>, n: int, m: int) -> bool {
    &&& 0 <= n <= m <= s.len()
    &&& fit_at(run, s, n, m)
    &&& rest == s.subrange(m, s.len() as int)
    &&& forall|a: int, b: int| 0 <= a <= b <= s.len() && #[trigger] fit_at(run, s, a, b) ==> m <= b
}

/// `f` gives the text after the first fit of a run, and `None` exactly where the run fits nowhere.
pub open spec fn finds_first<R, T, F: Fn(&R, T) -> Option<T>>(f: F) -> bool {
    &&& forall|run: &R, text: T| #[trigger] f.requires((run, text))
    &&& forall|run: &R, text: T, out: Option<T>| #[trigger] f.ensures((run, text), out) ==> match out {
        Some(rest) => exists|n: int, m: int| #[trigger] first_fit(*run, letters(text), letters(rest), n, m),
        None => forall|a: int, b: int| 0 <= a <= b <= letters(text).len() ==> !#[trigger] fit_at(*run, letters(text), a, b),
    }
}

pub open spec fn tells_empty<T, F: Fn(T) -> bool>(f: F) -> bool {
    &&& forall|text: T| #[trigger] f.requires((text,))
    &&& forall|text: T, out: bool| #[trigger] f.ensures((text,), out) ==> out == (letters(text).len() == 0)
}

/// No occurrence of the run starts in the prefix already skipped.
pub open spec fn skipped<R>(run: R, s: Seq<char>, before: int) -> bool {
    forall|a: int, b: int| 0 <= a <= b <= s.len() && #[trigger] fit_at(run, s, a, b) ==> before <= a
}

proof fn skipped_one_more<R>(run: R, s: Seq<char>, tail: Seq<char>, at: int)
    requires
        0 <= at <= s.len(), tail == s.subrange(at, s.len() as int), skipped(run, s, at),
        forall|n: int| 0 <= n <= tail.len() ==> !#[trigger] fit_at(run, tail, 0, n),
    ensures skipped(run, s, at + 1),
{
    assert forall|a: int, b: int| 0 <= a <= b <= s.len() && #[trigger] fit_at(run, s, a, b) implies at + 1 <= a by {
        if a == at {
            assert(tail.subrange(0, b - at) =~= s.subrange(a, b));
            assert(fit_at(run, tail, 0, b - at));
        }
    }
}

proof fn hit_after_prefix<R>(run: R, s: Seq<char>, tail: Seq<char>, rest: Seq<char>, at: int, width: int)
    requires
        one_length::<R>(), 0 <= at <= s.len(), tail == s.subrange(at, s.len() as int), skipped(run, s, at),
        0 <= width <= tail.len(), fit_at(run, tail, 0, width), rest == tail.subrange(width, tail.len() as int),
    ensures first_fit(run, s, rest, at, at + width),
{
    assert(tail.subrange(0, width) =~= s.subrange(at, at + width));
    assert(rest =~= s.subrange(at + width, s.len() as int));
    assert forall|a: int, b: int| 0 <= a <= b <= s.len() && #[trigger] fit_at(run, s, a, b) implies at + width <= b by {
        assert(s.subrange(a, b).len() == b - a);
        assert(tail.subrange(0, width).len() == width);
        assert(b - a == width);
    }
}

/// Runs stand in a part of a text exactly where they stand at the same characters of the whole.
proof fn shifted<R>(s: Seq<char>, a: int, b: int, from: int, to: int, runs: Seq<R>)
    requires 0 <= a <= b <= s.len(), 0 <= from, to <= b - a,
    ensures inside(s.subrange(a, b), from, to, runs) == inside(s, a + from, a + to, runs),
    decreases runs.len(),
{
    reveal(inside);
    if runs.len() > 0 {
        let part = s.subrange(a, b);
        let later = runs.drop_first();
        if inside(part, from, to, runs) {
            let (n, m) = choose|n: int, m: int| from <= n <= m <= to && #[trigger] fit_at(runs[0], part, n, m) && inside(part, m, to, later);
            assert(part.subrange(n, m) =~= s.subrange(a + n, a + m));
            shifted(s, a, b, m, to, later);
            assert(fit_at(runs[0], s, a + n, a + m));
        }
        if inside(s, a + from, a + to, runs) {
            let (n, m) = choose|n: int, m: int| a + from <= n <= m <= a + to && #[trigger] fit_at(runs[0], s, n, m) && inside(s, m, a + to, later);
            assert(part.subrange(n - a, m - a) =~= s.subrange(n, m));
            shifted(s, a, b, m - a, to, later);
            assert(fit_at(runs[0], part, n - a, m - a));
        }
    }
}

/// Runs that stand in a text also stand in a longer one that begins earlier.
proof fn earlier<R>(s: Seq<char>, from: int, later: int, to: int, runs: Seq<R>)
    requires from <= later, inside(s, later, to, runs),
    ensures inside(s, from, to, runs),
{
    reveal(inside);
    if runs.len() > 0 {
        let (n, m) = choose|n: int, m: int| later <= n <= m <= to && #[trigger] fit_at(runs[0], s, n, m) && inside(s, m, to, runs.drop_first());
        assert(from <= n && fit_at(runs[0], s, n, m));
    }
}

/// The first fit of the first run decides: the other runs stand after it, or they stand after no fit.
proof fn first_fit_is_enough<R>(s: Seq<char>, rest: Seq<char>, n: int, m: int, runs: Seq<R>)
    requires runs.len() > 0, first_fit(runs[0], s, rest, n, m),
    ensures inside(s, 0, s.len() as int, runs) == inside(rest, 0, rest.len() as int, runs.drop_first()),
{
    reveal(inside);
    let end = s.len() as int;
    let later = runs.drop_first();
    shifted(s, m, end, 0, end - m, later);
    if inside(s, 0, end, runs) {
        let (a, b) = choose|a: int, b: int| 0 <= a <= b <= end && #[trigger] fit_at(runs[0], s, a, b) && inside(s, b, end, later);
        earlier(s, m, b, end, later);
    }
    if inside(s, m, end, later) {
        assert(0 <= n <= m <= end && fit_at(runs[0], s, n, m) && inside(s, m, end, later));
    }
}

/// With the first run at the start and the last one at the end, the text between them decides.
proof fn the_ends_are_fixed<R>(s: Seq<char>, first: R, middle: Seq<R>, last: R, n: int, m: int)
    requires
        one_length::<R>(),
        0 <= n <= m <= s.len(),
        fit_at(first, s, 0, n),
        fit_at(last, s, m, s.len() as int),
    ensures is_like(s, first, Some((middle, last))) == inside(s, n, m, middle),
{
    let end = s.len() as int;
    if is_like(s, first, Some((middle, last))) {
        let (a, b) = choose|a: int, b: int| 0 <= a <= b <= end && #[trigger] fit_at(first, s, 0, a)
            && #[trigger] fit_at(last, s, b, end) && inside(s, a, b, middle);
        assert(inside(s, a, b, middle));
        assert(s.subrange(0, a).len() == a && s.subrange(0, n).len() == n);
        assert(s.subrange(b, end).len() == end - b && s.subrange(m, end).len() == end - m);
        assert(a == n && b == m);
        assert(inside(s, n, m, middle));
    }
    if inside(s, n, m, middle) {
        let after = Some((middle, last));
        assert((after->0).0 == middle && (after->0).1 == last);
        assert(0 <= n <= m <= end && fit_at(first, s, 0, n) && fit_at((after->0).1, s, m, end) && inside(s, n, m, (after->0).0));
        assert(is_like(s, first, after));
    }
}

/// A text that the last run does not end, after the first run, is not LIKE the pattern.
proof fn an_end_is_needed<R>(s: Seq<char>, first: R, middle: Seq<R>, last: R, n: int)
    requires
        one_length::<R>(),
        0 <= n <= s.len(),
        fit_at(first, s, 0, n),
        forall|m: int| 0 <= m <= s.len() - n ==> !#[trigger] fit_at(last, s.subrange(n, s.len() as int), m, s.len() - n),
    ensures !is_like(s, first, Some((middle, last))),
{
    let end = s.len() as int;
    if is_like(s, first, Some((middle, last))) {
        let (a, b) = choose|a: int, b: int| 0 <= a <= b <= end && #[trigger] fit_at(first, s, 0, a)
            && #[trigger] fit_at(last, s, b, end) && inside(s, a, b, middle);
        assert(s.subrange(0, a).len() == a && s.subrange(0, n).len() == n);
        assert(s.subrange(n, end).subrange(b - n, end - n) =~= s.subrange(b, end));
        assert(fit_at(last, s.subrange(n, end), b - n, end - n));
    }
}

}

/// Search for a fixed-width run by retrying one Unicode scalar later after each failed prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires one_length::<R>(), finds_start::<R, T, S>(start), reads_scalar::<T, F>(read, false),
    ensures match out {
        Some(rest) => exists|n: int, m: int| #[trigger] first_fit(*run, letters(text), letters(rest), n, m),
        None => forall|a: int, b: int| 0 <= a <= b <= letters(text).len() ==> !#[trigger] fit_at(*run, letters(text), a, b),
    },
))]
pub(crate) fn first_run<R, T: Copy, S: Fn(&R, T) -> Option<T>, F: Fn(T) -> (Option<char>, T)>(
    run: &R, text: T, start: S, read: F,
) -> Option<T> {
    let mut rest = text;
    #[cfg(verus_keep_ghost)]
    proof! {
        let s = letters(text);
        assert(s.subrange(0, s.len() as int) =~= s);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            one_length::<R>(), finds_start::<R, T, S>(start), reads_scalar::<T, F>(read, false),
            letters(rest).len() <= letters(text).len(),
            letters(rest) == letters(text).subrange(letters(text).len() - letters(rest).len(), letters(text).len() as int),
            skipped(*run, letters(text), letters(text).len() - letters(rest).len()),
        decreases letters(rest).len(),
    ))]
    loop {
        if let Some(after) = start(run, rest) {
            #[cfg(verus_keep_ghost)]
            proof! {
                let (s, tail) = (letters(text), letters(rest));
                let width = choose|n: int| 0 <= n <= tail.len() && #[trigger] fit_at(*run, tail, 0, n)
                    && letters(after) == tail.subrange(n, tail.len() as int);
                hit_after_prefix(*run, s, tail, letters(after), s.len() - tail.len(), width);
            }
            return Some(after);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let (s, tail) = (letters(text), letters(rest));
            skipped_one_more(*run, s, tail, s.len() - tail.len());
        }
        let (next, suffix) = read(rest);
        if next.is_none() { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            let s = letters(text);
            assert(letters(suffix) =~= s.subrange(s.len() - letters(rest).len() + 1, s.len() as int));
        }
        rest = suffix;
    }
}

/// Consume exactly one admitted Unicode scalar per place, from the requested end.
/// Only the UTF-8 scalar reader and the exact-string fast path stay with the caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires reads_scalar::<T, F>(read, backwards),
    ensures
        out is Some <==> (forall|i: int| 0 <= i < places@.len() ==>
            #[trigger] accepts_at(places@, reading(text, backwards), backwards, i)),
        out matches Some(after) ==> (
            places@.len() <= reading(text, backwards).len()
            && reading(after, backwards) == reading(text, backwards).subrange(
                places@.len() as int, reading(text, backwards).len() as int)),
))]
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the place at either end.")]
pub(crate) fn strip_places<T: Copy, F: Fn(T) -> (Option<char>, T)>(
    places: &[Place], text: T, backwards: bool, read: F,
) -> Option<T> {
    let mut rest = text;
    let mut used = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        let s = reading(text, backwards);
        assert(s.subrange(0, s.len() as int) =~= s);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            reads_scalar::<T, F>(read, backwards),
            used <= places@.len(),
            used <= reading(text, backwards).len(),
            reading(rest, backwards) == reading(text, backwards).subrange(
                used as int, reading(text, backwards).len() as int),
            forall|i: int| 0 <= i < used ==>
                #[trigger] accepts_at(places@, reading(text, backwards), backwards, i),
        decreases places@.len() - used,
    ))]
    while used < places.len() {
        let index = if backwards { places.len() - 1 - used } else { used };
        let (ch, tail) = read(rest);
        if !places[index].fits_next(ch) {
            #[cfg(verus_keep_ghost)]
            proof! {
                let s = reading(text, backwards);
                if ch is Some { assert(reading(rest, backwards)[0] == s[used as int]); }
                assert(!accepts_at(places@, s, backwards, used as int));
            }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let s = reading(text, backwards);
            assert(ch is Some);
            assert(reading(rest, backwards)[0] == s[used as int]);
            assert(accepts_at(places@, s, backwards, used as int));
            assert(reading(tail, backwards) =~= s.subrange(used + 1, s.len() as int));
        }
        rest = tail;
        used += 1;
    }
    Some(rest)
}

/// Whether the runs stand in `text` in order and apart. Each is taken where it fits first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires finds_first::<R, T, F>(through),
    ensures out == inside(letters(text), 0, letters(text).len() as int, runs@),
))]
#[allow(clippy::indexing_slicing, reason = "The index stands below the length that was read.")]
fn in_order<R, T: Copy, F: Fn(&R, T) -> Option<T>>(text: T, runs: &[R], through: F) -> bool {
    let mut rest = text;
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(runs@.subrange(0, runs@.len() as int) =~= runs@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= runs@.len(),
            finds_first::<R, T, F>(through),
            inside(letters(text), 0, letters(text).len() as int, runs@)
                == inside(letters(rest), 0, letters(rest).len() as int, runs@.subrange(next as int, runs@.len() as int)),
        decreases runs@.len() - next,
    ))]
    while next < runs.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(inside);
            let left = runs@.subrange(next as int, runs@.len() as int);
            assert(left[0] == runs@[next as int]);
            assert(left.drop_first() =~= runs@.subrange(next + 1, runs@.len() as int));
        }
        match through(&runs[next], rest) {
            Some(after) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let (s, t) = (letters(rest), letters(after));
                    let (n, m) = choose|n: int, m: int| #[trigger] first_fit(runs@[next as int], s, t, n, m);
                    first_fit_is_enough(s, t, n, m, runs@.subrange(next as int, runs@.len() as int));
                }
                rest = after;
            }
            None => return false,
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(inside); }
    true
}

/// Whether `text` is LIKE the pattern of these runs. `start`, `end` and `through` give what is left of a text without a run
/// at its start, at its end, or up to the end of its first fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        one_length::<R>(),
        finds_start::<R, T, S>(start),
        finds_end::<R, T, E>(end),
        finds_first::<R, T, F>(through),
        tells_empty::<T, N>(empty),
    ensures
        out == is_like(letters(text), *first, match after { Some((middle, last)) => Some((middle@, *last)), None => None }),
))]
pub fn like<R, T: Copy, S: Fn(&R, T) -> Option<T>, E: Fn(&R, T) -> Option<T>, F: Fn(&R, T) -> Option<T>, N: Fn(T) -> bool>(
    text: T, first: &R, after: Option<(&[R], &R)>, start: S, end: E, through: F, empty: N,
) -> bool {
    let rest = match start(first, text) {
        Some(rest) => rest,
        None => return false,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        let s = letters(text);
        let n = choose|n: int| 0 <= n <= s.len() && #[trigger] fit_at(*first, s, 0, n) && letters(rest) == s.subrange(n, s.len() as int);
        assert(s.subrange(0, n).len() == n && s.subrange(0, s.len() as int).len() == s.len());
    }
    let (middle, last) = match after {
        Some((middle, last)) => (middle, last),
        None => return empty(rest),
    };
    let between = match end(last, rest) {
        Some(between) => between,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                let s = letters(text);
                let n = choose|n: int| 0 <= n <= s.len() && #[trigger] fit_at(*first, s, 0, n) && letters(rest) == s.subrange(n, s.len() as int);
                an_end_is_needed(s, *first, middle@, *last, n);
            }
            return false;
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        let (s, r) = (letters(text), letters(rest));
        let whole = s.len() as int;
        let n = choose|n: int| 0 <= n <= s.len() && #[trigger] fit_at(*first, s, 0, n) && r == s.subrange(n, whole);
        let m = choose|m: int| 0 <= m <= r.len() && #[trigger] fit_at(*last, r, m, r.len() as int) && letters(between) == r.subrange(0, m);
        assert(r.subrange(m, r.len() as int) =~= s.subrange(n + m, whole));
        assert(fit_at(*last, s, n + m, whole));
        assert(r.subrange(0, m) =~= s.subrange(n, n + m));
        the_ends_are_fixed(s, *first, middle@, *last, n, n + m);
        shifted(s, n, n + m, 0, m, middle@);
    }
    in_order(between, middle, through)
}
