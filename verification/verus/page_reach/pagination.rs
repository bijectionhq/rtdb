use crate::listing::{ListContinuation, ListingCursors};
use vstd::{laws_cmp::obeys_cmp, prelude::*};

verus! {
spec fn prior(tokens: Seq<Option<ListContinuation>>, end: int, value: Seq<char>) -> bool {
    exists|j: int| 0 <= j < end && (#[trigger] tokens[j] matches Some(s) && s.text() == value)
}

spec fn clear(tokens: Seq<Option<ListContinuation>>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> (#[trigger] tokens[i] matches Some(s) &&
        s.text().len() > 0 && !prior(tokens, i, s.text()))
}

// A trace of provider replies may be partial. Return the length of
// the accepted nonterminal prefix and true only for explicit exhaustion.
// Some(false) is a protocol failure. None leaves the listing unfinished.
fn follow(tokens: &[Option<ListContinuation>]) -> (out: (usize, Option<bool>))
    requires obeys_cmp::<String>(),
    ensures
        out.0 <= tokens.len(),
        clear(tokens@, out.0 as int),
        out.1.is_none() == (out.0 == tokens.len()),
        out.0 < tokens.len() ==> match tokens@[out.0 as int] {
            None => out.1 == Some(true),
            Some(s) => out.1 == Some(false) &&
                (s.text().len() == 0 || prior(tokens@, out.0 as int, s.text())),
        },
{
    let mut cursors = ListingCursors::default();
    let mut i = 0;
    while i < tokens.len()
        invariant
            obeys_cmp::<String>(),
            i <= tokens.len(), clear(tokens@, i as int), cursors.valid(),
            forall|s: Seq<char>| #[trigger] cursors.tokens().contains(s) == prior(tokens@, i as int, s),
        decreases tokens.len() - i,
    {
        let next = tokens[i].as_ref();
        let ghost before = cursors.tokens();
        let accepted = cursors.accept(next);
        if !accepted { return (i, Some(false)); }
        let Some(token) = next else { return (i, Some(true)); };
        assert(clear(tokens@, i as int + 1));
        assert forall|s: Seq<char>| #[trigger] cursors.tokens().contains(s)
            == prior(tokens@, i as int + 1, s) by {
            assert(before.contains(s) == prior(tokens@, i as int, s));
            if s == token.text() { assert(prior(tokens@, i as int + 1, s)); }
        }
        i += 1;
    }
    (i, None)
}

}
