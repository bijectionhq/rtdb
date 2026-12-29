//! What a page of rows tells a reader whose label restricts it.
//!
//! The model walks the keys of a page's ranges in their order. Where a window ends is any split of them, because it follows
//! from rows that the reader may not see. `page` calls the shipped step after each window.

use crate::after_window::{AfterWindow, after_window};
use vstd::prelude::*;

verus! {

/// A key of the page's ranges: whether the reader may see its row, and whether the row matches the request.
#[derive(Clone, Copy)]
pub struct Key {
    pub id: u64,
    pub readable: bool,
    pub matches: bool,
}

/// The rows found so far, after a walk over `keys` that stops at the row past the page.
pub open spec fn found(keys: Seq<Key>, limit: nat, held: Seq<u64>) -> Seq<u64>
    decreases keys.len(),
{
    if keys.len() == 0 || held.len() > limit {
        held
    } else {
        let key = keys[0];
        found(keys.drop_first(), limit, if key.readable && key.matches { held.push(key.id) } else { held })
    }
}

/// The keys that the reader may see.
#[verifier::opaque]
pub open spec fn readable(keys: Seq<Key>) -> Seq<Key>
    decreases keys.len(),
{
    if keys.len() == 0 {
        keys
    } else {
        let rest = readable(keys.drop_first());
        if keys[0].readable { seq![keys[0]] + rest } else { rest }
    }
}

/// The rows and the cursor that `held` gives: the cursor is the last row shown, and there is none on the last page.
pub open spec fn told(held: Seq<u64>, limit: nat) -> (Seq<u64>, Option<u64>) {
    if held.len() > limit && limit > 0 { (held.take(limit as int), Some(held[limit - 1])) } else { (held, None) }
}

/// The answer to a reader whose label restricts it.
pub open spec fn answer(keys: Seq<Key>, limit: nat) -> (Seq<u64>, Option<u64>) { told(found(keys, limit, Seq::empty()), limit) }

pub proof fn hidden_rows_find_nothing(keys: Seq<Key>, limit: nat, held: Seq<u64>)
    ensures found(keys, limit, held) == found(readable(keys), limit, held),
    decreases keys.len(),
{
    reveal(readable);
    if keys.len() > 0 {
        let rest = keys.drop_first();
        let next = if keys[0].readable && keys[0].matches { held.push(keys[0].id) } else { held };
        hidden_rows_find_nothing(rest, limit, next);
        if keys[0].readable {
            assert(readable(keys)[0] == keys[0]);
            assert(readable(keys).drop_first() =~= readable(rest));
        } else if held.len() > limit {
            assert(found(readable(rest), limit, held) == held);
        }
    }
}

pub proof fn a_split_finds_the_same(first: Seq<Key>, rest: Seq<Key>, limit: nat, held: Seq<u64>)
    ensures found(first + rest, limit, held) == found(rest, limit, found(first, limit, held)),
    decreases first.len(),
{
    if first.len() == 0 {
        assert(first + rest =~= rest);
    } else if held.len() > limit {
        assert(found(first, limit, held) == held);
        assert(found(rest, limit, held) == held);
    } else {
        let next = if first[0].readable && first[0].matches { held.push(first[0].id) } else { held };
        assert((first + rest)[0] == first[0]);
        assert((first + rest).drop_first() =~= first.drop_first() + rest);
        a_split_finds_the_same(first.drop_first(), rest, limit, next);
    }
}

pub proof fn a_full_page_finds_no_more(keys: Seq<Key>, limit: nat, held: Seq<u64>)
    requires held.len() > limit,
    ensures found(keys, limit, held) == held,
{
}

/// A page that reads `keys` in windows which end at `ends`. Its answer to a restricted reader is that over the whole keys,
/// wherever the windows end.
pub fn page(keys: &[Key], ends: &[usize], limit: usize, restricted: bool) -> (out: (Vec<u64>, Option<u64>))
    requires
        0 < limit < usize::MAX,
        forall|i: int| 0 <= i < ends@.len() ==> #[trigger] ends@[i] <= keys@.len(),
    ensures restricted ==> (out.0@, out.1) == answer(keys@, limit as nat),
{
    let mut held: Vec<u64> = Vec::new();
    let mut at = 0usize;
    let mut window = 0usize;
    proof { assert(keys@.take(0) =~= Seq::<Key>::empty()); assert(held@ =~= Seq::<u64>::empty()); }
    loop
        invariant
            0 < limit < usize::MAX, window <= ends@.len(), at <= keys@.len(), held@.len() <= limit,
            held@ == found(keys@.take(at as int), limit as nat, Seq::empty()),
            forall|i: int| 0 <= i < ends@.len() ==> #[trigger] ends@[i] <= keys@.len(),
        decreases ends@.len() - window,
    {
        let end = if window < ends.len() { ends[window] } else { keys.len() };
        while at < end
            invariant
                0 < limit < usize::MAX, at <= keys@.len(), end <= keys@.len(), held@.len() <= limit,
                held@ == found(keys@.take(at as int), limit as nat, Seq::empty()),
            decreases end - at,
        {
            let key = keys[at];
            proof {
                let (first, one) = (keys@.take(at as int), seq![keys@[at as int]]);
                assert(keys@.take(at + 1) =~= first + one);
                a_split_finds_the_same(first, one, limit as nat, Seq::empty());
                assert(one.drop_first() =~= Seq::<Key>::empty());
                reveal_with_fuel(found, 3);
            }
            if key.readable && key.matches { held.push(key.id); }
            at = at + 1;
            if held.len() > limit {
                proof {
                    let (first, rest) = (keys@.take(at as int), keys@.skip(at as int));
                    assert(keys@ =~= first + rest);
                    a_split_finds_the_same(first, rest, limit as nat, Seq::empty());
                    a_full_page_finds_no_more(rest, limit as nat, held@);
                }
                let ghost whole = held@;
                let cursor = held[limit - 1];
                held.truncate(limit);
                proof { assert(held@ =~= whole.take(limit as int)); }
                return (held, Some(cursor));
            }
        }
        match after_window(window < ends.len(), restricted) {
            AfterWindow::Exhausted => {
                proof { assert(window >= ends@.len()); assert(at == keys@.len()); assert(keys@.take(at as int) =~= keys@); }
                return (held, None);
            }
            AfterWindow::EndsEarly => {
                // The cursor names the last key that the window looked at, a hidden one or not.
                let cursor = if at > 0 { Some(keys[at - 1].id) } else { None };
                return (held, cursor);
            }
            AfterWindow::GoesOn => {
                window = window + 1;
            }
        }
    }
}

/// Two databases that differ only in rows which the reader may not see give it the same page and the same cursor, wherever
/// the windows of either end.
pub proof fn hidden_rows_change_no_answer(one: Seq<Key>, other: Seq<Key>, limit: nat)
    requires readable(one) == readable(other),
    ensures answer(one, limit) == answer(other, limit),
{
    hidden_rows_find_nothing(one, limit, Seq::empty());
    hidden_rows_find_nothing(other, limit, Seq::empty());
}

/// The cursor of such a page is the last row that it shows.
pub proof fn a_cursor_is_a_row_shown(keys: Seq<Key>, limit: nat)
    ensures answer(keys, limit).1 matches Some(at) ==> answer(keys, limit).0.len() == limit && at == answer(keys, limit).0.last(),
{
}

}
