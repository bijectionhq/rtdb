//! What an image says of the grants, and what the log up to its position says, are the same (`every_grant_is_read_back`),
//! and a grant stands until no redemption can ask for it (`a_grant_stands`).
//!
//! Both are about `grants::fold` and `grants::reopened`, which the writer, every replaying node and every opener call.
//! The premises are contracts of what those are given: the ordered maps of the book are maps and list each entry once,
//! and the snapshot's codec returns the lists it was given.

use crate::grants::{Edit, Grants, Placed, alike, folded};
use vstd::prelude::*;

verus! {

/// One reservation record of the log, with the position below which a conflict is closed where the record is folded.
ghost struct Step<K, P, F> {
    pub sequence: u64,
    pub edit: Edit<K, P, F>,
    pub closed: u64,
}

/// The book that `records`, folded in log order, make of `book`.
#[verifier::opaque]
spec fn after<K: Placed, P, F>(book: Grants<K, P, F>, records: Seq<Step<K, P, F>>) -> Grants<K, P, F>
    decreases records.len(),
{
    if records.len() == 0 { book } else {
        let last = records.last();
        folded(after(book, records.drop_last()), last.sequence, last.edit, last.closed)
    }
}

proof fn one_step<K: Placed, P, F>(a: Grants<K, P, F>, b: Grants<K, P, F>, step: Step<K, P, F>)
    requires alike(a, b),
    ensures alike(folded(a, step.sequence, step.edit, step.closed), folded(b, step.sequence, step.edit, step.closed)),
{
    let x = folded(a, step.sequence, step.edit, step.closed);
    let y = folded(b, step.sequence, step.edit, step.closed);
    if let Edit::Redeemed { conflict, .. } = step.edit {
        assert((a.receipts)(conflict) == (b.receipts)(conflict));
    }
    assert forall|s: u64| #[trigger] (x.turns)(s) == (y.turns)(s) by {
        assert((a.turns)(s) == (b.turns)(s));
    }
    assert forall|k: K| #[trigger] (x.receipts)(k) == (y.receipts)(k) by {
        assert((a.receipts)(k) == (b.receipts)(k));
        if let Some(receipt) = (a.receipts)(k) {
            assert((a.turns)(receipt.sequence) == (b.turns)(receipt.sequence));
        }
    }
}

proof fn every_step<K: Placed, P, F>(a: Grants<K, P, F>, b: Grants<K, P, F>, records: Seq<Step<K, P, F>>)
    requires alike(a, b),
    ensures alike(after(a, records), after(b, records)),
    decreases records.len(),
{
    reveal(after);
    if records.len() > 0 {
        every_step(a, b, records.drop_last());
        one_step(after(a, records.drop_last()), after(b, records.drop_last()), records.last());
    }
}

proof fn in_two_parts<K: Placed, P, F>(book: Grants<K, P, F>, earlier: Seq<Step<K, P, F>>, later: Seq<Step<K, P, F>>)
    ensures after(book, earlier + later) == after(after(book, earlier), later),
    decreases later.len(),
{
    reveal(after);
    if later.len() == 0 {
        assert(earlier + later =~= earlier);
    } else {
        assert((earlier + later).drop_last() =~= earlier + later.drop_last());
        assert((earlier + later).last() == later.last());
        in_two_parts(book, earlier, later.drop_last());
    }
}

/// `earlier` are the records an image covers and `later` the ones above it. `read` is what `reopened` answers for that
/// image: its contract gives `alike(read, after(book, earlier))`, since `fold` keeps every book sound. The node that
/// opened from the image and folded `later` then holds the turns and the receipts of a node that folded the whole log.
proof fn every_grant_is_read_back<K: Placed, P, F>(
    book: Grants<K, P, F>, earlier: Seq<Step<K, P, F>>, later: Seq<Step<K, P, F>>, read: Grants<K, P, F>,
)
    requires alike(read, after(book, earlier)),
    ensures alike(after(read, later), after(book, earlier + later)),
{
    every_step(read, after(book, earlier), later);
    in_two_parts(book, earlier, later);
}

/// A grant stands, whatever is folded after it, while its conflict can still be redeemed or its turn is live. So a repeated
/// redemption finds it and none is granted twice.
proof fn a_grant_stands<K: Placed, P, F>(book: Grants<K, P, F>, step: Step<K, P, F>, conflict: K)
    requires
        (book.receipts)(conflict) is Some,
        conflict.position() >= step.closed || (book.turns)((book.receipts)(conflict)->Some_0.sequence) is Some,
    ensures
        (folded(book, step.sequence, step.edit, step.closed).receipts)(conflict) == (book.receipts)(conflict),
{
}

} // verus!
