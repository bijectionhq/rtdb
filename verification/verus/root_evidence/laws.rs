//! What the evidence of a stored root gives a database that starts from it, over the production steps `root_evidence`.

use crate::root_evidence::{Identity, Listed, Nothing, Read, borrows, carries, is_kept, listed, nothing_found, ordered};
use crate::root_evidence::{Borrows, Files, filtered_birth, in_order, staged_image, staged_opening, staged_puncture};
use vstd::prelude::*;

verus! {

/// Exact ownership and nonempty ciphertext are both necessary to name a staged selection.
fn staged_for<T>(recorded: u128, parent: u128, owner: u128, child: u128, bytes: usize, value: T) -> (out: Option<T>)
    ensures out == if recorded == parent && owner == child && bytes > 0 { Some(value) } else { None },
{
    staged_image(filtered_birth(recorded, parent, child, Some((owner, (bytes, value)))))
}

/// A failed request keeps its original error for both operations unless the unit is already gone.
fn staged_failures<E>(gone: bool, read: E, drop_error: E) -> (out: (Result<bool, E>, Result<(), E>))
    ensures out == if gone { (Ok(false), Ok(())) } else { (Err(read), Err(drop_error)) },
{
    (staged_opening::<(), E>(Err((gone, read))), staged_puncture(Err((gone, drop_error))))
}

/// No way to ask for a root turns a failed read into an answer: neither the reader of a listing nor a search says "gone".
fn a_failed_read_says_nothing<B, E>(error: E, gone_since: bool) -> (out: (Listed<B, E>, Nothing))
    ensures out.0 is Unread, out.1 is Unread,
{
    (listed(Read::Failed(error), gone_since), nothing_found(false))
}

/// A birth that reads files of another database is refused without a reference to them, and only such a birth.
fn a_borrowed_birth_needs_its_reference(files: Files, child: u128, root: Identity) -> (out: bool)
    ensures out == !crate::root_evidence::reads_another(files, child),
{
    let reads = match borrows(files, child) { Borrows::Nothing => None, _ => Some(root) };
    is_kept(reads, None)
}

/// Along a chain of declared losses no database is born below the custody dependency of the first.
fn a_dependency_stays_along_losses(first: Option<u64>, second: Option<u64>, third: Option<u64>) -> (out: bool)
    ensures out,
{
    if carries(first, second) && carries(second, third) { carries(first, third) } else { true }
}

/// A list that is admitted names no debt twice.
fn a_debt_is_owed_once(owed: &[(u128, u64)], Ghost(i): Ghost<int>, Ghost(j): Ghost<int>) -> (out: bool)
    requires 0 <= i < j < owed@.len(),
    ensures out ==> owed@[i] != owed@[j],
{
    let out = ordered(owed);
    proof { if out { assert(in_order(owed@)); assert(crate::root_evidence::before(owed@[i], owed@[j])); } }
    out
}

}
