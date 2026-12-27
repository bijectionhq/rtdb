//! What a request for a database names, and which limit a refusal names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a drop names the writer that has to stop. No writer has epoch zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> epoch == 0))]
pub(super) fn names_writer(epoch: u64) -> bool {
    epoch != 0
}

/// Whether two ids are the same, byte for byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left@ == right@))]
pub(super) fn same_id(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= left@.len(),
            left@.len() == right@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - next,
    ))]
    while next < left.len() {
        if left[next] != right[next] {
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether a create made the database that was asked for. A request that names none takes any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    asked is None ==> out,
    asked is Some ==> (out <==> asked->Some_0@ == created@),
))]
pub(super) fn made_as_asked(asked: Option<&[u8]>, created: &[u8]) -> bool {
    match asked { Some(asked) => same_id(asked, created), None => true }
}

/// Whether the number of a kind of limit names one. Zero is the kind that its sender left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> kind == 0))]
pub(super) fn names_limit(kind: i32) -> bool {
    kind != 0
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ForkQuestion { Order, Replay, Resolve }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ForkReport<A, E> {
    Birth(A),
    End(A),
    Absence(A),
    Refusal(E, bool),
    Unexpected,
}

/// Only an explicit resolution can certify absence.
/// A lower-level discard or reservation refusal during resolution leaves the answer open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match report {
        ForkReport::Birth(a) => out == Some(Ok(a)),
        ForkReport::End(a) => out == if question is Order { None } else { Some(Ok(a)) },
        ForkReport::Absence(a) => out == if question is Resolve { Some(Ok(a)) } else { None },
        ForkReport::Refusal(e, indirect) => out == if question is Resolve && indirect { None } else { Some(Err(e)) },
        ForkReport::Unexpected => out == None,
    },
))]
pub(super) fn fork_answer<A, E>(question: ForkQuestion, report: ForkReport<A, E>) -> Option<Result<A, E>> {
    use ForkQuestion::*;
    use ForkReport::*;
    match (question, report) {
        (_, Birth(a)) | (Replay | Resolve, End(a)) | (Resolve, Absence(a)) => Some(Ok(a)),
        (Resolve, Refusal(_, true)) => None,
        (_, Refusal(error, _)) => Some(Err(error)),
        (Order, End(_)) => None,
        (Order | Replay, Absence(_)) | (_, Unexpected) => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{ForkQuestion::*, ForkReport::*, fork_answer};

    #[test]
    fn only_desk_resolution_can_certify_absence() {
        for mode in [Order, Replay, Resolve] {
            let answer = |report| fork_answer::<u8, u8>(mode, report);
            assert_eq!(answer(Birth(1)), Some(Ok(1)));
            assert_eq!(answer(End(2)), (!matches!(mode, Order)).then_some(Ok(2)));
            assert_eq!(answer(Absence(3)), matches!(mode, Resolve).then_some(Ok(3)));
            assert_eq!(answer(Refusal(4, true)), (!matches!(mode, Resolve)).then_some(Err(4)));
            assert_eq!(answer(Refusal(5, false)), Some(Err(5)));
            assert_eq!(answer(Unexpected), None);
        }
    }
}
