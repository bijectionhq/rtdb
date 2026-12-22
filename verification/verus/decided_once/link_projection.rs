//! The two statements of this area that link area `decided_once` ties to Lean `RTDB.System.CommitStep`. A slot stays
//! abstract, and `due` says that the bound of the head reached the horizon of a slot.

use vstd::prelude::*;

verus! {

/// The head shows each decision in the first `n` positions of `log`, unless the bound reached its slot. This is
/// `CommitStep.Remembers`.
// lean-link: decided_once = RTDB.System.CommitStep.Remembers
pub open spec fn remembers_log<S>(log: spec_fn(nat) -> Option<S>, due: spec_fn(S) -> bool, present: spec_fn(nat) -> bool, n: nat) -> bool {
    forall|p: nat| 0 < p <= n ==> ((#[trigger] log(p)) matches Some(held) ==> present(p) || due(held))
}

/// The lookup before a decision found no receipt of `slot`, and the bound had not reached it. This is
/// `CommitStep.Looked` with the answer `fresh`.
// lean-link: decided_once = RTDB.System.CommitStep.Looked
pub open spec fn finds_nothing<S>(log: spec_fn(nat) -> Option<S>, due: spec_fn(S) -> bool, present: spec_fn(nat) -> bool, n: nat, slot: S) -> bool {
    !due(slot) && (forall|p: nat| 0 < p <= n ==> ((#[trigger] log(p)) matches Some(held) ==> (present(p) ==> held != slot)))
}

}
