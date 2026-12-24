//! What a caller hands to the writer's queue, and what it is told when no answer comes back.
//!
//! The one thing that a caller may not be told is that a publication was refused when its answer was lost: the writer may
//! have decided it. `verification/verus/writer_asked` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a request asks of the writer, as far as the loss of its answer matters.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Asked {
    /// Its caller may ask again.
    Step,
    /// It decides a publication.
    Publication,
}

/// Where a request was lost.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Loss {
    /// The queue took no request. `ended` says that the writer was ended.
    Unsent { ended: bool },
    /// The queue took the request and no answer came.
    Unanswered(Asked),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The writer had the request, and the request decides a publication.
pub(super) open spec fn may_have_applied(loss: Loss) -> bool { loss == Loss::Unanswered(Asked::Publication) }

} // verus!

/// The submission that `ask` makes of this caller's reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(ask, (reply,)),
    ensures call_ensures(ask, (reply,), out),
))]
pub(super) fn handed<R, S>(reply: R, ask: impl FnOnce(R) -> S) -> S { ask(reply) }

/// The submission that carries, in a box, what `control` makes of this caller's reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(control, (reply,)),
        forall|made: Box<C>| call_ensures(control, (reply,), *made) ==> #[trigger] call_requires(carry, (made,)),
    ensures
        exists|made: Box<C>| call_ensures(control, (reply,), *made) && #[trigger] call_ensures(carry, (made,), out),
))]
pub(super) fn boxed<R, C, S>(reply: R, control: impl FnOnce(R) -> C, carry: impl FnOnce(Box<C>) -> S) -> S {
    let made = Box::new(control(reply));
    carry(made)
}

/// What the caller of a lost request is told: `unknown` exactly when the request may have applied, and otherwise `ended`
/// when the writer was ended, or `closed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(ended, ()), call_requires(closed, ()), call_requires(unknown, ()),
    ensures
        may_have_applied(loss) ==> call_ensures(unknown, (), out),
        !may_have_applied(loss) ==> call_ensures(ended, (), out) || call_ensures(closed, (), out),
        loss == (Loss::Unsent { ended: true }) ==> call_ensures(ended, (), out),
        loss != (Loss::Unsent { ended: true }) && !may_have_applied(loss) ==> call_ensures(closed, (), out),
))]
pub(super) fn told<E>(loss: Loss, ended: impl FnOnce() -> E, closed: impl FnOnce() -> E, unknown: impl FnOnce() -> E) -> E {
    match loss {
        Loss::Unsent { ended: true } => ended(),
        Loss::Unanswered(Asked::Publication) => unknown(),
        Loss::Unsent { ended: false } | Loss::Unanswered(Asked::Step) => closed(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_publication_is_unknown_and_an_unsent_request_is_not() {
        let told = |loss| told(loss, || "ended", || "closed", || "unknown");
        assert_eq!(told(Loss::Unsent { ended: true }), "ended");
        assert_eq!(told(Loss::Unsent { ended: false }), "closed");
        assert_eq!(told(Loss::Unanswered(Asked::Step)), "closed");
        assert_eq!(told(Loss::Unanswered(Asked::Publication)), "unknown");
        assert_eq!(boxed(3, |reply| reply + 1, |made: Box<i32>| (*made, "sent")), (4, "sent"));
    }
}
