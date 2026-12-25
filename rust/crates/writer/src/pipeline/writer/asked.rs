//! What a caller hands to the writer's queue, and what it is told when no answer comes back.
//!
//! The one thing that a caller may not be told is that a publication was refused when its answer was lost: the writer may
//! have decided it. Its reply is a [`Deciding`], which only [`decided`] makes, so no other request can carry one and the
//! queued submission says by itself what its loss means. `verification/verus/writer_asked` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a request asks of the writer, as far as the loss of its answer matters.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Asked {
    /// It decides no publication. Its loss is told as an unavailable writer, which does not say that the step was not applied:
    /// a lost Stage or Abandon may stand.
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

/// The reply to a request that decides a publication.
pub(super) struct Deciding<R>(R);

/// A submission for the queue, with what it asks. Its constructors fix the second.
pub(super) struct Queued<S> {
    submission: S,
    asked: Asked,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The writer had the request, and the request decides a publication.
pub(super) open spec fn may_have_applied(loss: Loss) -> bool { loss == Loss::Unanswered(Asked::Publication) }

impl<R> Deciding<R> {
    /// The reply that the caller waits on.
    pub(super) closed spec fn held(self) -> R { self.0 }
}

impl<S> Queued<S> {
    pub(super) closed spec fn carries(self) -> S { self.submission }

    pub(super) closed spec fn asks(self) -> Asked { self.asked }
}

} // verus!

/// The submission that `ask` makes of this caller's reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(ask, (reply,)),
    ensures call_ensures(ask, (reply,), out),
))]
pub(super) fn handed<R, S>(reply: R, ask: impl FnOnce(R) -> S) -> S { ask(reply) }

impl<R> Deciding<R> {
    /// The reply itself, for the writer that answers it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.held()))]
    pub(super) fn into_reply(self) -> R { self.0 }
}

impl<S> Queued<S> {
    /// What goes to the queue, and what its loss would leave unknown.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.carries(), out.1 == self.asks()))]
    pub(super) fn split(self) -> (S, Asked) { (self.submission, self.asked) }
}

/// The submission that `ask` makes of this caller's reply, for a request that decides no publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(ask, (reply,)),
    ensures
        call_ensures(ask, (reply,), out.carries()),
        out.asks() == Asked::Step,
))]
pub(super) fn step<R, S>(reply: R, ask: impl FnOnce(R) -> S) -> Queued<S> {
    Queued { submission: ask(reply), asked: Asked::Step }
}

/// [`step`] for a submission that carries its control in a box.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(control, (reply,)),
        forall|made: Box<C>| call_ensures(control, (reply,), *made) ==> #[trigger] call_requires(carry, (made,)),
    ensures
        exists|made: Box<C>| #[trigger] call_ensures(control, (reply,), *made) && call_ensures(carry, (made,), out.carries()),
        out.asks() == Asked::Step,
))]
pub(super) fn boxed<R, C, S>(reply: R, control: impl FnOnce(R) -> C, carry: impl FnOnce(Box<C>) -> S) -> Queued<S> {
    let made = Box::new(control(reply));
    Queued { submission: carry(made), asked: Asked::Step }
}

/// [`boxed`] for the control that decides a publication. It is the one place that makes a [`Deciding`] reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|own: Deciding<R>| own.held() == reply ==> #[trigger] call_requires(decide, (own,)),
        forall|own: Deciding<R>, made: Box<C>| own.held() == reply && #[trigger] call_ensures(decide, (own,), *made)
            ==> call_requires(carry, (made,)),
    ensures
        exists|own: Deciding<R>, made: Box<C>| own.held() == reply && #[trigger] call_ensures(decide, (own,), *made)
            && call_ensures(carry, (made,), out.carries()),
        out.asks() == Asked::Publication,
))]
pub(super) fn decided<R, C, S>(
    reply: R, decide: impl FnOnce(Deciding<R>) -> C, carry: impl FnOnce(Box<C>) -> S,
) -> Queued<S> {
    let made = Box::new(decide(Deciding(reply)));
    Queued { submission: carry(made), asked: Asked::Publication }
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
    }

    #[test]
    fn a_submission_says_by_itself_what_it_asks() {
        assert_eq!(step(3, |reply| reply + 1).split(), (4, Asked::Step));
        assert_eq!(boxed(3, |reply| reply + 1, |made: Box<i32>| *made).split(), (4, Asked::Step));
        assert_eq!(decided(3, |reply: Deciding<i32>| reply.into_reply() + 1, |made: Box<i32>| *made).split(), (4, Asked::Publication));
    }
}
