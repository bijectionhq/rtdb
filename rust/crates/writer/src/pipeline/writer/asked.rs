//! What a caller hands to the writer's queue, and what it is told when no answer comes back.
//!
//! A caller may not be told that a write was refused when its answer was lost: the writer may have decided it. The reply of a
//! publication is a [`Deciding`], which only [`decided`] makes, so no other request can carry one and the queued submission
//! says by itself what its loss means.
//!
//! Nor may it be told that a request was not applied when nobody compared its key: an earlier send under that key may stand.
//! So whoever ends a request says what is known of its [`Key`], and [`left`] marks the refusal of an uncompared one.
//! `verification/verus/writer_asked` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a request asks of the writer, as far as the loss of its answer matters.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Asked {
    /// It has no key. Its loss is told as an unavailable writer, or as an ended one.
    Step,
    /// It has a key and decides no write: a Stage or an Abandon.
    Keyed,
    /// It has a key and decides a write: a Submit or a Publish.
    Write,
}

/// What is known of the key of a request that ends.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Key {
    /// The request has none.
    Absent,
    /// Nobody compared it with everything that the log holds under it, so an earlier send may stand.
    Uncompared,
    /// The writer compared it, and no earlier send was applied.
    Compared,
}

/// Where a request was lost.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Loss {
    /// The queue took no request. `ended` says that the writer was ended.
    Unsent { ended: bool, asked: Asked },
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

/// The writer had the request, and the request decides a write.
pub(super) open spec fn may_have_applied(loss: Loss) -> bool { loss == Loss::Unanswered(Asked::Write) }

/// The lost request has a key, which nobody compared.
pub(super) open spec fn is_keyed(loss: Loss) -> bool {
    match loss {
        Loss::Unsent { asked, .. } | Loss::Unanswered(asked) => asked != Asked::Step,
    }
}

/// `error` is the plain word for `loss`, without what is known of the key.
pub(super) open spec fn plainly<E, F: FnOnce() -> E, G: FnOnce() -> E>(loss: Loss, ended: F, closed: G, error: E) -> bool {
    match loss {
        Loss::Unsent { ended: true, .. } => call_ensures(ended, (), error),
        _ => call_ensures(closed, (), error),
    }
}

impl<R> Deciding<R> {
    /// The reply that the caller waits on.
    pub(super) closed spec fn held(self) -> R { self.0 }
}

impl<S> Queued<S> {
    pub(super) closed spec fn carries(self) -> S { self.submission }

    pub(super) closed spec fn asks(self) -> Asked { self.asked }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Asked {
    /// What is known of the key of a request that the writer never answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out is Absent) == (self == Asked::Step), (out is Uncompared) == (self != Asked::Step),
    ))]
    fn key(self) -> Key {
        match self {
            Asked::Step => Key::Absent,
            Asked::Keyed | Asked::Write => Key::Uncompared,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Key {
    /// What the writer's own refusal says of the key. `in_doubt` is its mark that an earlier send may stand.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out is Uncompared) == in_doubt, (out is Compared) == !in_doubt,
    ))]
    pub(super) fn after(in_doubt: bool) -> Self {
        if in_doubt { Key::Uncompared } else { Key::Compared }
    }
}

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

/// The submission that `ask` makes of this caller's reply, for a request without a key.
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

/// [`boxed`] for a control with a key that decides no write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(control, (reply,)),
        forall|made: Box<C>| call_ensures(control, (reply,), *made) ==> #[trigger] call_requires(carry, (made,)),
    ensures
        exists|made: Box<C>| #[trigger] call_ensures(control, (reply,), *made) && call_ensures(carry, (made,), out.carries()),
        out.asks() == Asked::Keyed,
))]
pub(super) fn keyed<R, C, S>(reply: R, control: impl FnOnce(R) -> C, carry: impl FnOnce(Box<C>) -> S) -> Queued<S> {
    let (submission, _) = boxed(reply, control, carry).split();
    Queued { submission, asked: Asked::Keyed }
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
        out.asks() == Asked::Write,
))]
pub(super) fn decided<R, C, S>(
    reply: R, decide: impl FnOnce(Deciding<R>) -> C, carry: impl FnOnce(Box<C>) -> S,
) -> Queued<S> {
    let made = Box::new(decide(Deciding(reply)));
    Queued { submission: carry(made), asked: Asked::Write }
}

/// The refusal that ends a request, as its caller hears it: `open` marks it where nobody compared the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(open, (error,)),
    ensures
        key is Uncompared ==> call_ensures(open, (error,), out),
        !(key is Uncompared) ==> out == error,
))]
pub(super) fn left<E>(key: Key, error: E, open: impl FnOnce(E) -> E) -> E {
    match key {
        Key::Uncompared => open(error),
        Key::Absent | Key::Compared => error,
    }
}

/// What the caller of a lost request is told: `unknown` exactly when the request may have applied, and otherwise `ended`
/// when the writer was ended, or `closed`. A request with a key hears each of these two through `open`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(ended, ()), call_requires(closed, ()), call_requires(unknown, ()),
        forall|error: E| #[trigger] call_requires(open, (error,)),
    ensures
        may_have_applied(loss) ==> call_ensures(unknown, (), out),
        !may_have_applied(loss) && !is_keyed(loss) ==> plainly(loss, ended, closed, out),
        !may_have_applied(loss) && is_keyed(loss)
            ==> exists|error: E| #[trigger] call_ensures(open, (error,), out) && plainly(loss, ended, closed, error),
))]
pub(super) fn told<E>(
    loss: Loss, ended: impl FnOnce() -> E, closed: impl FnOnce() -> E, unknown: impl FnOnce() -> E, open: impl FnOnce(E) -> E,
) -> E {
    match loss {
        Loss::Unanswered(Asked::Write) => unknown(),
        Loss::Unsent { ended: true, asked } => left(asked.key(), ended(), open),
        Loss::Unsent { ended: false, asked } => left(asked.key(), closed(), open),
        Loss::Unanswered(asked) => left(asked.key(), closed(), open),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_write_is_unknown_and_a_key_that_nobody_compared_is_marked() {
        let told = |loss| told(loss, || "ended".to_owned(), || "closed".to_owned(), || "unknown".to_owned(), |error| error + "?");
        assert_eq!(told(Loss::Unsent { ended: true, asked: Asked::Step }), "ended");
        assert_eq!(told(Loss::Unsent { ended: false, asked: Asked::Step }), "closed");
        assert_eq!(told(Loss::Unanswered(Asked::Step)), "closed");
        assert_eq!(told(Loss::Unanswered(Asked::Keyed)), "closed?");
        assert_eq!(told(Loss::Unanswered(Asked::Write)), "unknown");
        for asked in [Asked::Keyed, Asked::Write] {
            assert_eq!(told(Loss::Unsent { ended: true, asked }), "ended?");
            assert_eq!(told(Loss::Unsent { ended: false, asked }), "closed?");
        }
    }

    #[test]
    fn a_refusal_in_the_place_of_another_keeps_its_doubt() {
        let left = |key| left(key, "deadline".to_owned(), |error| error + "?");
        assert_eq!(left(Key::after(true)), "deadline?");
        assert_eq!(left(Key::after(false)), "deadline");
        assert_eq!(left(Key::Absent), "deadline");
    }

    #[test]
    fn a_submission_says_by_itself_what_it_asks() {
        assert_eq!(step(3, |reply| reply + 1).split(), (4, Asked::Step));
        assert_eq!(boxed(3, |reply| reply + 1, |made: Box<i32>| *made).split(), (4, Asked::Step));
        assert_eq!(keyed(3, |reply| reply + 1, |made: Box<i32>| *made).split(), (4, Asked::Keyed));
        assert_eq!(decided(3, |reply: Deciding<i32>| reply.into_reply() + 1, |made: Box<i32>| *made).split(), (4, Asked::Write));
    }
}
