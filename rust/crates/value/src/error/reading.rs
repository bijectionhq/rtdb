//! What a refusal tells of its kind and of its doubt, and which name of it is told.
//!
//! A kind is read here alone, so no reader compares the text of a code. A doubt about an earlier use of the key is only
//! ever added: it wins over what the kind says of the attempt.
//!
//! `verification/verus/refusal_reading` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

use crate::{
    ending::{Ending, Stop, StopReason, WriteState, ended},
    error::{BusyKind, ConflictKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, Overload, RouteRefusal, UnavailableKind},
    outcome::{Fate, OutcomeEffect, Retry, classify},
};
#[cfg(verus_keep_ghost)]
use crate::outcome::Recourse;

#[cfg(verus_keep_ghost)]
verus! {

/// The refusal is Busy for a reason that its producer names. An overload is named by its dimension instead.
pub open spec fn named_by_producer(kind: Kind) -> bool { kind matches Kind::Busy(busy) && !(busy is Overloaded) }

/// The request, and not the node or the moment, is why it was refused.
pub open spec fn blames_request(kind: Kind) -> bool {
    kind is Incorrect || kind is Unsupported || kind is NotFound || kind is Forbidden || kind is Conflict || kind.left()
}

/// The other side stopped waiting, which does not say that the work stopped.
pub open spec fn waiting_ended(kind: Kind) -> bool {
    kind matches Kind::Interrupted(how) && (how is CompletionUnknown || how is Cancelled || how is DeadlineExceeded)
}

/// A name that a peer may give: some text, without the byte that ends a text on a wire.
pub open spec fn sendable(name: Seq<u8>) -> bool {
    name.len() > 0 && forall|i: int| 0 <= i < name.len() ==> #[trigger] name[i] != 0
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
    /// The overload dimension that refused, where one did.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(dimension) ==> *self == Kind::Busy(BusyKind::Overloaded(dimension)),
        out is None ==> !(*self matches Kind::Busy(busy) && busy is Overloaded),
    ))]
    pub fn overload(&self) -> Option<Overload> {
        match self {
            Self::Busy(BusyKind::Overloaded(dimension)) => Some(*dimension),
            _ => None,
        }
    }

    /// The pool that holds the database now, and its route generation, where the refusal says that it moved.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> (*self matches Kind::Route(route) && route is Moved),
        *self matches Kind::Route(RouteRefusal::Moved { pool, generation }) ==>
            (out matches Some((holder, at)) && holder@ == pool@ && at == generation),
    ))]
    pub fn moved_to(&self) -> Option<(&str, u64)> {
        match self {
            Self::Route(RouteRefusal::Moved { pool, generation }) => Some((pool.as_str(), *generation)),
            _ => None,
        }
    }

    /// The unit that an erase closed, where that refused a write.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> (*self matches Kind::Conflict(conflict) && conflict is Erased),
        *self matches Kind::Conflict(ConflictKind::Erased { unit }) ==>
            (out matches Some(closed) && closed@ == unit@),
    ))]
    pub fn erased_unit(&self) -> Option<&[u8]> {
        match self {
            Self::Conflict(ConflictKind::Erased { unit }) => Some(unit.as_slice()),
            _ => None,
        }
    }

    /// The database ended, and did not only move.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.left() && !(*self matches Kind::Route(route) && route is Moved)),
    ))]
    pub fn is_gone(&self) -> bool { matches!(self, Self::Route(RouteRefusal::Gone)) }

    /// This node does not hold the database, and another one may.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (*self matches Kind::Route(route) && route is NotHere),
        out ==> !self.left(),
    ))]
    pub fn is_not_here(&self) -> bool { matches!(self, Self::Route(RouteRefusal::NotHere { .. })) }

    /// Whether a refusal of this kind can name the bound that a vector read must state.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (*self == Kind::Unavailable(UnavailableKind::VectorUncalibrated)
            || *self == Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount))),
    ))]
    pub fn admits_calibration_bound(&self) -> bool {
        matches!(self, Self::Unavailable(UnavailableKind::VectorUncalibrated)
            | Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)))
    }

    /// Whether a refusal of this kind can name the grant root that it refused: only one that judged the credential.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (*self == Kind::Forbidden(ForbiddenKind::PermissionDenied)
            || *self == Kind::Forbidden(ForbiddenKind::AuthenticationFailed)),
        out ==> blames_request(*self),
    ))]
    pub fn judges_grant_root(&self) -> bool {
        matches!(self, Self::Forbidden(ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed))
    }

    /// Whether the request is why it was refused. A refusal that left the request unjudged never says so.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == blames_request(*self)))]
    pub fn is_caller_error(&self) -> bool { !self.category().leaves_unjudged() }

    /// What to do next, where `doubt` says that an earlier use of the key may have applied.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is ResolveFirst <==> doubt || self.only_a_receipt_settles(),
        !doubt && (*self is Incorrect || *self is Unsupported || *self is NotFound || *self is Forbidden || *self is Fault)
            ==> out is Never,
        !doubt && *self is Busy ==> out is Later || out is Now,
    ))]
    pub fn retry_under(&self, doubt: bool) -> Retry {
        if doubt { Retry::ResolveFirst } else { self.retry() }
    }

    /// Whether the attempt or, under `doubt`, an earlier use of its key may have applied.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is MayHaveApplied <==> doubt || self.may_have_applied(),
    ))]
    pub fn effect_under(&self, doubt: bool) -> OutcomeEffect {
        if doubt { OutcomeEffect::MayHaveApplied } else { self.effect() }
    }

    /// The fate of the request that this refusal ended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Unknown <==> doubt || self.may_have_applied(),
        doubt || self.only_a_receipt_settles() ==> out == (Fate::Unknown { recourse: Recourse::Resolve }),
    ))]
    pub fn fate_under(&self, doubt: bool) -> Fate {
        classify(self.effect_under(doubt), self.retry_under(doubt), doubt, false)
    }

    /// The fate of a request that was sent, where this refusal is the reply. A cancellation or a deadline that the other side
    /// reports does not say whether it had already handed the request on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Unknown <==> doubt || waiting_ended(*self) || self.may_have_applied(),
        doubt ==> out == (Fate::Unknown { recourse: Recourse::Resolve }),
        !doubt && waiting_ended(*self) ==> out == (Fate::Unknown { recourse: Recourse::SameKey }),
    ))]
    pub fn fate_of_reply(&self, doubt: bool) -> Fate {
        let interrupted = matches!(self, Self::Interrupted(
            InterruptedKind::CompletionUnknown | InterruptedKind::Cancelled | InterruptedKind::DeadlineExceeded));
        classify(self.effect_under(doubt), self.retry_under(doubt), doubt, interrupted)
    }

    /// The producer's name for a Busy refusal that no overload dimension names: the one that a peer sent, else its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> named_by_producer(*self),
        out matches Some(name) ==> name@ == (match received { Some(sent) => sent@, None => own@ }),
    ))]
    pub fn busy_name<'a>(&self, received: Option<&'a str>, own: &'a str) -> Option<&'a str> {
        match self {
            Self::Busy(BusyKind::Overloaded(_)) => None,
            Self::Busy(_) => match received {
                Some(sent) => Some(sent),
                None => Some(own),
            },
            _ => None,
        }
    }

    /// The name that is told: the producer's for a Busy refusal, and `otherwise` for any other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == (if !named_by_producer(*self) { otherwise@ } else { match received { Some(sent) => sent@, None => own@ } }),
    ))]
    pub fn told_name<'a>(&self, received: Option<&'a str>, own: &'a str, otherwise: &'a str) -> &'a str {
        match self.busy_name(received, own) {
            Some(name) => name,
            None => otherwise,
        }
    }

    /// The name of a peer to keep beside this kind, after `sent` arrived where `held` was kept. Only a Busy refusal keeps one,
    /// and only a name that says something else than its own code and can be sent on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        named_by_producer(*self) && sent@ != own@ && sendable(encode_utf8(sent@)) ==> out == Some(sent),
        !(named_by_producer(*self) && sent@ != own@ && sendable(encode_utf8(sent@))) ==> out == held,
    ))]
    pub fn kept_name(&self, own: &str, held: Option<String>, sent: String) -> Option<String> {
        if self.busy_name(None, own).is_none() || sent.as_str() == own || !is_sendable(sent.as_str().as_bytes()) {
            return held;
        }
        Some(sent)
    }
}

/// Whether a peer may give the name whose bytes these are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sendable(name@)))]
fn is_sendable(name: &[u8]) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= name@.len(), forall|i: int| 0 <= i < at ==> #[trigger] name@[i] != 0,
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if name[at] == 0 { return false; }
        at += 1;
    }
    name.len() > 0
}

/// Whether an earlier use of the key may have applied, after an effect was added to what was held. It is never taken away.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held || effect is MayHaveApplied)))]
pub fn doubt_after(held: bool, effect: OutcomeEffect) -> bool {
    match effect {
        OutcomeEffect::NotApplied => held,
        OutcomeEffect::MayHaveApplied => true,
    }
}

/// The end of a call that `stop` ended while its write stood at `write`: what `told` says of the reason, and the effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|reason: StopReason| #[trigger] call_requires(told, (reason,)),
    ensures
        stop is StatementTime ==> call_ensures(told, (StopReason::StatementTimeout,), out.0),
        stop is CallDeadline ==> call_ensures(told, (StopReason::DeadlineExceeded,), out.0),
        stop is Cancel || stop is NodeStop ==> call_ensures(told, (StopReason::Cancelled,), out.0),
        out.1 is MayHaveApplied <==> write is MaybeHeld || write is Committed,
))]
pub fn told_end<E, F: FnOnce(StopReason) -> E>(stop: Stop, write: WriteState, told: F) -> (E, OutcomeEffect) {
    let Ending { reason, effect } = ended(stop, write);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost teller = told; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(teller == told);
        match stop {
            Stop::StatementTime => { assert(reason == StopReason::StatementTimeout); }
            Stop::CallDeadline => { assert(reason == StopReason::DeadlineExceeded); }
            Stop::Cancel | Stop::NodeStop => { assert(reason == StopReason::Cancelled); }
        }
    }
    let said = told(reason);
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(teller, (reason,), said)); }
    (said, effect)
}

/// The recorded time of the cut at `position`. No record stands at position zero, so that cut has no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    position == 0 ==> out is None,
    position > 0 ==> out == time,
))]
pub fn cut_time(position: u64, time: Option<i64>) -> Option<i64> {
    if position > 0 { time } else { None }
}

/// The words of a refusal: its message, also an empty one, and its name only where it has no message.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    message matches Some(words) ==> out == words,
    message is None ==> out@ == name@,
))]
pub fn words(message: Option<String>, name: &str) -> String {
    match message {
        Some(words) => words,
        None => name.to_owned(),
    }
}

/// What the end of a load adds about the batch that stopped it. It says something exactly where that batch is in doubt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@.len() > 0 <==> in_doubt))]
pub fn batch_doubt(in_doubt: bool) -> &'static str {
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_strlit("; the batch that stopped may be committed too");
        reveal_strlit("");
    }
    if in_doubt { "; the batch that stopped may be committed too" } else { "" }
}
