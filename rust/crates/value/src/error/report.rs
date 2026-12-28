//! The action and diagnostic name a caller receives with a refusal.

use crate::error::Overload;
#[cfg(verus_keep_ghost)]
use crate::error::{BusyKind, ConflictKind, IncorrectKind, Kind, LimitKind, RouteRefusal, UnavailableKind};
use super::{Anomaly, class::{self, ErrorClass}, error_w46_step, public};
#[cfg(verus_keep_ghost)]
use super::reading;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
impl Anomaly {
    pub closed spec fn action(self) -> ErrorClass { class::caller_action(self.code.detail, &self.kind) }

    pub closed spec fn forwarded(self) -> Option<String> { self.diagnostics.busy_code }

    pub closed spec fn keeps_retry_policy(self, before: Self) -> bool {
        &&& self.diagnostics.retry_after_spec() == before.diagnostics.retry_after_spec()
        &&& self.diagnostics.prior_use_unknown == before.diagnostics.prior_use_unknown
    }

    pub closed spec fn producer_name(self) -> Seq<char> {
        match self.forwarded() { Some(sent) => sent@, None => self.code.name@ }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Anomaly {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.action()))]
    pub fn class(&self) -> ErrorClass { class::classify(self.code.detail, &self.kind) }

    /// The public cause, independent of the name used by its producer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.code.detail == Some(detail))))]
    pub fn has_detail(&self, detail: public::Detail) -> bool { error_w46_step::has_detail(self.code.detail, detail) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match self.forwarded() {
            Some(sent) => out matches Some(name) && name@ == sent@,
            None => out is None,
        },
    ))]
    fn received_code(&self) -> Option<&str> {
        match &self.diagnostics.busy_code {
            Some(sent) => Some(sent.as_str()),
            None => None,
        }
    }

    /// The producer's name for a non-overload Busy refusal, including when forwarded by a peer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> reading::named_by_producer(self.kind),
        out matches Some(name) ==> name@ == self.producer_name(),
    ))]
    pub fn busy_code(&self) -> Option<&str> {
        self.kind.busy_name(self.received_code(), self.code.name)
    }

    /// Retain the diagnostic code received with a Busy kind. It cannot change the kind or its policy.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.context == self.context,
        out.diagnostics.retry_after_spec() == self.diagnostics.retry_after_spec(),
        out.keeps_retry_policy(self),
        out.forwarded() == if reading::named_by_producer(self.kind) && code@ != self.code.name@
            && reading::sendable(vstd::utf8::encode_utf8(code@)) {
            Some(code)
        } else {
            self.forwarded()
        },
    ))]
    pub fn with_busy_code(mut self, code: String) -> Self {
        let held = self.diagnostics.take_busy_code();
        let kept = self.kind.kept_name(self.code.name, held, code);
        self.diagnostics.set_busy_code(kept);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == if reading::named_by_producer(self.kind) { self.producer_name() } else { self.code.name@ },
    ))]
    pub fn diagnostic_code(&self) -> &str { self.name_told(self.code.name) }

    /// The producer's name for a Busy refusal, and `otherwise` for any other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == if reading::named_by_producer(self.kind) { self.producer_name() } else { otherwise@ },
    ))]
    pub(super) fn name_told<'a>(&'a self, otherwise: &'a str) -> &'a str {
        self.kind.told_name(self.received_code(), self.code.name, otherwise)
    }

    /// The unit an `Erased` refusal names.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> (self.kind matches Kind::Conflict(conflict) && conflict is Erased),
        self.kind matches Kind::Conflict(ConflictKind::Erased { unit }) ==>
            (out matches Some(closed) && closed@ == unit@),
    ))]
    pub fn erased_unit(&self) -> Option<&[u8]> { self.kind.erased_unit() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.kind == Kind::Unavailable(UnavailableKind::VectorUncalibrated)
            || self.kind == Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount))),
    ))]
    pub fn admits_calibration_bound(&self) -> bool { self.kind.admits_calibration_bound() }

    /// The pool and route generation of a `Moved` refusal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> (self.kind matches Kind::Route(route) && route is Moved),
        self.kind matches Kind::Route(RouteRefusal::Moved { pool, generation }) ==>
            (out matches Some((holder, at)) && holder@ == pool@ && at == generation),
    ))]
    pub fn moved_to(&self) -> Option<(&str, u64)> { self.kind.moved_to() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.kind matches Kind::Route(RouteRefusal::Gone)),
    ))]
    pub fn is_gone(&self) -> bool { self.kind.is_gone() }

    /// This node does not hold the database the call names; another node may take the call.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.kind matches Kind::Route(route) && route is NotHere),
    ))]
    pub fn is_not_here(&self) -> bool { self.kind.is_not_here() }

    /// The overload dimension that refused this call, if it is an overload refusal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(dimension) ==> self.kind == Kind::Busy(BusyKind::Overloaded(dimension)),
        out is None ==> !(self.kind matches Kind::Busy(busy) && busy is Overloaded),
    ))]
    pub fn overload(&self) -> Option<Overload> { self.kind.overload() }
}
