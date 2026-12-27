//! Decide which evidence in an authenticated gRPC status speaks for the request.
//! An unread source blocks a definite answer. A closed key still removes resend authority.

use prost::Message as _;
use rtdb_wire::{error::v1 as error_wire, error_codec::ERROR_HEADER};
use tonic::Status;

use crate::v1::tables as data_wire;
use super::verdict::{Exchange, reports_fork_state, error_reports_fork_state, key_is_closed};
use step::{ErrorView, ReplyView, Route};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
#[cfg(test)]
mod tests;

/// Whether the operation could have had an effect before the status arrived.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Operation {
    Read,
    MayHaveApplied,
}

/// Only RTDB chooses the source of a decision. A detail can still carry a routing
/// hint when the status leaves the effect unknown.
pub struct Evidence {
    operation: Operation,
    route: Route,
    error: Option<error_wire::Error>,
    reply: Option<data_wire::Refusal>,
}

/// The data needed to interpret an admitted detail in the caller's own domain.
/// Metadata supplements an authorization refusal that dropped its root version.
pub struct Detail {
    pub reply: data_wire::Refusal,
    pub root: Option<error_wire::Error>,
}

/// The effect and reason admitted together. Only Body and Metadata carry
/// refusals to lower. An unresolved effect is never a definite refusal.
pub enum Decision {
    Body(Detail),
    Metadata { kind: error_wire::ErrorKind, error: error_wire::Error },
    RetryUnverifiable(Option<u64>),
    RetryAnotherPlace,
    KeyExpired,
    Unavailable,
    KeyMissing,
    ForkEnded,
    UndoneDetailMissing { different: bool },
    UnsettledMetadata(error_wire::Error),
    UnsettledDetail(data_wire::Refusal),
    Unanswered,
}

pub fn admit(status: &Status, operation: Operation) -> Evidence {
    let error = ingress_error(status);
    let reply = match super::decode_refusal(status) {
        Ok(reply) => reply,
        Err(_) => {
            let route = step::unread_detail(error.as_ref().is_some_and(key_is_closed));
            return Evidence { operation, route, error, reply: None };
        }
    };
    let route = select_route(status, operation == Operation::Read, error.as_ref(), reply.as_ref());
    Evidence { operation, route, error, reply }
}

impl Evidence {
    /// A routing or credential hint alone establishes no effect.
    pub fn into_hint(self) -> Option<Detail> {
        Some(Detail { reply: self.reply?, root: self.error })
    }

    pub fn retired_cut(&self) -> bool {
        self.error.as_ref().is_some_and(|e| e.kind == error_wire::ErrorKind::RetainedFloorViolated as i32)
    }

    /// The caller supplies one independently observed fact. A feed grant covers
    /// only an open detail, never a conflicting metadata effect or a lost source.
    pub fn projection(&self, exchange: Exchange) -> Option<Detail> {
        let granted = match exchange {
            Exchange::GrantedFeed => true,
            Exchange::OnlySend | Exchange::Create => false,
        };
        if !step::projects_exchange(
            self.operation == Operation::Read, granted, self.route, self.error.as_ref().is_some_and(key_is_closed),
        ) {
            return None;
        }
        let reply = exchange.projection(self.reply.as_ref()?)?;
        Some(Detail { reply, root: self.error.clone() })
    }

    pub fn decision(self) -> Decision {
        match (self.route, self.error, self.reply) {
            (Route::RetryUnverifiable, error, reply) => retry_decision(error, reply),
            (Route::Unavailable, _, _) => Decision::Unavailable,
            (Route::KeyMissing, _, _) => Decision::KeyMissing,
            (Route::PreExchange, Some(error), _) => admit_metadata(error),
            (Route::ReplyEffect, _, Some(reply)) => detail_effect(reply),
            (Route::UndoneDetailMissing, _, reply) => Decision::UndoneDetailMissing { different: reply.is_some() },
            (route @ (Route::Body | Route::BodyOrRoot), error, Some(reply)) =>
                Decision::Body(Detail { reply, root: step::body_root(route, error) }),
            (Route::Unanswered, _, _) | (Route::PreExchange, None, _)
            | (Route::ReplyEffect | Route::Body | Route::BodyOrRoot, _, None) => Decision::Unanswered,
        }
    }
}

fn retry_decision(error: Option<error_wire::Error>, reply: Option<data_wire::Refusal>) -> Decision {
    use data_wire::Reason;
    let metadata = error.filter(|e| e.key_state() == error_wire::KeyState::Unverifiable);
    let body = match reply.and_then(|reply| reply.reason()) {
        Some(Reason::RetryUnverifiable(decision)) => Some(decision.position),
        _ => None,
    };
    Decision::RetryUnverifiable(step::receipt_position(metadata.map(|e| e.receipt_position), body))
}

fn detail_effect(reply: data_wire::Refusal) -> Decision {
    use data_wire::Reason;
    match &reply.reason() {
        Some(Reason::RetryAnotherPlace(_)) => Decision::RetryAnotherPlace,
        Some(Reason::KeyExpired(_) | Reason::RetryHistoryLost(_)) => Decision::KeyExpired,
        _ => Decision::UnsettledDetail(reply),
    }
}

/// Admit an already decoded metadata error, including a root fallback supplied
/// with a detail. Closed keys and terminal forks precede ordinary effect admission.
pub fn admit_metadata(error: error_wire::Error) -> Decision {
    use error_wire::ErrorKind as Kind;
    let Ok(kind) = Kind::try_from(error.kind) else { return Decision::Unanswered };
    match step::key_failure(error.key_state() == error_wire::KeyState::Unverifiable, error.key_state() == error_wire::KeyState::OtherAnchor, key_is_closed(&error)) {
        step::KeyFailure::Unverifiable => return Decision::RetryUnverifiable(error.receipt_position),
        step::KeyFailure::Elsewhere => return Decision::RetryAnotherPlace,
        step::KeyFailure::Expired => return Decision::KeyExpired,
        step::KeyFailure::Inspect => {},
    }
    admitted_effect(kind, error)
}

fn admitted_effect(kind: error_wire::ErrorKind, error: error_wire::Error) -> Decision {
    use error_wire::{ErrorKind as Kind, OutcomeEffect as Effect};
    let Ok(effect) = Effect::try_from(error_effect(&error)) else { return Decision::Unanswered };
    let unresolved = matches!(kind, Kind::Unspecified | Kind::UnknownOutcome);
    match step::metadata_effect(
        effect == Effect::NotApplied, false, error_reports_fork_state(&error), unresolved,
    ) {
        step::Effect::Ended => Decision::ForkEnded,
        step::Effect::Unknown => Decision::UnsettledMetadata(error),
        step::Effect::Admit => Decision::Metadata { kind, error },
    }
}

fn select_route(
    status: &Status, read: bool, error: Option<&error_wire::Error>, reply: Option<&data_wire::Refusal>,
) -> Route {
    use data_wire::Reason;
    let reason = reply.and_then(|r| r.reason());
    let closed = matches!(reason, Some(Reason::KeyExpired(_) | Reason::RetryHistoryLost(_) | Reason::RetryAnotherPlace(_)));
    let deadline = status.code() == tonic::Code::DeadlineExceeded;
    // Expiry removes resend authority even in a malformed multi-status.
    match step::priority(error.is_some_and(key_is_closed), closed, read, deadline) {
        step::Priority::Metadata => Route::PreExchange,
        step::Priority::Detail => Route::ReplyEffect,
        step::Priority::Unanswered => Route::Unanswered,
        step::Priority::Inspect => step::inspected_route(
            status.metadata().get_all_bin(ERROR_HEADER).iter().count(),
            !status.details().is_empty(), error.map(error_view), reply.map(reply_view), read,
        ),
    }
}

fn error_view(error: &error_wire::Error) -> ErrorView {
    use error_wire::{ErrorKind as Kind, OutcomeEffect as Effect};

    ErrorView {
        decides_fork: error_reports_fork_state(error),
        retry_unverifiable: error.key_state() == error_wire::KeyState::Unverifiable,
        not_applied: error_effect(error) == Effect::NotApplied as i32,
        may_have_applied: error_effect(error) == Effect::MayHaveApplied as i32,
        unavailable: error.kind == Kind::Unavailable as i32,
        key_missing: false,
        cut_undone: false,
        cut_retired: error.kind == Kind::RetainedFloorViolated as i32,
        metadata_only: error.feature.is_some(),
        names_root_version: error.root_version.is_some(),
    }
}

fn reply_view(reply: &data_wire::Refusal) -> ReplyView {
    use data_wire::Reason;

    let reason = reply.reason();
    ReplyView {
        decides_fork: reason.as_ref().is_some_and(reports_fork_state),
        retry_unverifiable: matches!(&reason, Some(Reason::RetryUnverifiable(_))),
        not_applied: reply.effect == data_wire::refusal::Effect::NotApplied as i32,
        unavailable: matches!(&reason, Some(Reason::Unavailable(_))),
        key_missing: matches!(&reason, Some(Reason::KeyMissing(_))),
        undone: matches!(&reason, Some(Reason::Undone(_))),
        cut_retired: matches!(&reason, Some(Reason::CutRetired(_))),
    }
}

fn ingress_error(status: &Status) -> Option<error_wire::Error> {
    let mut first = None;
    for value in status.metadata().get_all_bin(ERROR_HEADER).iter() {
        let Ok(bytes) = value.to_bytes() else { continue };
        // An unread condition cannot disappear while decoding the apparent effect.
        if crate::evidence::retired_wire::check_reply_fields::<error_wire::Error>(&bytes).is_err() {
            continue;
        }
        let Ok(error) = error_wire::Error::decode(bytes.as_ref()) else { continue };
        let closed = key_is_closed(&error);
        match step::select_header(first, error, closed) {
            step::Header::Closed(value) => return Some(value),
            step::Header::Keep(value) => first = Some(value),
        }
    }
    first
}

fn error_effect(error: &error_wire::Error) -> i32 {
    error.diagnostics.as_ref().map_or(error_wire::OutcomeEffect::Unspecified as i32, |diagnostics| diagnostics.effect)
}
