//! Decide which evidence in an authenticated gRPC status speaks for the request.
//! An unread source blocks a definite answer. A closed key still removes resend authority.

use prost::Message as _;
use rtdb_wire::{error::v1 as error_wire, error_codec::ERROR_HEADER};
use tonic::Status;

use crate::data::v1 as data_wire;
use super::verdict::{Exchange, decides_the_fork, error_decides_the_fork, key_is_closed};
use step::{ErrorView, ReplyView, Route, status_route, whole_status};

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
    let reply = super::decode_refusal(status).ok().flatten();
    let route = select_route(status, operation == Operation::Read, error.as_ref(), reply.as_ref());
    Evidence { operation, route, error, reply }
}

impl Evidence {
    /// A routing or credential hint alone establishes no effect.
    pub fn into_hint(self) -> Option<Detail> {
        Some(Detail { reply: self.reply?, root: self.error })
    }

    pub fn retired_cut(&self) -> bool {
        self.error.as_ref().is_some_and(|e| e.kind == error_wire::ErrorKind::NotFoundCutRetired as i32)
    }

    pub fn predicate(&self) -> Option<&error_wire::Error> {
        self.error.as_ref().filter(|e| e.kind == error_wire::ErrorKind::IncorrectInvalidPredicate as i32)
    }

    /// The caller supplies one independently observed fact. A feed grant covers
    /// only an open detail, never a conflicting metadata effect or a lost source.
    pub fn projection(&self, exchange: Exchange) -> Option<Detail> {
        match (self.operation, exchange) {
            (Operation::Read, Exchange::GrantedFeed) if matches!(self.route, Route::ReplyEffect) => {},
            (Operation::MayHaveApplied, Exchange::OnlySend | Exchange::Create) => {},
            _ => return None,
        }
        let unresolved = matches!(self.route, Route::RetryUnverifiable | Route::Unanswered);
        if !step::may_settle(self.error.as_ref().is_some_and(key_is_closed), unresolved) {
            return None;
        }
        let reply = exchange.projection(self.reply.as_ref()?)?;
        Some(Detail { reply, root: self.error.clone() })
    }

    pub fn decision(self) -> Decision {
        use data_wire::refusal::Reason;
        let Self { route, error, reply, .. } = self;
        match route {
            Route::RetryUnverifiable => {
                let metadata = error.filter(|e| e.kind == error_wire::ErrorKind::ConflictRetryUnverifiable as i32);
                let body = match reply.and_then(|reply| reply.reason) {
                    Some(Reason::RetryUnverifiable(decision)) => Some(decision.position),
                    _ => None,
                };
                Decision::RetryUnverifiable(step::receipt_position(metadata.map(|e| e.receipt_position), body))
            }
            Route::Unavailable => Decision::Unavailable,
            Route::KeyMissing => Decision::KeyMissing,
            Route::PreExchange => error.map_or(Decision::Unanswered, admit_metadata),
            Route::ReplyEffect => match reply {
                Some(reply) => match &reply.reason {
                    Some(Reason::RetryAnotherPlace(_)) => Decision::RetryAnotherPlace,
                    Some(Reason::KeyExpired(_) | Reason::RetryHistoryLost(_)) => Decision::KeyExpired,
                    _ => Decision::UnsettledDetail(reply),
                },
                None => Decision::Unanswered,
            },
            Route::UndoneDetailMissing => Decision::UndoneDetailMissing { different: reply.is_some() },
            Route::Body | Route::BodyOrRoot => match reply {
                Some(reply) => Decision::Body(Detail {
                    reply, root: if matches!(route, Route::BodyOrRoot) { error } else { None },
                }),
                None => Decision::Unanswered,
            },
            Route::Unanswered => Decision::Unanswered,
        }
    }
}

/// Admit an already decoded metadata error, including a root fallback supplied
/// with a detail. Closed keys and terminal forks precede ordinary effect admission.
pub fn admit_metadata(error: error_wire::Error) -> Decision {
    use error_wire::{ErrorKind as Kind, OutcomeEffect as Effect};
    let Ok(kind) = Kind::try_from(error.kind) else { return Decision::Unanswered };
    match step::key_failure(kind == Kind::ConflictRetryUnverifiable, kind == Kind::ConflictRetryAnotherPlace, key_is_closed(&error)) {
        step::KeyFailure::Unverifiable => return Decision::RetryUnverifiable(error.receipt_position),
        step::KeyFailure::Elsewhere => return Decision::RetryAnotherPlace,
        step::KeyFailure::Expired => return Decision::KeyExpired,
        step::KeyFailure::Inspect => {},
    }
    let Ok(effect) = Effect::try_from(error_effect(&error)) else { return Decision::Unanswered };
    match step::effect(effect == Effect::NotApplied, kind == Kind::ConflictForkDiscardSelected, error_decides_the_fork(&error)) {
        step::Effect::Ended => Decision::ForkEnded,
        step::Effect::Unknown => Decision::UnsettledMetadata(error),
        step::Effect::Admit => match kind {
            Kind::Unspecified | Kind::UnavailableOutcomeUnknown | Kind::InterruptedEquivocated |
            Kind::InterruptedCompletionUnknown => Decision::UnsettledMetadata(error),
            _ => Decision::Metadata { kind, error },
        },
    }
}

fn select_route(
    status: &Status, read: bool, error: Option<&error_wire::Error>, reply: Option<&data_wire::Refusal>,
) -> Route {
    use data_wire::refusal::Reason;
    let reason = reply.and_then(|r| r.reason.as_ref());
    let closed = matches!(reason, Some(Reason::KeyExpired(_) | Reason::RetryHistoryLost(_) | Reason::RetryAnotherPlace(_)));
    let deadline = error.is_some_and(|e| e.kind == error_wire::ErrorKind::InterruptedDeadlineExceeded as i32);
    // Expiry removes resend authority even in a malformed multi-status.
    match step::priority(error.is_some_and(key_is_closed), closed, read, deadline) {
        step::Priority::Metadata => Route::PreExchange,
        step::Priority::Detail => Route::ReplyEffect,
        step::Priority::Unanswered => Route::Unanswered,
        step::Priority::Inspect => whole_route(status, read, error, reply),
    }
}

fn whole_route(
    status: &Status, read: bool, error: Option<&error_wire::Error>, reply: Option<&data_wire::Refusal>,
) -> Route {
    let metadata = status.metadata().get_all_bin(ERROR_HEADER).iter().count();
    if !whole_status(metadata, error.is_some(), !status.details().is_empty(), reply.is_some()) {
        return Route::Unanswered;
    }
    let body = reply.and_then(|reply| reply.reason.as_ref()).is_some_and(decides_the_fork);
    if step::fork_body(body, error.map(error_decides_the_fork)) {
        return Route::Body;
    }
    status_route(error.map(error_view), reply.map(reply_view), read)
}

fn error_view(error: &error_wire::Error) -> ErrorView {
    use error_wire::{ErrorKind as Kind, OutcomeEffect as Effect};

    ErrorView {
        retry_unverifiable: error.kind == Kind::ConflictRetryUnverifiable as i32,
        not_applied: error_effect(error) == Effect::NotApplied as i32,
        may_have_applied: error_effect(error) == Effect::MayHaveApplied as i32,
        unavailable: error.kind == Kind::Unavailable as i32,
        key_missing: error.kind == Kind::UnavailableKeyMissing as i32,
        cut_undone: error.kind == Kind::ConflictCutUndone as i32,
        cut_retired: error.kind == Kind::NotFoundCutRetired as i32,
        metadata_only: step::metadata_only(error.feature.is_some(),
            matches!(Kind::try_from(error.kind),
                Ok(Kind::RouteNotHere | Kind::ConflictShardLate | Kind::ConflictHoldGated
                    | Kind::ConflictPublicationMoved | Kind::IncorrectPublicationWrongDatabase | Kind::ConflictPublicationAbandoned
                    | Kind::ConflictStagedErased | Kind::ConflictStagedRestored
                    | Kind::UnsupportedBehindSchema | Kind::IncorrectMemberIpv4
                    | Kind::IncorrectClientAdmissionTagInvalid | Kind::IncorrectClientAdmissionTagTooLarge
                    | Kind::ConflictRetryBirthRebound | Kind::ForbiddenReactionAuthorityRevoked
                    | Kind::ForbiddenNoStableActor | Kind::ForbiddenConfigurationDrift | Kind::ForbiddenIdTaken
                    | Kind::BusyFenceCensusUnsettled | Kind::NotFoundFenceRebuildUnknown | Kind::ConflictFenceRebuildConflict
                    | Kind::ConflictReactionSourcesRetired
                    | Kind::IncorrectStaleWorkBoundLowered | Kind::NotFoundFounderUndeclared
                    | Kind::IncorrectFounderAuthorityIntegrity | Kind::IncorrectNotAFounder))),
        names_root_version: error.root_version.is_some(),
    }
}

fn reply_view(reply: &data_wire::Refusal) -> ReplyView {
    use data_wire::refusal::Reason;

    ReplyView {
        retry_unverifiable: matches!(&reply.reason, Some(Reason::RetryUnverifiable(_))),
        not_applied: reply.effect == data_wire::refusal::Effect::NotApplied as i32,
        unavailable: matches!(&reply.reason, Some(Reason::Unavailable(_))),
        key_missing: matches!(&reply.reason, Some(Reason::KeyMissing(_))),
        undone: matches!(&reply.reason, Some(Reason::Undone(_))),
        cut_retired: matches!(&reply.reason, Some(Reason::CutRetired(_))),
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
        // Expiry removes resend authority even in a malformed multi-status.
        if key_is_closed(&error) {
            return Some(error);
        }
        first.get_or_insert(error);
    }
    first
}

fn error_effect(error: &error_wire::Error) -> i32 {
    error.diagnostics.as_ref().map_or(error_wire::OutcomeEffect::Unspecified as i32, |diagnostics| diagnostics.effect)
}
