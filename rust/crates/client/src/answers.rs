//! What the replies of `rtdb.v1.tables` say, and what is made of one that cannot be read.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answers_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answers_w40_step;

use bytes::Bytes;
use prost::Message;
use rtdb_adapter_api::{
    v1::tables::{self as proto, Reason},
    status,
    typed::{self, SealedSectionCursor, table_versions},
};
use rtdb_client_api::{Answered, Applied, Ask, Continuation, Decision, JoinRequest, JoinedPage, ReadAt, ReadPage, ReadRequest, Rebuild, SubmitError};
use rtdb_typed_model::{changes::LastRestore, recorded_answer::AnswerObservation, submit::{Evidence, Head, Refusal}};
use {rtdb_storage_encoding::coord::{DatabaseId, LogCut, LogId, TimedCut, Version}, rtdb_value::{error::{Anomaly, ConflictKind, FaultKind, IncorrectKind, Kind, OutcomeEffect, UnavailableKind}, timestamp::Timestamp}, rtdb_domain::table_versions::{ObservedVersions, VersionExpectation}};
use tonic::Status;

use crate::evidence::HandleEvidence;

use answers_step::{self as step, Asked, Fate, Ruling, Said};
use answers_w40_step::Versions;

/// A reply that breaks the contract. It settles nothing, whatever it says.
pub(crate) fn malformed() -> Anomaly {
    Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), "The reply of the server cannot be read").with_prior_use_unknown()
}

fn unreadable(_: Status) -> Anomaly { malformed() }

/// Reads the status that ended a call. Only a server that says so has applied nothing.
pub(crate) fn failed(ended: Status) -> Anomaly {
    if let Some(anomaly) = rtdb_wire::grpc::decode_status_anomaly(&ended) { return logical(anomaly); }
    match status::decode_refusal(&ended) {
        Ok(Some(refusal)) => rejection(&refusal),
        Ok(None) => undetailed(&ended),
        Err(_) => malformed(),
    }
}

/// A retired physical scope can coexist with a live database.
pub(crate) fn rejection(refusal: &proto::Refusal) -> Anomaly {
    let error = status::refused(refusal);
    let scoped = matches!(&refusal.reason(), Some(Reason::Gone(gone)) if gone.current_scope.is_some());
    logical_refusal(error, scoped)
}

pub(crate) fn logical(error: Anomaly) -> Anomaly {
    logical_refusal(error, false)
}

/// A change of seat says nothing about history or the outcome of a submitted key.
fn logical_refusal(error: Anomaly, scoped_retirement: bool) -> Anomaly {
    use answers_w40_step::Writer;
    use rtdb_value::error::{BusyKind, Overload, RouteRefusal, public};
    let writer = match &error.kind {
        Kind::Conflict(ConflictKind::Fenced) => Writer::Fenced,
        Kind::Route(RouteRefusal::Moved { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter
            | RouteRefusal::NotSeat | RouteRefusal::NotHere { .. }) => Writer::Redirected,
        Kind::Route(RouteRefusal::Gone) => Writer::Gone { held: error.held_scope().is_some() },
        Kind::Busy(BusyKind::Overloaded(Overload::AwakeState | Overload::WakesInFlight)) => Writer::WakePressure,
        _ => Writer::Other,
    };
    if answers_w40_step::retry_writer(
        writer, scoped_retirement, error.has_detail(public::WRITER_EPOCH_STALE),
        error.has_detail(public::PARK_UNSETTLED), error.busy_code() == Some(public::PARK_UNSETTLED.name()),
    ) {
        return retryable(error);
    }
    error.without_writer_scope()
}

fn retryable(error: Anomaly) -> Anomaly {
    let mut busy = Anomaly::from_code(Kind::Busy(rtdb_value::error::BusyKind::Busy).code(), "The database is temporarily busy");
    if let Some(after) = error.retry_after() { busy = busy.with_retry_after(after); }
    error.then(busy)
}

/// A status that says no more than its code and its message. A server of RTDB gives its reason for a missing thing, a
/// conflict or an interruption, so a bare one comes from what lies between and settles nothing: the caller may ask again.
fn undetailed(ended: &Status) -> Anomaly {
    let told = rtdb_wire::grpc::foreign_anomaly(ended);
    let told = match told.kind {
        Kind::NotFound(_) | Kind::Conflict(_) | Kind::Interrupted(_) | Kind::Route(_) =>
            Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), ended.message()),
        Kind::Incorrect(_) | Kind::Unsupported(_) | Kind::Forbidden(_) | Kind::Busy(_) | Kind::Unavailable(_) | Kind::Fault(_) => told,
    };
    told.with_prior_use_unknown()
}

/// A call that got no answer in the time that it has.
pub(crate) fn unanswered() -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The server did not answer in time").with_prior_use_unknown()
}

/// Only an empty head opening may report a witnessed time.
pub(crate) fn witnessed(id: DatabaseId, page: &proto::ReadPage) -> Result<Timestamp, Anomaly> {
    typed::read_admission::Page::admit(id, typed::ReadAt::Head, std::iter::empty(), false, true, page).map_err(unreadable)?;
    page.witnessed_lo_micros.map(Timestamp).ok_or_else(|| {
        Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "No keeper round witnessed the time of the call")
    })
}

pub(crate) fn from_database(id: DatabaseId, told: &Bytes) -> Result<(), Anomaly> {
    if told.as_ref() == id.0.as_slice() { Ok(()) } else { Err(malformed()) }
}

pub(crate) fn cut(id: DatabaseId, cut: &proto::Cut) -> Result<TimedCut, Anomaly> {
    from_database(id, &cut.database_id)?;
    typed::table_versions::cut_from_wire(cut).map_err(unreadable)
}

pub(crate) fn invalid(message: &str) -> Anomaly { Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message) }

pub(crate) fn query(ask: &Ask) -> Result<proto::Query, Anomaly> {
    if ask.query.section_after.is_some() { return Err(invalid("A continuation stands beside its query")); }
    let after = ask.after.as_ref().map(|after| {
        let cursor = proto::SectionCursor::decode(after.as_bytes()).map_err(|_| invalid("The continuation is not one of this database"))?;
        SealedSectionCursor::from_wire(&cursor).map_err(|_| invalid("The continuation is not one of this database"))
    }).transpose()?;
    // Nothing is sent for a query that has no form on the wire, so nothing was applied.
    typed::query_to_wire(&ask.query, after.as_ref()).map_err(|status| invalid(status.message()))
}

/// The versions that a page observed for what the read expected of them. A page can leave them out only if none was checked.
fn observed_versions(expected: Option<&VersionExpectation>, told: Option<&proto::TableVersions>) -> Result<Option<ObservedVersions>, Anomaly> {
    match answers_w40_step::versions(expected, expected.is_some_and(VersionExpectation::checks), told) {
        Versions::Unasked => Ok(None),
        Versions::Compare(expected, told) => {
            let observed = table_versions::observed_from_wire(expected, told).map_err(unreadable)?;
            // A page answers only where every checked version is the expected one.
            let changed = expected.changes(&observed).ok_or_else(malformed)?;
            if !answers_w40_step::is_unchanged(changed.catalog, changed.erasure, changed.tables.len()) { return Err(malformed()); }
            Ok(Some(observed))
        }
        Versions::Broken => Err(malformed()),
    }
}

/// The refusal of a read. One for its versions says which differ, in the form of `VersionMismatch::of_anomaly`.
pub(crate) fn unread(expected: Option<&VersionExpectation>, refusal: &proto::Refusal) -> Anomaly {
    let Some(Reason::VersionMismatch(told)) = &refusal.reason() else { return rejection(refusal) };
    match table_versions::version_mismatch_from_wire(told) {
        Ok(told) if expected == Some(&told.expected) => told.mismatch.into_anomaly(),
        Ok(_) | Err(_) => malformed(),
    }
}

/// What a read asked for, for the rule that compares it with the cut of its page.
fn asked_at(at: ReadAt) -> Asked {
    match at {
        ReadAt::Head => Asked::Head,
        ReadAt::Exact(version) => Asked::Exact(version.0),
        ReadAt::AtLeast(version) => Asked::AtLeast(version.0),
    }
}

/// The selector of a read as the wire has it.
pub(crate) fn selector(at: ReadAt) -> typed::ReadAt {
    match at {
        ReadAt::Head => typed::ReadAt::Head,
        ReadAt::Exact(version) => typed::ReadAt::Exact(version.0),
        ReadAt::AtLeast(version) => typed::ReadAt::AtLeast(version.0),
    }
}

/// The rows of a join, once the page answers exactly this request at a cut that it may have.
pub(crate) fn joined(
    id: DatabaseId, asked: &JoinRequest, evidence: Option<&HandleEvidence>, page: &proto::ReadPage,
) -> Result<JoinedPage, Anomaly> {
    if !step::is_whole(page.complete, page.answers.len(), 0) || !page.work.is_empty() { return Err(malformed()); }
    let versions = observed_versions(asked.expect_versions.as_ref(), page.versions.as_ref())?;
    let cut = typed::read_admission::Page::admit(id, selector(asked.at), std::iter::empty(), false, true, page).map_err(unreadable)?.cut();
    if !step::fits(asked_at(asked.at), cut.basis.version().0) { return Err(malformed()); }
    let answer = typed::join_answer(&asked.join, page.join.as_ref().ok_or_else(malformed)?).map_err(unreadable)?;
    let verified = evidence.map(|evidence| evidence.page(id, page)).transpose()?;
    Ok(JoinedPage { cut: cut.into(), versions, verified, answer })
}

/// No result escapes until every slot answers the request at this cut.
pub(crate) fn page(
    id: DatabaseId, asked: &ReadRequest, sent: &rtdb_adapter_api::v1::QueryRequest, evidence: Option<&HandleEvidence>, page: &proto::ReadPage,
) -> Result<ReadPage, Anomaly> {
    if page.join.is_some() || !step::is_whole(page.complete, page.answers.len(), asked.asks.len()) || !page.work.is_empty() || sent.queries.len() != asked.asks.len() {
        return Err(malformed());
    }
    let versions = observed_versions(asked.expect_versions.as_ref(), page.versions.as_ref())?;
    let admitted = typed::read_admission::Page::admit(
        id, selector(asked.at), asked.asks.iter().map(|ask| &ask.query.predicate.table),
        asked.record, !asked.record, page,
    ).map_err(unreadable)?;
    let cut = admitted.cut();
    if !step::fits(asked_at(asked.at), cut.basis.version().0) { return Err(malformed()); }
    let verified = evidence.map(|evidence| evidence.page(id, page)).transpose()?;
    let answers = asked.asks.iter().zip(&sent.queries).zip(&page.answers).map(|((ask, query), wire)| {
        let after = query.section_after.as_ref().map(SealedSectionCursor::from_wire).transpose().map_err(unreadable)?;
        let slot = admitted.answer(&ask.query, after.as_ref(), wire).map_err(unreadable)?;
        let def = slot.definition();
        let decoded = slot.decode().map_err(unreadable)?;
        let observation = step::observed(asked.record, decoded.recorded_answer).map(|sealed| AnswerObservation {
            sealed: sealed.to_vec(), recipe: decoded.answer_recipe.to_vec(),
        });
        let carried = |cursor: SealedSectionCursor| Ok::<_, Anomaly>(Continuation::from_bytes(cursor.to_wire().encode_to_vec()));
        Ok(Answered { def: def.clone(), answer: decoded.answer.carry(carried, |_| ())?, observation })
    }).collect::<Result<_, Anomaly>>()?;
    Ok(ReadPage { cut: cut.into(), versions, verified, answers })
}

/// Reads the last reply to a submission. Everything that cannot be read leaves its outcome unknown.
pub(crate) fn decision(id: DatabaseId, reply: &rtdb_adapter_api::v1::Receipt) -> Result<Decision, SubmitError> {
    use rtdb_adapter_api::v1::receipt::Outcome;
    let unknown = SubmitError::Unknown;
    from_database(id, &reply.database_id).map_err(unknown)?;
    match reply.outcome.as_ref().ok_or_else(|| unknown(malformed()))? {
        Outcome::Applied(applied) => applied_at(id, applied, false),
        Outcome::ErasedLate(late) => applied_at(id, late.applied.as_ref().ok_or_else(|| unknown(malformed()))?, true),
        Outcome::Validated(validated) => validated_at(id, validated).map_err(unknown),
        Outcome::Refusal(refusal) => refused(refusal),
        Outcome::Then(_) | Outcome::Otherwise(_) | Outcome::Refused(_) | Outcome::HistoryPin(_) => Err(unknown(malformed())),
        Outcome::AnswerErased(_) => Err(SubmitError::Forgotten(Anomaly::from_code(
            Kind::Conflict(ConflictKind::RetryHistoryLost).code(), "The submission was applied, and its answer was erased",
        ))),
    }
}

fn applied_at(id: DatabaseId, wire: &proto::Applied, late: bool) -> Result<Decision, SubmitError> {
    let evidence = wire.cut.as_ref().ok_or_else(malformed).and_then(|at| cut(id, at))
        .and_then(|_| typed::outcome::applied(id, wire).map_err(unreadable)).map_err(SubmitError::Unknown)?;
    Ok(match Decision::of(Ok(evidence))? {
        Decision::Applied(applied) => Decision::Applied(Applied { late, ..applied }),
        other => other,
    })
}

fn validated_at(id: DatabaseId, wire: &proto::Validated) -> Result<Decision, Anomaly> {
    let named = wire.cut.as_ref().ok_or_else(malformed)?;
    from_database(id, &named.database_id)?;
    let through = Version(named.position.ok_or_else(malformed)?);
    Ok(Decision::Validated {
        head: Head { cut: LogCut { log: LogId::of(id), through }, time: named.time_micros.map(Timestamp) },
    })
}

fn refused(refusal: &proto::Refusal) -> Result<Decision, SubmitError> {
    let unreadable = || SubmitError::Unknown(malformed());
    let reason = &refusal.reason().ok_or_else(|| SubmitError::Unknown(rejection(refusal)))?;
    let judged = typed::submit_refusal_from_wire(reason).map_err(|_| unreadable())?;
    match step::ruling(judged, refusal.recorded_cut.is_some()) {
        Ruling::Recorded(judged) => Decision::of(Ok(Evidence::Refused(judged))),
        Ruling::Unrecorded(judged) => unrecorded(judged, refusal),
        Ruling::Unreadable => Err(unreadable()),
        Ruling::Unjudged => Err(unjudged(rejection(refusal))),
    }
}

/// A refusal that says nothing of the submission itself.
fn unjudged(anomaly: Anomaly) -> SubmitError {
    let lost = matches!(anomaly.kind, Kind::Conflict(ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace));
    match step::fate(lost, anomaly.effect() == OutcomeEffect::MayHaveApplied) {
        Fate::Forgotten => SubmitError::Forgotten(anomaly),
        Fate::Unknown => SubmitError::Unknown(anomaly),
        Fate::NotApplied => SubmitError::NotApplied(anomaly),
    }
}

/// A refusal of this send. If the server doubts the key, only a refusal that speaks of the key itself settles anything.
fn unrecorded(judged: Refusal, refusal: &proto::Refusal) -> Result<Decision, SubmitError> {
    let told = Decision::of(Err(judged));
    let doubted = refusal.effect() != proto::refusal::Effect::NotApplied;
    if step::stands(said(&told), doubted) { told } else { Err(SubmitError::Unknown(rejection(refusal))) }
}

fn said(told: &Result<Decision, SubmitError>) -> Said {
    match told {
        Ok(decision) => Said::Decided { of_key: decision.settles_the_key() },
        Err(SubmitError::Forgotten(_)) => Said::Forgotten,
        Err(SubmitError::NotApplied(_) | SubmitError::Unknown(_)) => Said::Failed,
    }
}

/// How a feed ends at a cursor that no page follows. `None` for any other refusal.
pub(crate) fn expired(id: DatabaseId, refusal: &proto::Refusal) -> Result<Option<Rebuild>, Anomaly> {
    use proto::refusal::cursor_expired::{End, Restores};
    let Some(Reason::CursorExpired(expired)) = &refusal.reason() else { return Ok(None) };
    let (End::Retired(at) | End::Cut(at) | End::Reread(at) | End::Anew(at)) = expired.end.as_ref().ok_or_else(malformed)?;
    from_database(id, &at.database_id)?;
    let last_restore = match expired.restores.as_ref().ok_or_else(malformed)? {
        Restores::NoRestore(_) => None,
        Restores::LastRestore(restored) => Some(restore(restored)?),
    };
    Ok(Some(Rebuild { at_least: Some(Version(at.position.ok_or_else(malformed)?)), last_restore }))
}

pub(crate) fn restore(restored: &proto::ChangesRestored) -> Result<LastRestore, Anomaly> {
    Ok(LastRestore {
        cap: Version(restored.cap.ok_or_else(malformed)?), at: Version(restored.at.ok_or_else(malformed)?),
        cap_time: restored.cap_time_micros.map(Timestamp),
    })
}

#[cfg(test)]
mod tests {
    use rtdb_adapter_api::v1::receipt::Outcome;
    use proto::{RefusalEffect, refusal};
    use rtdb_typed_model::submit::WindowSide;
    use rtdb_value::error::{BusyKind, ForbiddenKind, UnsupportedKind};

    use super::*;

    const ID: DatabaseId = DatabaseId([7; 16]);

    #[test]
    fn a_witnessed_interval_must_be_ordered() {
        let mut page = proto::ReadPage { cut: Some(at(1)), complete: true, witnessed_hi_micros: Some(5), ..Default::default() };
        assert!(witnessed(ID, &page).is_err());
        page.witnessed_lo_micros = Some(6);
        assert!(witnessed(ID, &page).is_err());
        page.witnessed_lo_micros = Some(5);
        assert_eq!(witnessed(ID, &page).unwrap(), Timestamp(5));
    }

    fn at(position: u64) -> proto::Cut {
        proto::Cut { database_id: ID.0.to_vec().into(), position: Some(position), time_micros: Some(9) }
    }

    fn receive(reply: rtdb_adapter_api::v1::Receipt) -> Result<Decision, SubmitError> {
        let request = rtdb_adapter_api::v1::TransactRequest {
            database_id: ID.0.to_vec().into(), within: Some(proto::HistoryWindow::between(None, Some(0))), ..Default::default()
        };
        let exchange = typed::submit_stream::Exchange::new(&request, None).unwrap();
        let terminal = exchange.receipt(reply, |_, _| {})
            .map_err(|_| SubmitError::Unknown(malformed()))?;
        decision(ID, &terminal.into_reply())
    }

    fn told(outcome: Outcome) -> Result<Decision, SubmitError> {
        let recorded = matches!(&outcome, Outcome::Refusal(detail) if detail.recorded_cut.is_some());
        let refusal_evidence = recorded.then(|| proto::RecordedRefusalEvidence {
            sealed: Some(Default::default()), frame: Some(Default::default()),
            decision: Some(proto::DecisionEvidence { salt: vec![6; 32].into() }), ..Default::default()
        });
        receive(rtdb_adapter_api::v1::Receipt {
            database_id: ID.0.to_vec().into(), outcome: Some(outcome), refusal_evidence, ..Default::default()
        })
    }

    fn late() -> Reason { Reason::OutsideWindow(refusal::OutsideWindow { side: refusal::outside_window::Side::Late.into() }) }

    #[test]
    fn a_refusal_is_recorded_only_if_it_names_its_cut() {
        let refusal = Refusal::OutsideWindow(WindowSide::Late);
        assert_eq!(
            told(Outcome::Refusal(proto::Refusal::recorded(at(4), late()))),
            Ok(Decision::Refused { refusal: refusal.clone().into(), recorded: true, receipt: None }),
        );
        let unrecorded = proto::Refusal::new(late(), RefusalEffect::NotApplied);
        assert_eq!(told(Outcome::Refusal(unrecorded)), Ok(Decision::Refused { refusal: refusal.into(), recorded: false, receipt: None }));
    }

    #[test]
    fn only_a_local_timed_late_decision_can_exclude_a_lost_submission() {
        let closed = |cut| told(Outcome::Refusal(proto::Refusal::recorded(cut, late())));
        for cut in [
            proto::Cut { database_id: vec![8; 16].into(), ..at(4) }, at(0),
            proto::Cut { position: None, ..at(4) }, proto::Cut { time_micros: None, ..at(4) },
            proto::Cut { time_micros: Some(-1), ..at(4) },
        ] {
            assert!(matches!(closed(cut), Err(SubmitError::Unknown(_))));
        }
        let mut uncertain = proto::Refusal::recorded(at(4), late());
        uncertain.mark_effect(refusal::Effect::MayHaveApplied);
        assert!(matches!(told(Outcome::Refusal(uncertain)), Err(SubmitError::Unknown(_))));
        let invalid = proto::Refusal::recorded(at(4), Reason::KeyConflict(proto::Empty {}));
        assert!(matches!(told(Outcome::Refusal(invalid)), Err(SubmitError::Unknown(_))));
    }

    #[test]
    fn a_doubted_refusal_leaves_the_outcome_unknown_unless_it_speaks_of_the_key() {
        let doubted = |reason| told(Outcome::Refusal(proto::Refusal::new(reason, RefusalEffect::MayHaveApplied)));
        assert!(matches!(doubted(late()), Err(SubmitError::Unknown(_))));
        assert!(matches!(doubted(Reason::Unavailable(proto::Empty {})), Err(SubmitError::Unknown(_))));
        assert!(matches!(doubted(Reason::KeyConflict(proto::Empty {})), Ok(Decision::Refused { refusal, .. }) if refusal.key_occupied()));
        assert!(matches!(doubted(Reason::KeyExpired(proto::Empty {})), Err(SubmitError::Forgotten(_))));
        assert!(matches!(doubted(Reason::RetryHistoryLost(proto::Empty {})), Err(SubmitError::Forgotten(_))));
    }

    #[test]
    fn a_reply_that_cannot_be_read_settles_nothing() {
        let foreign = rtdb_adapter_api::v1::Receipt {
            database_id: vec![8; 16].into(), outcome: Some(Outcome::Refusal(proto::Refusal::recorded(at(4), late()))), ..Default::default()
        };
        assert!(matches!(receive(foreign), Err(SubmitError::Unknown(_))));
        for outcome in [
            Outcome::Applied(proto::Applied::default()), Outcome::Validated(proto::Validated { cut: None }),
            Outcome::Refusal(proto::Refusal::default()), Outcome::ErasedLate(proto::ErasedLate::default()),
        ] {
            assert!(matches!(told(outcome), Err(SubmitError::Unknown(_))));
        }
    }

    fn expecting(catalog: Option<u64>, erasure: Option<u64>) -> VersionExpectation { VersionExpectation::new(catalog, erasure, vec![]).unwrap() }

    #[test]
    fn a_page_tells_exactly_the_versions_that_the_read_expected() {
        let told = |catalog, erasure| proto::TableVersions { catalog: Some(catalog), erasure, tables: vec![] };
        let observed = ObservedVersions { catalog: 3, erasure: None, tables: vec![] };
        assert_eq!(observed_versions(None, None), Ok(None));
        assert_eq!(observed_versions(Some(&expecting(Some(3), None)), Some(&told(3, None))), Ok(Some(observed)));
        assert!(observed_versions(None, Some(&told(3, None))).is_err(), "versions that nobody asked for");
        assert!(observed_versions(Some(&expecting(Some(3), None)), None).is_err(), "a checked version is told");
        assert!(observed_versions(Some(&expecting(Some(3), None)), Some(&told(4, None))).is_err(), "a page at another version");
        assert!(observed_versions(Some(&expecting(Some(3), Some(1))), Some(&told(3, None))).is_err(), "a checked version is observed");
        let watched = rtdb_domain::table_versions::TableExpectation {
            table: rtdb_value::id::TableRef::new("app", "grants"), version: None,
        };
        let watching = VersionExpectation::new(None, None, vec![watched]).unwrap();
        assert_eq!(observed_versions(Some(&watching), None), Ok(None));
    }

    #[test]
    fn a_version_that_moved_is_told_to_the_read_that_expected_it() {
        use rtdb_domain::table_versions::{VersionChange, VersionMismatch};
        let expected = expecting(Some(3), None);
        let mismatch = VersionMismatch {
            observed: ObservedVersions { catalog: 4, erasure: None, tables: vec![] },
            changed: VersionChange { catalog: true, erasure: false, tables: vec![] },
        };
        let told = table_versions::version_mismatch_to_wire(&expected, &mismatch, Some(at(4)), false).unwrap();
        let refusal = proto::Refusal::new(Reason::VersionMismatch(told), RefusalEffect::NotApplied);
        let anomaly = unread(Some(&expected), &refusal);
        assert_eq!(anomaly.effect(), OutcomeEffect::NotApplied);
        assert_eq!(VersionMismatch::of_anomaly(&anomaly), Some(mismatch));
        assert_eq!(VersionMismatch::of_anomaly(&unread(None, &refusal)), None);
    }

    #[test]
    fn a_page_answers_the_join_that_was_asked_and_no_other() {
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, model::{TableName, Value},
            query::{equijoin::Mode, join_chain::TupleColumn, join_read::{Join, JoinOn, JoinOutput, JoinQuery}},
        };
        let notes = Predicate {
            table: TableName::new("app", "notes").unwrap(), partition_in: [b"one".to_vec()].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: None,
        };
        let id = |relation| TupleColumn { relation, field: "_id".into() };
        let asked = JoinRequest::new(ReadAt::Exact(Version(4)), JoinQuery {
            base: notes.clone(),
            joins: vec![Join { relation: notes, mode: Mode::Inner, on: vec![JoinOn { left: id(0), right: "_id".into() }] }],
            output: JoinOutput::Rows(vec![id(1)]), order: vec![], skip: 0, limit: 1,
        });
        let row = proto::join_rows::Row { values: vec![typed::value_to_wire(&Value::Id(vec![1]))] };
        let page = proto::ReadPage {
            cut: Some(at(4)), complete: true,
            join: Some(proto::JoinRows { rows: vec![row.clone()], more: true }), ..Default::default()
        };
        let answered = joined(ID, &asked, None, &page).unwrap();
        assert_eq!((answered.cut.basis.version(), answered.cut.timestamp), (Version(4), Timestamp(9)));
        assert_eq!((answered.answer.rows, answered.answer.more), (vec![vec![Value::Id(vec![1])]], true));
        for wrong in [
            proto::ReadPage { join: None, ..page.clone() },
            proto::ReadPage { cut: Some(at(5)), ..page.clone() },
            proto::ReadPage { complete: false, ..page.clone() },
            proto::ReadPage { answers: vec![proto::Answer::default()], ..page.clone() },
            proto::ReadPage { join: Some(proto::JoinRows { rows: vec![row.clone(), row], more: false }), ..page.clone() },
            proto::ReadPage { join: Some(proto::JoinRows { rows: vec![proto::join_rows::Row::default()], more: false }), ..page.clone() },
        ] {
            assert_eq!(joined(ID, &asked, None, &wrong), Err(malformed()));
        }
        let request = ReadRequest { at: ReadAt::Exact(Version(4)), ..Default::default() };
        let sent = rtdb_adapter_api::v1::QueryRequest::default();
        assert_eq!(super::page(ID, &request, &sent, None, &page), Err(malformed()), "rows of a join answer no other read");
    }

    #[test]
    fn only_writer_wake_pressure_becomes_generic_busy() {
        use rtdb_value::error::Overload;
        for dimension in [Overload::AwakeState, Overload::WakesInFlight] {
            let error = logical(Anomaly::overloaded(dimension, "full"));
            assert!(matches!(error.kind, Kind::Busy(BusyKind::Busy)));
        }
        let connections = Anomaly::overloaded(Overload::Connections, "full");
        assert_eq!(logical(connections.clone()), connections);
    }

    #[test]
    fn writer_changes_are_retryable_and_preserve_uncertainty() {
        use rtdb_value::error::{HeldScope, public};
        for reason in [
            Reason::Fenced(rtdb_adapter_api::v1::tables::Fenced { epoch: Some(19) }),
            Reason::WriterEpochStale(Default::default()),
            Reason::Gone(refusal::Gone { current_scope: Some(Default::default()), ..Default::default() }),
            Reason::NotWriter(Default::default()),
            Reason::Busy(rtdb_adapter_api::v1::tables::Busy { code: public::PARK_UNSETTLED.name().into(), ..Default::default() }),
        ] {
            let error = rejection(&proto::Refusal::new(reason.clone(), RefusalEffect::NotApplied));
            assert!(crate::retry::may_repeat(&error));
            assert_eq!(error.effect(), OutcomeEffect::NotApplied);
            assert!(error.epoch_in_force().is_none());
            assert!(error.held_scope().is_none());
            assert_eq!(rejection(&proto::Refusal::new(reason, RefusalEffect::MayHaveApplied)).effect(), OutcomeEffect::MayHaveApplied);
        }
        let held = HeldScope { database: ID.0, writer_epoch: 19, pool: "pool".into(), cell: "cell".into() };
        let stopped = logical(Anomaly::suspended(&held, Some((8, None))));
        assert!(stopped.has_detail(public::SUSPENDED));
        assert_eq!(stopped.suspension_fence(), Some((8, None)));
        assert!(stopped.held_scope().is_none());
        assert_eq!(logical(Anomaly::ended()), Anomaly::ended());
    }

    #[test]
    fn a_status_without_details_does_not_say_that_nothing_was_applied() {
        assert_eq!(failed(Status::unavailable("reset")).effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(failed(status::invalid_request_status("no")).effect(), OutcomeEffect::NotApplied);
    }

    #[test]
    fn a_status_without_details_is_told_by_its_code() {
        use tonic::Code;
        for (code, kind) in [
            (Code::Unauthenticated, Kind::Forbidden(ForbiddenKind::AuthenticationFailed)),
            (Code::PermissionDenied, Kind::Forbidden(ForbiddenKind::PermissionDenied)),
            (Code::InvalidArgument, Kind::Incorrect(IncorrectKind::Invalid)),
            (Code::OutOfRange, Kind::Incorrect(IncorrectKind::Invalid)),
            (Code::Unimplemented, Kind::Unsupported(UnsupportedKind::Unsupported)),
            (Code::ResourceExhausted, Kind::Busy(BusyKind::ResourceExhausted)),
            (Code::Internal, Kind::Fault(FaultKind::Internal)),
            (Code::DataLoss, Kind::Fault(FaultKind::Internal)),
            (Code::Cancelled, Kind::Unavailable(UnavailableKind::Unavailable)),
            (Code::Unknown, Kind::Unavailable(UnavailableKind::Unavailable)),
            (Code::DeadlineExceeded, Kind::Unavailable(UnavailableKind::Unavailable)),
            (Code::NotFound, Kind::Unavailable(UnavailableKind::Unavailable)),
            (Code::AlreadyExists, Kind::Unavailable(UnavailableKind::Unavailable)),
            (Code::FailedPrecondition, Kind::Fault(FaultKind::Internal)),
            (Code::Aborted, Kind::Unavailable(UnavailableKind::Unavailable)),
            (Code::Unavailable, Kind::Unavailable(UnavailableKind::Unavailable)),
        ] {
            assert_eq!(failed(Status::new(code, "ended")).code, kind.code(), "{code:?}");
        }
    }

    #[test]
    fn an_expired_cursor_tells_from_where_to_read_again() {
        use refusal::cursor_expired::{End, Restores};
        let ended = |restores| proto::Refusal::new(
            Reason::CursorExpired(refusal::CursorExpired { end: Some(End::Retired(at(12))), restores }), RefusalEffect::NotApplied,
        );
        assert_eq!(
            expired(ID, &ended(Some(Restores::NoRestore(proto::Empty {})))),
            Ok(Some(Rebuild { at_least: Some(Version(12)), last_restore: None })),
        );
        assert!(expired(ID, &ended(None)).is_err());
        assert_eq!(expired(ID, &proto::Refusal::new(late(), RefusalEffect::NotApplied)), Ok(None));
    }
}
