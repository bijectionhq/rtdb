//! The checks of the data verbs (`rtdb.data.v1`): a submit's envelope and operations, a read's queries and pages, a
//! change feed's pages, a handoff's cut and an erase status's id, and the receipts they answer with.

use rtdb_adapter_api::{status::invalid_request_status, typed::append::{self, AppendEnvelopeError, AppendMode}};

use logkeeper_contract::Lsn;
use rtdb_history::writer_evidence::VerifiedSeal;
use tonic::Status;

use crate::data::decode::{self, DecodedChangesOpen, DecodedRaiseFloor};
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{coord::{DatabaseId, SpeculativeGeneration}, timestamp::Timestamp};
use crate::protocol::{
    RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};
use super::fields::*;

pub(crate) struct SubmitFrame {
    pub(crate) database: DatabaseId,
    pub(crate) basis: Option<SpeculativeGeneration>,
    pub(crate) within: Option<HistoryWindow>,
    pub(crate) append_bytes: Option<usize>,
}

/// Admit the frame and distinguish wire errors from the typed envelope refusal.
pub(crate) fn submit(request: &proto::SubmitRequest, wire_bytes: usize) -> Result<SubmitFrame, Status> {
    let database = decode::database(&request.database_id)?;
    retry_key(&request.retry_key)?;
    let basis = request.basis_generation.as_ref().map(rtdb_adapter_api::typed::speculative_generation).transpose()?;
    let within = request.within.as_ref().map(|window| {
        HistoryWindow::from_bounds(window.not_before_micros.map(Timestamp), window.before_micros.map(Timestamp))
            .map_err(|_| invalid_request_status("adapter history window requires not_before_micros < before_micros"))
    }).transpose()?.flatten();
    let append_bytes = match append::framing(request, wire_bytes, AppendMode::Submission) {
        Ok(usage) => Some(usage.bytes),
        Err(AppendEnvelopeError::EnvelopeExceeded) => None,
        Err(AppendEnvelopeError::Malformed(status)) => return Err(status),
    };
    Ok(SubmitFrame { database, basis, within, append_bytes })
}

/// An applied submit's reply: its cut, frame digest and time, and its seal. An Exact seal comes with the inclusion
/// proof of the submit's own frame, which opens under that seal at the frame's log position and whose header carries the
/// cut's version and time; a covering seal, or none, comes without one.
pub(crate) fn applied(
    applied: &proto::Applied,
    database: &[u8],
    verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
) -> Result<(), Status> {
    let cut = applied.cut.as_ref();
    outcome_cut(cut, database)?;
    for fence in &applied.fences {
        rtdb_adapter_api::typed::fences::state(fence).map_err(|_| internal("adapter applied fence state is invalid"))?;
    }
    let Some(cut) = cut.filter(|cut| applied.batch_digest.len() == 32 && cut.position > 0 && cut.time_micros.is_some()) else {
        return Err(internal(
            "adapter commit has invalid frame identity or time",
        ));
    };
    let exact = applied.sealed.as_ref().filter(|sealed| sealed.kind() == proto::SealKind::Exact);
    match (exact, applied.frame.as_ref()) {
        (Some(_), Some(_)) => {
            let database = database.try_into().map_err(|_| internal("adapter commit has an invalid database"))?;
            rtdb_adapter_api::evidence::certificate::exact_applied_frame(applied, database, verifier)
                .map(|_| ()).map_err(|_| internal("adapter frame proof does not open its cut under its Exact seal"))
        }
        (None, None) if applied.xact_opening.is_none() => sealed(applied.sealed.as_ref(), cut.position),
        _ => Err(internal(
            "an applied submit's frame proof comes exactly with its Exact seal",
        )),
    }
}

pub(crate) fn fence_noop(applied: &proto::Applied, database: &[u8]) -> Result<(), Status> {
    outcome_cut(applied.cut.as_ref(), database)?;
    for fence in &applied.fences {
        rtdb_adapter_api::typed::fences::state(fence).map_err(|_| internal("adapter applied fence state is invalid"))?;
    }
    if !applied.batch_digest.is_empty() || applied.sealed.is_some() || applied.frame.is_some()
        || applied.took_alternative || !applied.adds.is_empty() || !applied.condition_adds.is_empty()
        || !applied.row_deadlines.is_empty() || !applied.cancelled_deadlines.is_empty()
        || !applied.erasures.is_empty() || !applied.fit_denials.is_empty() || applied.escrow.is_some() || applied.xact_opening.is_some()
    {
        return Err(internal("a fence no-op must carry only the committed cut and fence values"));
    }
    Ok(())
}

pub(crate) fn recorded_refusal(cut: &proto::Cut, database: &[u8]) -> Result<(), Status> {
    outcome_cut(Some(cut), database)?;
    if cut.position == 0 || cut.time_micros.is_none() {
        return Err(internal(
            "adapter refusal is missing its recorded position or time",
        ));
    }
    Ok(())
}

pub(crate) fn handoff_cut(cut: Option<&proto::Cut>, database: &[u8]) -> Result<(), Status> {
    outcome_cut(cut, database)?;
    if !cut.is_some_and(valid_read_cut) {
        return Err(internal("invalid adapter handoff cut"));
    }
    Ok(())
}

pub(crate) fn read_page(page: &proto::ReadPage, query_count: usize, report_work: bool) -> Result<(), Status> {
    use proto::query_work::AccessPath;
    if page.answers.len() != query_count || page.answers.iter().any(|answer| answer.answer.is_none())
        || page.register_version == 0 || page.register_digest.len() != 32
        || page.work.len() != (if report_work { query_count } else { 0 })
        || page.work.iter().any(|work| work.access == 0 || AccessPath::try_from(work.access).is_err())
    {
        return Err(internal("invalid adapter read page"));
    }
    Ok(())
}

pub(crate) fn read_refusal(
    reason: &proto::refusal::Reason,
    database: Option<&[u8]>,
) -> Result<(), Status> {
    use proto::refusal::Reason;

    let invalid = || internal("invalid adapter read surviving cut");
    let cut = match reason {
        Reason::LogRegressed(event) => event.head.as_ref().ok_or_else(invalid)?,
        Reason::HistoryTruncated(cut) => cut,
        Reason::CutRetired(retired) => retired.cut.as_ref().ok_or_else(invalid)?,
        Reason::CutUnsealable(unsealable) => unsealable.cut.as_ref().ok_or_else(invalid)?,
        Reason::CertificateRequired(required) => required.cut.as_ref().ok_or_else(invalid)?,
        Reason::Undone(undone) => {
            let marker = undone.restored_marker.as_ref().ok_or_else(invalid)?;
            let cap = undone.cap.as_ref().ok_or_else(invalid)?;
            if !valid_read_cut(marker) || !valid_read_cut(cap)
                || marker.position == 0 || cap.position >= marker.position
                || cap.database_id != marker.database_id
                || marker.time_micros != cap.time_micros
                || database.is_some_and(|expected| expected != marker.database_id.as_ref())
            {
                return Err(invalid());
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    if !valid_read_cut(cut)
        || database.is_some_and(|expected| expected != cut.database_id.as_ref())
    {
        return Err(invalid());
    }
    Ok(())
}

/// A live feed's page after `after`: it begins at the feed's position, ends at or above it, carries the seal the open
/// asked for and no other, and its events name the interests live when it was read.
pub(crate) fn change_page<A>(
    page: &proto::RowChangePage, open: &DecodedChangesOpen, after: u64,
    after_event: Option<&proto::ChangeEventPosition>, interests: &InterestIndex<A>,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter changes page");
    let cut = page.through.as_ref().ok_or_else(invalid)?;
    let through = cut.position;
    if page.after != after
        || page.after_event.as_ref() != after_event
        || cut.database_id.as_ref() != open.database.0
        || through < page.after
        || open.through.is_some_and(|target| through > target)
        || (open.through == Some(through) && !page.certificate.as_ref().is_some_and(|proof| proof.version == through)
            && !page.owner_complete_through.as_ref().is_some_and(|owner| owner.version == through)
            && !(page.certificate.is_none() && page.frame.is_some()
                && page.frame_sealed.as_ref().or(page.sealed.as_ref()).is_some_and(|seal| seal.kind() == proto::SealKind::Exact)))
        || (open.limit_groups != 0 && page.groups.len() > open.limit_groups as usize)
        || ((page.sealed.is_some() || page.certificate.is_some() || page.frame.is_some() || page.frame_sealed.is_some()) && open.seal.is_none())
        || (page.placement_boundary && (page.certificate.is_none() || page.after.checked_add(1) != Some(through)))
    {
        return Err(invalid());
    }
    if let Some(limits) = open.event_limits {
        let (events, bytes) = page.groups.iter().fold((0usize, 0usize), |(events, bytes), group| {
            (events.saturating_add(group.events.len()), bytes.saturating_add(prost::encoding::message::encoded_len(3, group)))
        });
        if events > limits.event_limit() || bytes > limits.byte_limit() {
            return Err(invalid());
        }
    } else if page.after_event.is_some() || page.through_event.is_some() {
        return Err(invalid());
    }
    if open.owner_scope.is_some() {
        if !super::directory::owner_change_evidence(page, through, open.through)
            || page.placement_boundary && page.after_event.is_some()
            || through == page.after && (page.after_event.is_none() || page.through_event == page.after_event)
                && rtdb_adapter_api::evidence::certificate::idle_owner_page_time(page).is_none()
        {
            return Err(invalid());
        }
        return change_groups(page, interests, through, open.event_limits.is_some());
    }
    if page.owner_complete_through.is_some() { return Err(invalid()); }
    sealed(page.sealed.as_ref(), through)?;
    if let Some(kind) = open.seal.filter(|_| page.certificate.is_none() && through > 0) {
        seal_kind(page.sealed.as_ref(), kind)?;
    }
    change_groups(page, interests, through, open.event_limits.is_some())
}

/// A raise's answer: it goes no higher than it asked, a clamp lies below the ask and is where it went, and the floor in
/// force is the database's.
pub(crate) fn raised_floor(request: DecodedRaiseFloor, raised: &proto::RaisedFloor) -> Result<(), Status> {
    let answer = |valid: bool, message: &'static str| {
        valid.then_some(()).ok_or_else(|| internal_status(message, RefusalEffect::MayHaveApplied))
    };
    answer(raised.requested == request.floor.0, "a raise answered for a different request")?;
    answer(raised.raised_to <= raised.requested, "a raise went higher than it asked")?;
    match &raised.clamp {
        Some(clamp) => {
            answer(clamp.at < raised.requested && clamp.at == raised.raised_to, "a clamped raise did not go to its clamp")?;
            answer(clamp.holder != proto::FloorHolder::Unspecified as i32, "a clamp names no holder")?;
        }
        None => answer(raised.raised_to == raised.requested, "an unclamped raise did not go where it asked")?,
    }
    answer(raised.floor.as_ref().is_some_and(|floor| floor.database_id.as_ref() == request.database.0),
        "a raise did not name the database's floor in force")
}
