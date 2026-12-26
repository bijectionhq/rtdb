//! Checks on data replies (`rtdb.data.v1`), including submit receipts, read and change feed pages, and handoff cuts.

use logkeeper_contract::Lsn;
use rtdb_history::writer_evidence::VerifiedSeal;
use tonic::Status;

use crate::protocol::decode::data::{DecodedChangesOpen, DecodedRaiseFloor};
use crate::protocol::{
    RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};
use crate::protocol::fields::*;
use crate::protocol::read_step::PageCut;
use super::answer_step::{FenceExtras, erased_evidence, fence_only, outcome_position};
use super::change_step::{FeedTerms, PageClaim, moves_on, page_fits, within_limits};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reply_step;

/// An applied submit's reply: its cut, frame digest and time, and the proof of its own frame. The frame opens under the
/// reply's Exact seal at its log position, its header carries the cut's version and time, and the reply opens the
/// decision the header signs. A reply without any of them is a fault, never a weaker answer.
pub(crate) fn applied(
    applied: &proto::Applied,
    database: &[u8],
) -> Result<(), Status> {
    let cut = applied.cut.as_ref();
    outcome_cut(cut, database)?;
    for fence in &applied.fences {
        rtdb_adapter_api::typed::fences::state(fence).map_err(|_| internal("adapter applied fence state is invalid"))?;
    }
    if !reply_step::names_frame(
        applied.batch_digest.len(), cut.is_some_and(|cut| outcome_position(cut.position, cut.time_micros.is_some(), true)),
    ) {
        return Err(internal(
            "adapter commit has invalid frame identity or time",
        ));
    }
    let database = database.try_into().map_err(|_| internal("adapter commit has an invalid database"))?;
    rtdb_adapter_api::evidence::certificate::exact_applied_frame(applied, database)
        .map_err(|_| internal("an applied reply carries its own frame's proof, opening its cut under an Exact seal"))?;
    if !reply_step::decision_opens(applied.decision.as_ref().map(|decision| decision.salt.len())) {
        return Err(internal("an applied reply carries the opening of its signed decision"));
    }
    Ok(())
}

pub(crate) fn fence_noop(applied: &proto::Applied, database: &[u8]) -> Result<(), Status> {
    let proto::Applied {
        cut, fences, batch_digest, sealed, frame, decision, commit, write_admission, replayed, took_alternative,
        adds, condition_adds, row_deadlines, cancelled_deadlines, erasures, fit_denials,
    } = applied;
    outcome_cut(cut.as_ref(), database)?;
    for fence in fences {
        rtdb_adapter_api::typed::fences::state(fence).map_err(|_| internal("adapter applied fence state is invalid"))?;
    }
    if !fence_only(FenceExtras {
        digest: batch_digest.len(), sealed: sealed.is_some(), frame: frame.is_some(),
        decision: decision.is_some(), commit: commit.is_some(), admission: write_admission.is_some(),
        replayed: *replayed, alternative: *took_alternative,
        adds: adds.len(), condition_adds: condition_adds.len(), deadlines: row_deadlines.len(),
        cancelled: cancelled_deadlines.len(), erasures: erasures.len(), denials: fit_denials.len(),
    }) {
        return Err(internal("a fence no-op must carry only the committed cut and fence values"));
    }
    Ok(())
}

/// An erased answer names its position, and carries its frame, that frame's seal and the time they sign, or none of them.
pub(crate) fn answer_erased(answer: &proto::AnswerErased, database: &[u8]) -> Result<(), Status> {
    outcome_cut(answer.cut.as_ref(), database)?;
    if !answer.cut.as_ref().is_some_and(|cut| erased_evidence(
        cut.position, cut.time_micros.is_some(), answer.frame.is_some(), answer.sealed.is_some(), answer.commit.is_some(),
    )) {
        return Err(internal("an erased answer carries its position and all or none of its frame's proof"));
    }
    Ok(())
}

pub(crate) fn erased_late(late: &proto::ErasedLate, database: &[u8]) -> Result<(), Status> {
    let erased = late.applied.as_ref().filter(|applied| reply_step::names_erasures(applied.erasures.len()))
        .ok_or_else(|| internal("a late erase carries its applied decision and names its erasures"))?;
    applied(erased, database)
}

pub(crate) fn recorded_refusal(cut: &proto::Cut, database: &[u8]) -> Result<(), Status> {
    outcome_cut(Some(cut), database)?;
    if !outcome_position(cut.position, cut.time_micros.is_some(), true) {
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
    use reply_step::AnswerWork;

    let invalid = || internal("invalid adapter read page");
    if !reply_step::page_is_whole(
        query_count, page.answers.len(), page.register_version, page.register_digest.len(), report_work, page.work.len(),
    ) {
        return Err(invalid());
    }
    for (index, answer) in page.answers.iter().enumerate() {
        let described = answer.answer.as_ref().map(|value| matches!(value, proto::answer::Answer::Described(_)));
        match reply_step::answer_work(described, report_work, page.work.get(index)) {
            AnswerWork::Unreported => {}
            AnswerWork::Check(work, expect_plan) => {
                let _ = rtdb_adapter_api::typed::work::validate_wire_read_query_work(work, expect_plan).map_err(|_| invalid())?;
            }
            AnswerWork::Invalid => return Err(invalid()),
        }
    }
    if let Some(bounds) = &page.clock_bounds {
        rtdb_adapter_api::evidence::clock_bounds::decode_bounds(bounds).map_err(|_| invalid())?;
    }
    Ok(())
}

/// What a page says of its cut.
pub(crate) fn page_cut(page: &proto::ReadPage) -> Result<PageCut, Status> {
    let cut = page.cut.as_ref().and_then(|cut| cut.told().ok()).ok_or_else(|| internal("adapter read is missing its cut"))?;
    let speculative = page.speculative.as_ref().map(rtdb_adapter_api::typed::SpeculativeReadHeader::try_from).transpose()
        .map_err(|_| internal("invalid speculative read header"))?;
    Ok(PageCut { position: cut.position, speculative: speculative.map(|header| header.position), proven: page.evidence.is_some() })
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
        Reason::CutUnsealable(unsealable) => {
            let cut = unsealable.cut.as_ref().ok_or_else(invalid)?;
            if !reply_step::within_inheritance(cut.position, unsealable.inherited_through) { return Err(invalid()); }
            cut
        }
        Reason::CertificateRequired(required) => required.cut.as_ref().ok_or_else(invalid)?,
        Reason::EpochMismatch(mismatch) => match mismatch.cut.as_ref() {
            Some(cut) => cut,
            None => return Ok(()),
        },
        Reason::Undone(undone) => {
            let marker = undone.restored_marker.as_ref().ok_or_else(invalid)?;
            let cap = undone.cap.as_ref().ok_or_else(invalid)?;
            let endpoint = |cut: &proto::Cut| reply_step::Endpoint {
                valid: valid_read_cut(cut), position: cut.position, time: cut.time_micros,
            };
            if !reply_step::undo_fits(
                endpoint(marker), endpoint(cap), database.map(|expected| expected == marker.database_id.as_ref()),
                cap.database_id == marker.database_id,
            ) {
                return Err(invalid());
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    if !reply_step::is_of_database(valid_read_cut(cut), database.map(|expected| expected == cut.database_id.as_ref())) {
        return Err(invalid());
    }
    Ok(())
}

/// A live feed's page after `after`: it begins at the feed's position, ends at or above it, carries the Exact
/// evidence the open asked for and no other, and its events name the interests live when it was read.
pub(crate) fn change_page<A>(
    page: &proto::RowChangePage, open: &DecodedChangesOpen, after: u64,
    after_event: Option<&proto::ChangeEventPosition>, interests: &InterestIndex<A>,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter changes page");
    let cut = page.through.as_ref().ok_or_else(invalid)?;
    let through = cut.told().map_err(|_| invalid())?.position;
    if page.after != after
        || page.after_event.as_ref() != after_event
        || cut.database_id.as_ref() != open.database.0
        || !page_fits(
            FeedTerms { after, end: open.through, groups: open.limit_groups as usize, evidence: open.cut_evidence },
            PageClaim {
                through,
                certificate: page.certificate.as_ref().map(|proof| proof.version),
                owner: page.owner_complete_through.as_ref().map(|owner| owner.version),
                inherited: page.inherited.is_some(),
                framed: page.frame.is_some(),
                sealed: page.sealed.is_some(),
                exact: page.sealed.as_ref().is_some_and(|seal| seal.kind() == proto::SealKind::Exact),
                groups: page.groups.len(),
            },
        )
    {
        return Err(invalid());
    }
    if !reply_step::may_name_events(open.event_limits.is_some(), page.after_event.is_some(), page.through_event.is_some()) {
        return Err(invalid());
    }
    if open.owner_scope.is_some() {
        if !super::directory::owner_change_evidence(page, through, open.through)
            || !moves_on(after, through, page.after_event.is_some(), page.through_event == page.after_event)
        {
            return Err(invalid());
        }
    } else {
        if page.owner_complete_through.is_some() { return Err(invalid()); }
        if page.inherited.is_some() {
            rtdb_adapter_api::evidence::certificate::verify_inherited_page(page, open.database.0, after).map_err(|_| invalid())?;
        } else {
            sealed_at(page.sealed.as_ref(), page.frame.as_ref(), cut)?;
        }
        if reply_step::needs_exact_seal(page.inherited.is_some(), open.cut_evidence, page.certificate.is_some(), through) {
            seal_kind(page.sealed.as_ref(), proto::SealKind::Exact)?;
        }
    }
    let deliveries = change_groups(page, interests, through, open.event_limits.is_some())?;
    if let Some(limits) = open.event_limits {
        let bytes = rtdb_adapter_api::typed::changes::encoded_fields_len(&page.groups, &page.rows);
        if !within_limits(deliveries, limits.event_limit(), bytes, limits.byte_limit()) {
            return Err(invalid());
        }
    }
    Ok(())
}

/// A raise's answer: it goes no higher than it asked, a clamp lies below the ask and is where it went, and the floor in
/// force is the database's.
pub(crate) fn raised_floor(request: DecodedRaiseFloor, raised: &proto::RaisedFloor) -> Result<(), Status> {
    rtdb_adapter_api::evidence::floors::admit_raise(&request.database.0, request.floor.0, raised)
        .map(|_| ()).map_err(|_| internal_status("invalid adapter raised floor", RefusalEffect::MayHaveApplied))
}
