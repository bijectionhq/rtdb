//! The checks of the data verbs (`rtdb.data.v1`): a submit's envelope and operations, a read's queries and pages, a
//! change feed's pages, a handoff's cut and an erase status's id, and the receipts they answer with.

use rtdb_adapter_api::status::invalid_request_status;
use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use prost::Message;
use rtdb_index::read_token::READ_ENVELOPE_BYTES;
use rtdb_log::writer_seal::VerifiedSeal;
use tonic::Status;

use crate::data::decode::{self, DecodedChangesOpen, DecodedRaiseFloor};
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{coord::{DatabaseId, SpeculativeGeneration}, timestamp::Timestamp};
use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};
use super::fields::*;

pub(crate) fn permit(digest: &[u8]) -> Result<(), Status> {
    require(digest.len() == 32, "adapter permit digest must be 32 bytes")
}

pub(crate) fn row_deadline(edit: &proto::RowDeadlineEdit) -> Result<(), Status> {
    use proto::row_deadline_edit::Edit;
    use rtdb_history::row_deadline::{MAX_ROW_DEADLINE_KEY_BYTES, valid_time, valid_role};

    let address = edit.address.as_ref().ok_or_else(|| invalid_request_status("missing row deadline address"))?;
    table(address.table.as_ref())?;
    require(address.row_key.len() <= MAX_ROW_DEADLINE_KEY_BYTES && valid_role(&address.purpose), "invalid row deadline address")?;
    let event = |bytes: &[u8]| uuid::Uuid::from_slice(bytes).is_ok_and(|event| !event.is_nil());
    let valid = match edit.edit.as_ref() {
        Some(Edit::SetAtMicros(at)) => valid_time(*at),
        Some(Edit::Move(movement)) => valid_time(movement.at_micros) && event(&movement.event_id),
        Some(Edit::Cancel(cancel)) => event(&cancel.event_id),
        Some(Edit::SetAtCommitTimePlusMicros(_)) => true,
        Some(Edit::MoveAtCommit(movement)) => event(&movement.event_id),
        Some(Edit::SetMinimum(terms)) => terms.at_micros.is_some_and(valid_time) && terms.commit_time_plus_micros.is_some(),
        None => false,
    };
    require(valid, "invalid row deadline edit")
}

/// The guards, mutations and condition members a submission counts against the envelope: an asserting condition is a
/// guard, an add condition a mutation, and both arms count.
pub(crate) fn mutations(mutations: &[proto::Mutation], budget: &mut AppendBudget) -> Result<(), SubmitError> {
    use proto::mutation::Op;
    for mutation in mutations {
        match &mutation.op {
            Some(Op::Define(def)) => table(def.table.as_ref())?,
            Some(Op::PrepareIndex(stage)) => {
                table(stage.def.as_ref().and_then(|def| def.table.as_ref()))?;
                require(stage.expires_at_micros.is_some(), "missing stage lease expiry")?;
            }
            Some(Op::RequireUnique(condition)) => unique(condition)?,
            Some(Op::Observe(observation)) => {
                guard(observation, budget)?;
                continue;
            }
            Some(Op::DropTable(drop)) => {
                table(drop.table.as_ref())?;
                permit(&drop.permit_digest)?;
            }
            Some(Op::Put(put)) => table(put.table.as_ref())?,
            Some(Op::PutBound(bound)) => {
                table(bound.carrier.as_ref().and_then(|put| put.table.as_ref()))?;
                super::super::native::lower_binding_refs(&bound.bindings)?;
            }
            Some(Op::Delete(row)) => table(row.table.as_ref())?,
            Some(Op::Retract(retract)) => table(retract.row.as_ref().and_then(|row| row.table.as_ref()))?,
            Some(Op::Add(add)) => bounded_add(add)?,
            Some(Op::Erase(erase)) => {
                permit(&erase.permit_digest)?;
                require(!erase.units.is_empty() || !erase.generation_units.is_empty(), "an erase names at least one unit")?;
            }
            Some(Op::RaiseGenerationFloor(raise)) => {
                require(raise.protection.len() == 32 && raise.minimum_generation.is_some(), "invalid generation floor raise")?;
            }
            Some(Op::Floor(floor)) => {
                table(floor.table.as_ref())?;
                permit(&floor.permit_digest)?;
            }
            Some(Op::RowDeadline(edit)) => row_deadline(edit)?,
            Some(Op::Reaction(edit)) => {
                let _ = rtdb_adapter_api::typed::reaction_from_wire(edit)?;
            }
            Some(Op::RaiseFence(wire)) => { rtdb_adapter_api::typed::fences::raise(wire)?; }
            Some(Op::SealFenceRange(wire)) => { rtdb_adapter_api::typed::fences::seal(wire)?; }
            Some(Op::ConfirmFences(wire)) => { rtdb_adapter_api::typed::fences::confirm(wire)?; }
            Some(Op::SetGlobal(wire)) => { rtdb_adapter_api::typed::global_key(&wire.key)?; }
            Some(Op::LineageStamp(wire)) => { rtdb_adapter_api::typed::fences::stamp(wire)?; }
            Some(Op::EscrowTenure(wire)) => { rtdb_adapter_api::typed::escrow::escrow_movement_from_wire(wire)?; }
            None => return Err(invalid_request_status("missing adapter mutation").into()),
        }
        budget.operation(mutation)?;
    }
    Ok(())
}

fn bounded_add(add: &proto::BoundedAdd) -> Result<(), Status> {
    use rtdb_typed::model::{MAX_KEY_BYTES, MAX_ROW_UNITS};
    table(add.table.as_ref())?;
    require(add.min <= add.max, "adapter counter bounds are reversed")?;
    require(
        add.units_on_create.len() <= MAX_ROW_UNITS
            && add.units_on_create.iter().all(|unit| !unit.is_empty() && unit.len() <= MAX_KEY_BYTES),
        "invalid adapter counter creation units",
    )
}

pub(crate) fn guard(guard: &proto::Guard, budget: &mut AppendBudget) -> Result<(), SubmitError> {
    use proto::guard::Guard;
    let predicate = match &guard.guard {
        Some(Guard::Unchanged(unchanged)) => unchanged.predicate.as_ref(),
        Some(Guard::Absent(predicate)) => Some(predicate),
        Some(Guard::Answer(_)) if matches!(budget.0, ConditionSource::Submission) => {
            return budget.operation_bytes(guard.encoded_len().saturating_sub(answer_recipe_bytes(guard)));
        }
        Some(Guard::Witnessed(_) | Guard::Answer(_)) => return budget.operation(guard),
        None => None,
    };
    table(predicate.ok_or_else(|| invalid_request_status("missing adapter guard predicate"))?.table.as_ref())?;
    // Predicate guards draw from the whole append envelope, including when staged.
    Ok(())
}

#[derive(Debug)]
pub(crate) enum SubmitError {
    Malformed(Status),
    EnvelopeExceeded,
}

impl From<Status> for SubmitError {
    fn from(error: Status) -> Self {
        Self::Malformed(error)
    }
}

pub(crate) struct AppendBudget(ConditionSource);

impl AppendBudget {
    fn operation(&mut self, message: &impl Message) -> Result<(), SubmitError> {
        self.operation_bytes(message.encoded_len())
    }

    fn operation_bytes(&self, bytes: usize) -> Result<(), SubmitError> {
        if bytes > APPEND_ENVELOPE.max_bytes_per_operation as usize {
            return Err(SubmitError::EnvelopeExceeded);
        }
        Ok(())
    }
}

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
    let append_bytes = match submit_envelope(request, wire_bytes) {
        Ok(bytes) => Some(bytes),
        Err(SubmitError::EnvelopeExceeded) => None,
        Err(SubmitError::Malformed(status)) => return Err(status),
    };
    Ok(SubmitFrame { database, basis, within, append_bytes })
}

pub(crate) fn submit_envelope(request: &proto::SubmitRequest, wire_bytes: usize) -> Result<usize, SubmitError> {
    transaction_envelope(request, wire_bytes, ConditionSource::Submission)
}

pub(crate) fn publication_part_envelope(request: &proto::SubmitRequest, wire_bytes: usize) -> Result<usize, SubmitError> {
    transaction_envelope(request, wire_bytes, ConditionSource::Manifest)
}

fn unique(condition: &proto::UniqueCondition) -> Result<(), Status> {
    table(condition.table.as_ref())?;
    require(!condition.index.is_empty() && !condition.values.is_empty(), "a unique condition must name an index tuple")?;
    require(!condition.place.is_empty() && condition.place.len() <= rtdb_typed::model::MAX_KEY_BYTES,
        "a unique condition must name a bounded logical place")
}

#[derive(Clone, Copy)]
enum ConditionSource {
    Submission,
    Manifest,
}

fn answer_recipe_bytes(guard: &proto::Guard) -> usize {
    if matches!(&guard.guard, Some(proto::guard::Guard::Answer(_))) {
        guard.answer_recipe.len()
    } else {
        0
    }
}

fn arm_observations(request: &proto::SubmitRequest) -> impl Iterator<Item = &proto::Guard> {
    let on_false = request.alternative.as_ref().into_iter().flat_map(|alt| &alt.on_false);
    request.mutations.iter().chain(on_false).filter_map(|mutation| match &mutation.op {
        Some(proto::mutation::Op::Observe(guard)) => Some(guard),
        _ => None,
    })
}

/// Submit funds answer recipe bytes under the read envelope and all framing under the append envelope.
pub(crate) fn submit_append_bytes(request: &proto::SubmitRequest, wire_bytes: usize) -> Result<usize, SubmitError> {
    let condition_guards = match request.alternative.as_ref().and_then(|alternative| alternative.condition.as_ref()) {
        Some(proto::alternative::Condition::Guards(group)) => group.guards.as_slice(),
        _ => &[],
    };
    let recipe_bytes = request.guards.iter().chain(condition_guards).chain(arm_observations(request)).fold(0usize, |bytes, guard| {
        bytes.saturating_add(answer_recipe_bytes(guard))
    });
    if recipe_bytes > READ_ENVELOPE_BYTES {
        return Err(SubmitError::EnvelopeExceeded);
    }
    Ok(wire_bytes.max(request.encoded_len()).saturating_sub(recipe_bytes))
}

fn transaction_envelope(request: &proto::SubmitRequest, wire_bytes: usize, source: ConditionSource) -> Result<usize, SubmitError> {
    use proto::alternative::Condition;

    let alternative = request.alternative.as_ref();
    let (condition_guards, condition_mutations) = match alternative.and_then(|alt| alt.condition.as_ref()) {
        Some(Condition::Guards(group)) => (group.guards.len(), 0),
        Some(Condition::Adds(group)) => (0, group.adds.len()),
        Some(Condition::RequireUnique(_)) => (0, 1),
        Some(Condition::RequireUniqueAll(group)) => (0, group.tuples.len()),
        Some(Condition::FitsBound(fit)) => (0, fit.additional_bounds.len().saturating_add(1)),
        None => (0, 0),
    };
    let observed = arm_observations(request).count();
    let guard_count = request.guards.len().saturating_add(condition_guards).saturating_add(observed)
        .saturating_add(request.fence_claims.len()).saturating_add(request.expect_global.len());
    let mutation_count = request.mutations.len()
        .saturating_add(condition_mutations)
        .saturating_add(alternative.map_or(0, |alt| alt.on_false.len()))
        .saturating_sub(observed);
    if guard_count > APPEND_ENVELOPE.max_guards as usize
        || mutation_count > APPEND_ENVELOPE.max_mutations as usize
    {
        return Err(SubmitError::EnvelopeExceeded);
    }
    let append_bytes = match source {
        ConditionSource::Submission => submit_append_bytes(request, wire_bytes)?,
        ConditionSource::Manifest => wire_bytes.max(request.encoded_len()),
    };
    if append_bytes > APPEND_ENVELOPE.max_bytes as usize {
        return Err(SubmitError::EnvelopeExceeded);
    }
    let mut tables = BTreeSet::new();
    for rows in &request.rows {
        table(rows.table.as_ref())?;
        let named = rows.table.as_ref().map(|table| (&table.schema, &table.name));
        require(tables.insert(named), "adapter rows name one table once")?;
    }
    let mut budget = AppendBudget(source);
    for expectation in &request.expect_global { budget.operation(expectation)?; }
    rtdb_adapter_api::typed::fences::claims(&request.fence_claims)?;
    if let Some(expected) = &request.expected_incarnation {
        rtdb_adapter_api::typed::fences::incarnation(expected)?;
    }
    for claim in &request.fence_claims {
        budget.operation(claim)?;
    }
    for predicate in &request.guards {
        guard(predicate, &mut budget)?;
    }
    mutations(&request.mutations, &mut budget)?;
    if let Some(alternative) = alternative {
        match &alternative.condition {
            Some(Condition::Guards(group)) => {
                require(!group.guards.is_empty(), "adapter assertion group must be nonempty")?;
                for predicate in &group.guards { guard(predicate, &mut budget)?; }
            }
            Some(Condition::Adds(group)) => {
                require(!group.adds.is_empty(), "adapter counter group must be nonempty")?;
                let mut cells = BTreeSet::new();
                for add in &group.adds {
                    bounded_add(add)?;
                    require(add.overflow() == proto::Overflow::Refuse, "a condition add refuses overflow")?;
                    let named = add.table.as_ref().map(|table| (&table.schema, &table.name));
                    require(cells.insert((named, &add.place, &add.id, &add.column)), "adapter counter group contains a duplicate cell")?;
                    budget.operation(add)?;
                }
            }
            Some(Condition::RequireUnique(condition)) => {
                unique(condition)?;
                budget.operation(condition)?;
            }
            Some(Condition::RequireUniqueAll(group)) => {
                require(!group.tuples.is_empty(), "a uniqueness group must be nonempty")?;
                for condition in &group.tuples {
                    unique(condition)?;
                    budget.operation(condition)?;
                }
            }
            Some(Condition::FitsBound(condition)) => {
                table(condition.table.as_ref())?;
                require(!condition.index.is_empty(), "a fit condition must name a bounded index")?;
                budget.operation(condition)?;
                for group in &condition.additional_bounds {
                    table(group.table.as_ref())?;
                    require(!group.index.is_empty(), "a fit condition must name a bounded index")?;
                }
            }
            None if matches!(source, ConditionSource::Manifest) && !alternative.on_false.is_empty() => {}
            None => return Err(invalid_request_status("missing adapter alternative condition").into()),
        }
        mutations(&alternative.on_false, &mut budget)?;
    }
    Ok(append_bytes)
}

/// An applied submit's reply: its cut, frame digest and time, and its seal. An Exact seal comes with the inclusion
/// proof of the submit's own frame, which opens under that seal at the frame's log position and whose header carries the
/// cut's version and time; a covering seal, or none, comes without one.
pub(crate) fn applied(
    applied: &proto::Applied,
    database: &[u8],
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
            rtdb_adapter_api::evidence::certificate::exact_applied_frame(applied, database)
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
