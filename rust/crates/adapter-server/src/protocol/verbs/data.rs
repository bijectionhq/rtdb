//! The checks of the data verbs (`rtdb.data.v1`): a submit's envelope and operations, a read's queries and pages, a
//! change feed's open and pages, a handoff's cut and an erase status's id, and the receipts they answer with.

use rtdb_adapter_api::status::invalid_request_status;
use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use prost::Message;
use rtdb_log::writer_seal::VerifiedSeal;
use tonic::Status;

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
    use rtdb_value::row_deadline::{valid_time, valid_role};

    let address = edit.address.as_ref().ok_or_else(|| invalid_request_status("missing row deadline address"))?;
    table(address.table.as_ref())?;
    require(address.row_key.len() <= 4096 && valid_role(&address.purpose), "invalid row deadline address")?;
    let event = |bytes: &[u8]| uuid::Uuid::from_slice(bytes).is_ok_and(|event| !event.is_nil());
    let valid = match edit.edit.as_ref() {
        Some(Edit::SetAtMicros(at)) => valid_time(*at),
        Some(Edit::Move(movement)) => valid_time(movement.at_micros) && event(&movement.event_id),
        Some(Edit::Cancel(cancel)) => event(&cancel.event_id),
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
            Some(Op::DropTable(drop)) => {
                table(drop.table.as_ref())?;
                permit(&drop.permit_digest)?;
            }
            Some(Op::Put(put)) => table(put.table.as_ref())?,
            Some(Op::Delete(row)) => table(row.table.as_ref())?,
            Some(Op::Retract(retract)) => table(retract.row.as_ref().and_then(|row| row.table.as_ref()))?,
            Some(Op::Add(add)) => bounded_add(add)?,
            Some(Op::Erase(erase)) => {
                permit(&erase.permit_digest)?;
                require(!erase.units.is_empty(), "an erase names at least one unit")?;
            }
            Some(Op::Floor(floor)) => {
                table(floor.table.as_ref())?;
                permit(&floor.permit_digest)?;
            }
            Some(Op::RowDeadline(edit)) => row_deadline(edit)?,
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
        Some(Guard::Witnessed(_) | Guard::Answer(_)) => return budget.operation(guard),
        None => None,
    };
    table(predicate.ok_or_else(|| invalid_request_status("missing adapter guard predicate"))?.table.as_ref())?;
    budget.operation(guard)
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

pub(crate) struct AppendBudget;

impl AppendBudget {
    fn operation(&mut self, message: &impl Message) -> Result<(), SubmitError> {
        if message.encoded_len() > APPEND_ENVELOPE.max_bytes_per_operation as usize {
            return Err(SubmitError::EnvelopeExceeded);
        }
        Ok(())
    }
}

/// The structure of a typed submission and its envelope. What its rows, definitions and predicates mean is checked
/// as they are lowered, and against the tables' definitions when the batch is judged.
pub(crate) fn submit(request: &proto::SubmitRequest, wire_bytes: usize) -> Result<(), SubmitError> {
    use proto::alternative::Condition;

    database(&request.database_id)?;
    retry_key(&request.retry_key)?;
    if let Some(window) = &request.within {
        if let (Some(not_before), Some(before)) = (window.not_before_micros, window.before_micros) {
            require(
                not_before < before,
                "adapter history window requires not_before_micros < before_micros",
            )?;
        }
    }
    let alternative = request.alternative.as_ref();
    let (condition_guards, condition_mutations) = match alternative.and_then(|alt| alt.condition.as_ref()) {
        Some(Condition::Guards(group)) => (group.guards.len(), 0),
        Some(Condition::Adds(group)) => (0, group.adds.len()),
        None => (0, 0),
    };
    let guard_count = request.guards.len().saturating_add(condition_guards);
    let mutation_count = request.mutations.len()
        .saturating_add(condition_mutations)
        .saturating_add(alternative.map_or(0, |alt| alt.on_false.len()));
    if guard_count > APPEND_ENVELOPE.max_guards as usize
        || mutation_count > APPEND_ENVELOPE.max_mutations as usize
        || wire_bytes.max(request.encoded_len()) > APPEND_ENVELOPE.max_bytes as usize
    {
        return Err(SubmitError::EnvelopeExceeded);
    }
    let mut tables = BTreeSet::new();
    for rows in &request.rows {
        table(rows.table.as_ref())?;
        let named = rows.table.as_ref().map(|table| (&table.schema, &table.name));
        require(tables.insert(named), "adapter rows name one table once")?;
    }
    let mut budget = AppendBudget;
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
            None => return Err(invalid_request_status("missing adapter alternative condition").into()),
        }
        mutations(&alternative.on_false, &mut budget)?;
    }
    Ok(())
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
    let Some(cut) = cut.filter(|cut| applied.batch_digest.len() == 32 && cut.position > 0 && cut.time_micros.is_some()) else {
        return Err(internal(
            "adapter commit has invalid frame identity or time",
        ));
    };
    let exact = applied.sealed.as_ref().filter(|sealed| sealed.kind() == proto::SealKind::Exact);
    match (exact, applied.frame.as_ref()) {
        (Some(exact), Some(frame)) => applied_frame(frame, exact, cut),
        (None, None) => sealed(applied.sealed.as_ref(), cut.position),
        (Some(_), None) | (None, Some(_)) => Err(internal(
            "an applied submit's frame proof comes exactly with its Exact seal",
        )),
    }
}

/// `frame` opens under `exact` at its own log position, its batch's predecessor end plus one plus its batch index, and
/// its header is a committed frame at `cut`'s version and time.
fn applied_frame(frame: &proto::FrameEvidence, exact: &proto::SealEvidence, cut: &proto::Cut) -> Result<(), Status> {
    use crate::protocol::seal_evidence::{decode, verify_frame};
    use rtdb_log::frame_header::FrameHeader;

    let invalid = || internal("adapter frame proof does not open its cut under its Exact seal");
    let (_, seal) = decode(exact, None).map_err(|_| invalid())?;
    let seal = seal.ok_or_else(invalid)?;
    let at = seal.previous_last.0.checked_add(1).and_then(|first| first.checked_add(frame.batch_index))
        .map(logkeeper_contract::Lsn).ok_or_else(invalid)?;
    let header = verify_frame(frame, exact, at).map_err(|_| invalid())?;
    let FrameHeader::Continuing(header) = header else { return Err(invalid()) };
    let version = header.coordinates.version(at).map_err(|_| invalid())?;
    if version.0 != cut.position || header.system_time().map(|time| time.0) != cut.time_micros {
        return Err(invalid());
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

pub(crate) fn read(request: &proto::ReadRequest) -> Result<(), Status> {
    match &request.database_id {
        Some(bytes) => database(bytes)?,
        None => require(
            request.at.is_none() && request.min_cut.is_none(),
            "exact and min-cut adapter reads require a database id",
        )?,
    }
    require_limit(
        request.queries.len() <= rtdb_typed::model::MAX_QUERIES,
        proto::refusal::LimitKind::BatchSize,
        rtdb_typed::model::MAX_QUERIES as u64,
        "a read names at most 64 queries",
    )?;
    for query in &request.queries {
        table(query.predicate.as_ref().and_then(|predicate| predicate.table.as_ref()))?;
        require(query.shape.is_some(), "a query names its shape")?;
    }
    require(
        request.at.is_none() || request.min_cut.is_none(),
        "a read names an exact position or a min cut, not both",
    )?;
    require(
        request.at.is_some() || request.seal_evidence() == proto::SealKind::Covering || request.require_cut_evidence,
        "an exact adapter seal is asked for with the cut evidence",
    )
}

pub(crate) fn change_open(open: &proto::ChangesOpen) -> Result<(), Status> {
    database(&open.database_id)?;
    if let Some(after) = open.event_pages.as_ref().and_then(|options| options.after.as_ref()) {
        require(open.after != 0 && after.event_key.len() == 32, "invalid event cursor")?;
    }
    require(
        open.seal_evidence() == proto::SealKind::Covering || open.require_seal_evidence,
        "an exact adapter seal is asked for with the seal evidence",
    )
}

pub(crate) fn handoff(request: &proto::HandoffRequest) -> Result<(), Status> {
    database(&request.database_id)
}

pub(crate) fn handoff_cut(cut: Option<&proto::Cut>, database: &[u8]) -> Result<(), Status> {
    outcome_cut(cut, database)?;
    if !cut.is_some_and(valid_read_cut) {
        return Err(internal("invalid adapter handoff cut"));
    }
    Ok(())
}

pub(crate) fn read_page(page: &proto::ReadPage, query_count: usize) -> Result<(), Status> {
    if page.answers.len() != query_count || page.answers.iter().any(|answer| answer.answer.is_none())
        || page.register_version == 0 || page.register_digest.len() != 32
    {
        return Err(internal("invalid adapter read page"));
    }
    Ok(())
}

/// A read's estimate: on its first chunk exactly when asked for, and on a later chunk absent or unchanged.
pub(crate) fn read_preparation(
    preparation: Option<&proto::PhysicalReadEstimate>,
    first: Option<&proto::PhysicalReadEstimate>,
    requested: bool,
) -> Result<(), Status> {
    use proto::physical_read_estimate::{Compared, Estimate};

    let invalid = || internal("invalid adapter read preparation");
    let Some(preparation) = preparation else {
        return match first.is_some() || !requested {
            true => Ok(()),
            false => Err(invalid()),
        };
    };
    if !requested || first.is_some_and(|first| first != preparation) {
        return Err(invalid());
    }
    let work = |work: Option<&proto::PhysicalWork>| {
        work.is_some_and(|work| {
            [
                &work.blocks,
                &work.versions,
                &work.object_requests,
                &work.object_bytes,
                &work.local_bytes,
                &work.peer_bytes,
                &work.decoded_bytes,
                &work.retained_bytes,
            ]
            .into_iter()
            .all(|bound| bound.as_ref().is_some_and(|bound| bound.bound.is_some()))
        })
    };
    let valid = match &preparation.estimate {
        Some(Estimate::Unavailable(_)) => true,
        Some(Estimate::Compared(Compared { scan, ordered, memory_bytes, .. })) => {
            work(scan.as_ref()) && work(ordered.as_ref()) && *memory_bytes > 0
        }
        None => false,
    };
    if !valid {
        return Err(invalid());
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
    page: &proto::RowChangePage, open: &proto::ChangesOpen, after: u64,
    after_event: Option<&proto::ChangeEventPosition>, interests: &InterestIndex<A>,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter changes page");
    let cut = page.through.as_ref().ok_or_else(invalid)?;
    let through = cut.position;
    if page.after != after
        || page.after_event.as_ref() != after_event
        || cut.database_id != open.database_id
        || through < page.after
        || (open.limit_groups != 0 && page.groups.len() > open.limit_groups as usize)
        || (page.sealed.is_some() && !open.require_seal_evidence)
    {
        return Err(invalid());
    }
    if let Some(options) = &open.event_pages {
        use rtdb_typed::changes::ChangeLimits;
        let limits = ChangeLimits { groups: 0, events: options.limit_events, bytes: options.limit_bytes };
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
    if open.require_seal_evidence {
        seal_kind(page.sealed.as_ref(), open.seal_evidence())?;
    }
    change_groups(page, interests, through, open.event_pages.is_some())
}

pub(crate) fn raise_floor(request: &proto::RaiseFloorRequest) -> Result<(), Status> {
    database(&request.database_id)
}

/// A raise's answer: it goes no higher than it asked, a clamp lies below the ask and is where it went, and the floor in
/// force is the database's.
pub(crate) fn raised_floor(database_id: &[u8], raised: &proto::RaisedFloor) -> Result<(), Status> {
    let answer = |valid: bool, message: &'static str| {
        valid.then_some(()).ok_or_else(|| internal_status(message, RefusalEffect::MayHaveApplied))
    };
    answer(raised.raised_to <= raised.requested, "a raise went higher than it asked")?;
    match &raised.clamp {
        Some(clamp) => {
            answer(clamp.at < raised.requested && clamp.at == raised.raised_to, "a clamped raise did not go to its clamp")?;
            answer(clamp.holder != proto::FloorHolder::Unspecified as i32, "a clamp names no holder")?;
        }
        None => answer(raised.raised_to == raised.requested, "an unclamped raise did not go where it asked")?,
    }
    answer(raised.floor.as_ref().is_some_and(|floor| floor.database_id.as_ref() == database_id),
        "a raise did not name the database's floor in force")
}

pub(crate) fn erase_status(request: &proto::EraseStatusRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    require(request.erasure.len() == 16, "an erasure id is 16 bytes")
}
