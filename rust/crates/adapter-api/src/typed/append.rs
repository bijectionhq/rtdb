//! Shared measurement of a Data submit and of one publication part, each against its own envelope.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use prost::Message;
use rtdb_budget::memory::MemoryBudget;
use rtdb_index::read_token::READ_ENVELOPE_BYTES;
use rtdb_typed::{
    erase::binding::{BindingIntent, BindingRef, BoundUnit},
    model::{MAX_KEY_BYTES, MAX_ROW_UNITS, TableName},
    submit::{SUBMIT_BATCH, SUBMIT_ENVELOPE, SubmitEnvelope, SubmitRecords},
};
use rtdb_value::error::Anomaly;
use rtdb_wire::status::Status;

use super::{rows::{SubmitBatch, SubmitRow}, submit_rows, submit_rows_columnar};
use crate::{carried::{binding_flags, BindingFlags}, data::v1 as proto, status::{field_refused, invalid_request_status}, told::field::present};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_step;

impl proto::PublishRequest {
    /// Compare the attached generation lease with the room reserved before
    /// any Stage left the client.
    pub fn lease_fits(&self, reserved: usize) -> bool {
        append_step::lease_fits(self.generation_lease.len(), reserved)
    }
}

impl proto::PublicationPart {
    /// The envelope measured by a sender and lowered at the owner. Never repair the stated condition count on receipt.
    pub fn into_append(
        self, database: String, database_id: Bytes, writer_epoch: Option<u64>, key: proto::RetryKey,
        incarnation: Option<Bytes>,
    ) -> proto::SubmitRequest {
        proto::SubmitRequest {
            database, database_id,
            bound: Some(proto::submit_request::Bound::of(writer_epoch)),
            incarnation: Some(proto::submit_request::Incarnation::of(incarnation)),
            retry_identity: Some(key),
            guards: self.guards, mutations: self.mutations, alternative: self.alternative,
            rows: self.rows, fence_claims: self.fence_claims, expect_global: self.expect_global,
            conditions: self.conditions, within: Some(proto::HistoryWindow::open()),
            ..Default::default()
        }
    }

    /// The part as the owner will measure it, with both choices explicitly stated.
    pub fn append_at(self, target: &proto::PublicationTarget) -> Result<proto::SubmitRequest, Status> {
        let epoch = proto::publication_target::Bound::told(target.bound.as_ref()).map_err(field_refused)?;
        let incarnation = proto::publication_target::Incarnation::told(target.incarnation.as_ref()).map_err(field_refused)?;
        let key = present("publication_target.publication_identity", target.publication_identity.clone()).map_err(field_refused)?;
        Ok(self.into_append(target.database.clone(), target.database_id.clone(), epoch.copied(), key, incarnation.cloned()))
    }
}

fn permit(digest: &[u8]) -> Result<(), Status> {
    require(append_step::permit_digest(digest.len()), "adapter permit digest must be 32 bytes")
}

fn row_deadline(edit: &proto::RowDeadlineEdit) -> Result<(), Status> {
    use rtdb_history::row_deadline::{MAX_ROW_DEADLINE_KEY_BYTES, valid_role};

    let address = edit
        .address
        .as_ref()
        .ok_or_else(|| invalid_request_status("missing row deadline address"))?;
    table(address.table.as_ref())?;
    require(
        append_step::deadline_address(address.row_key.len(), MAX_ROW_DEADLINE_KEY_BYTES, valid_role(&address.purpose)),
        "invalid row deadline address",
    )?;
    let valid = match edit.edit.as_ref() {
        Some(edit) => valid_edit(edit)?,
        None => false,
    };
    require(valid, "invalid row deadline edit")
}

fn valid_edit(edit: &proto::row_deadline_edit::Edit) -> Result<bool, Status> {
    use proto::row_deadline_edit::Edit;
    use rtdb_history::row_deadline::valid_time;

    Ok(match edit {
        Edit::SetAtMicros(at) => valid_time(*at),
        Edit::Move(movement) => {
            let timed = valid_time(present("row_deadline.move.at_micros", movement.at_micros).map_err(field_refused)?);
            append_step::both(timed, append_step::event_named(&movement.event_id))
        }
        Edit::Cancel(cancel) => append_step::event_named(&cancel.event_id),
        Edit::SetAtCommitTimePlusMicros(_) => true,
        Edit::MoveAtCommit(movement) => {
            present("row_deadline.move_at_commit.commit_time_plus_micros", movement.commit_time_plus_micros).map_err(field_refused)?;
            append_step::event_named(&movement.event_id)
        }
        Edit::SetMinimum(terms) => append_step::both(terms.at_micros.is_some_and(valid_time), terms.commit_time_plus_micros.is_some()),
    })
}

/// The guards, mutations and condition members a submission counts against the envelope: an asserting condition is a
/// guard, an add condition a mutation, and both arms count.
fn mutations(
    mutations: &[proto::Mutation],
    budget: &mut AppendBudget,
) -> Result<(), AppendEnvelopeError> {
    let mut mutation_index = 0;
    for mutation in mutations {
        if let Some(proto::mutation::Op::Observe(observation)) = &mutation.op {
            guard(observation, budget)?;
            continue;
        }
        well_formed(mutation, mutation_index)?;
        budget.operation(mutation)?;
        mutation_index += 1;
    }
    Ok(())
}

/// The shape of each kind of mutation. A new kind has to state its own here.
fn well_formed(mutation: &proto::Mutation, mutation_index: u32) -> Result<(), Status> {
    use proto::mutation::Op;
    match &mutation.op {
        // A guard, which draws from the envelope by its own rule.
        Some(Op::Observe(_)) => {}
        Some(Op::Define(def)) => table(def.table.as_ref())?,
        Some(Op::PrepareIndex(stage)) => {
            table(stage.def.as_ref().and_then(|def| def.table.as_ref()))?;
            require(
                stage.expires_at_micros.is_some(),
                "missing stage lease expiry",
            )?;
        }
        Some(Op::RequireUnique(condition)) => unique(condition)?,
        Some(Op::DropTable(drop)) => {
            table(drop.table.as_ref())?;
            permit(&drop.permit_digest)?;
        }
        Some(Op::Put(put)) => table(put.table.as_ref())?,
        Some(Op::PutBound(bound)) => {
            table(bound.carrier.as_ref().and_then(|put| put.table.as_ref()))?;
            ordered_bindings(&bound.bindings, mutation_index)?;
        }
        Some(Op::InstantSeries(edit)) => { super::instant_edit(edit)?; }
        Some(Op::DeleteRow(delete)) => table(delete.row.as_ref().and_then(|row| row.table.as_ref()))?,
        Some(Op::Retract(retract)) => {
            table(retract.row.as_ref().and_then(|row| row.table.as_ref()))?
        }
        Some(Op::Delta(d)) => table(d.table.as_ref())?,
        Some(Op::Add(add)) => {
            bounded_add(add)?;
            if let Some(bindings) = append_step::counter_bindings(&add.bindings) {
                ordered_bindings(bindings, mutation_index)?;
            }
        }
        Some(Op::Erase(erase)) => {
            permit(&erase.permit_digest)?;
            require(
                append_step::names_unit(erase.units.len(), erase.generation_units.len()),
                "an erase names at least one unit",
            )?;
        }
        Some(Op::Floor(floor)) => {
            table(floor.table.as_ref())?;
            permit(&floor.permit_digest)?;
        }
        Some(Op::RowDeadline(edit)) => row_deadline(edit)?,
        Some(Op::Reaction(edit)) => {
            let _ = super::reaction_from_wire(edit)?;
        }
        Some(Op::RaiseFence(wire)) => {
            super::fences::raise(wire)?;
        }
        Some(Op::SealFenceRange(wire)) => {
            super::fences::seal(wire)?;
        }
        Some(Op::ConfirmFences(wire)) => {
            super::fences::confirm(wire)?;
        }
        Some(Op::AddOwnerCounter(wire)) => { super::owner_counter::add_from_wire(wire)?; }
        Some(Op::SettleOwnerCounter(wire)) => { super::owner_counter::settlement_from_wire(wire)?; }
        Some(Op::SetGlobal(wire)) => {
            super::global_key(&wire.key)?;
        }
        Some(Op::LineageStamp(wire)) => {
            super::fences::stamp_write(wire)?;
        }
        None => return Err(invalid_request_status("missing adapter mutation")),
    }
    Ok(())
}

/// A carrier's ordered bindings: compatible intents, then well-formed references.
fn ordered_bindings(bindings: &[proto::UnitBindingRef], mutation_index: u32) -> Result<(), Status> {
    if bindings.iter().any(|binding| {
        !append_step::intent_compatible(binding.must_exist == Some(true), binding.descendant.is_some(), binding.attach_only == Some(true))
    }) {
        let reason = proto::refusal::Reason::InvalidMutation(proto::refusal::InvalidMutation { mutation_index });
        let refusal = proto::Refusal::new(reason, proto::RefusalEffect::NotApplied);
        return Err(Status::with_details(rtdb_wire::status::Code::InvalidArgument, "Incompatible binding intent fields",
            refusal.encode_to_vec().into()));
    }
    binding_refs(bindings).map(drop)
}

fn bounded_add(add: &proto::BoundedAdd) -> Result<(), Status> {
    use rtdb_typed::model::{MAX_KEY_BYTES, MAX_ROW_UNITS};
    table(add.table.as_ref())?;
    let min = present("add.min", add.min).map_err(field_refused)?;
    let max = present("add.max", add.max).map_err(field_refused)?;
    require(min <= max, "adapter counter bounds are reversed")?;
    require(
        append_step::units_fit(add.units_on_create.len(), MAX_ROW_UNITS)
            && add.units_on_create.iter().all(|unit| append_step::counted_within(unit.len(), MAX_KEY_BYTES)),
        "invalid adapter counter creation units",
    )
}

fn guard(guard: &proto::Guard, budget: &mut AppendBudget) -> Result<(), AppendEnvelopeError> {
    use proto::guard::Guard;
    let predicate = match &guard.guard {
        Some(Guard::Unchanged(unchanged)) => unchanged.predicate.as_ref(),
        Some(Guard::Absent(predicate)) => Some(predicate),
        Some(Guard::Answer(_)) if matches!(budget.0, AppendMode::Submission) => {
            return budget.operation_bytes(
                guard
                    .encoded_len()
                    .saturating_sub(answer_recipe_bytes(guard)),
            );
        }
        Some(Guard::Witnessed(_) | Guard::Answer(_)) => return budget.operation(guard),
        None => None,
    };
    table(
        predicate
            .ok_or_else(|| invalid_request_status("missing adapter guard predicate"))?
            .table
            .as_ref(),
    )?;
    // Predicate guards draw from the whole append envelope, including when staged.
    Ok(())
}

#[derive(Debug)]
pub enum AppendEnvelopeError {
    Malformed(Status),
    EnvelopeExceeded,
    /// The rows do not fit the memory of the call once they are decompressed.
    OverMemory(Anomaly),
}

impl From<Status> for AppendEnvelopeError {
    fn from(error: Status) -> Self {
        Self::Malformed(error)
    }
}

struct AppendBudget(AppendMode);

impl AppendBudget {
    fn operation(&mut self, message: &impl Message) -> Result<(), AppendEnvelopeError> {
        self.operation_bytes(message.encoded_len())
    }

    fn operation_bytes(&self, bytes: usize) -> Result<(), AppendEnvelopeError> {
        if !append_step::operation_fits(bytes, SUBMIT_ENVELOPE.max_bytes_per_operation as usize) {
            return Err(AppendEnvelopeError::EnvelopeExceeded);
        }
        Ok(())
    }
}

fn unique(condition: &proto::UniqueCondition) -> Result<(), Status> {
    table(condition.table.as_ref())?;
    require(
        append_step::both(!condition.index.is_empty(), !condition.values.is_empty()),
        "a unique condition must name an index tuple",
    )?;
    require(
        append_step::counted_within(condition.place.len(), MAX_KEY_BYTES),
        "a unique condition must name a bounded logical place",
    )
}

#[derive(Clone, Copy)]
pub enum AppendMode {
    Submission,
    PublicationPart,
}

impl AppendMode {
    /// What the whole request may hold. A part is never divided, and neither is a batch under an epoch premise.
    pub fn limits(self, expects_epochs: bool) -> SubmitEnvelope {
        match self {
            Self::Submission if !expects_epochs => SUBMIT_BATCH,
            Self::Submission | Self::PublicationPart => SUBMIT_ENVELOPE,
        }
    }
}

/// Whether the erases of both arms fit the one piece that they share, as [`rtdb_typed::submit::Submit::local_plan`] has it.
fn erases_fit(request: &proto::SubmitRequest) -> bool {
    let on_false = request.alternative.iter().flat_map(|arm| &arm.on_false);
    let (mutations, bytes) = request.mutations.iter().chain(on_false)
        .filter(|mutation| matches!(mutation.op, Some(proto::mutation::Op::Erase(_))))
        .fold((0usize, 0usize), |(count, bytes), erase| (count + 1, bytes.saturating_add(erase.encoded_len())));
    SubmitRecords { guards: 0, mutations }.within(SUBMIT_ENVELOPE)
        && append_step::operation_fits(bytes, SUBMIT_ENVELOPE.max_bytes as usize)
}

fn answer_recipe_bytes(guard: &proto::Guard) -> usize {
    if matches!(&guard.guard, Some(proto::guard::Guard::Answer(_))) {
        guard.answer_recipe.len()
    } else {
        0
    }
}

fn arm_observations(request: &proto::SubmitRequest) -> impl Iterator<Item = &proto::Guard> {
    let on_false = request
        .alternative
        .as_ref()
        .into_iter()
        .flat_map(|alt| &alt.on_false);
    request
        .mutations
        .iter()
        .chain(on_false)
        .filter_map(|mutation| match &mutation.op {
            Some(proto::mutation::Op::Observe(guard)) => Some(guard),
            _ => None,
        })
}

/// Submit funds answer recipe bytes under the read envelope and all framing under the append envelope.
fn submit_append_bytes(
    request: &proto::SubmitRequest,
    wire_bytes: usize,
) -> Result<usize, AppendEnvelopeError> {
    let condition_guards = match request
        .alternative
        .as_ref()
        .and_then(|alternative| alternative.condition.as_ref())
    {
        Some(proto::alternative::Condition::Guards(group)) => group.guards.as_slice(),
        _ => &[],
    };
    let recipe_bytes = request
        .guards
        .iter()
        .chain(condition_guards)
        .chain(arm_observations(request))
        .fold(0usize, |bytes, guard| {
            bytes.saturating_add(answer_recipe_bytes(guard))
        });
    if !append_step::operation_fits(recipe_bytes, READ_ENVELOPE_BYTES) {
        return Err(AppendEnvelopeError::EnvelopeExceeded);
    }
    Ok(append_step::submission_bytes(wire_bytes, request.encoded_len(), recipe_bytes))
}

/// Admit the wire framing and operation count before decoding Arrow IPC rows.
pub fn framing(
    request: &proto::SubmitRequest,
    wire_bytes: usize,
    source: AppendMode,
) -> Result<AppendUsage, AppendEnvelopeError> {
    use proto::alternative::Condition;

    use append_step::{ConditionCharge, CounterFault};

    let alternative = request.alternative.as_ref();
    let charge = match alternative.and_then(|alt| alt.condition.as_ref()) {
        Some(Condition::Guards(group)) => ConditionCharge::Guards(group.guards.len()),
        Some(Condition::Adds(group)) => ConditionCharge::Mutations(group.adds.len()),
        Some(Condition::RequireUnique(_)) => ConditionCharge::Mutations(1),
        Some(Condition::RequireUniqueAll(group)) => ConditionCharge::Mutations(group.tuples.len()),
        Some(Condition::ScopedUnique(condition)) => ConditionCharge::Mutations(
            condition.tuples.iter().fold(condition.tuples.len(), |cost, tuple|
                append_step::tuple_charge(cost, tuple.holders.len(), tuple.final_holders.len())),
        ),
        Some(Condition::AdmittedBoundFit(fit)) => ConditionCharge::Mutations(fit.groups.len()),
        None => ConditionCharge::Absent,
    };
    let (guard_count, mutation_count) = append_step::record_counts(
        request.guards.len(), charge, arm_observations(request).count(), request.fence_claims.len(), request.expect_global.len(),
        request.mutations.len(), alternative.map_or(0, |alt| alt.on_false.len()),
    );
    let records = SubmitRecords { guards: guard_count, mutations: mutation_count };
    let envelope = source.limits(request.expect_epochs.is_some());
    if !records.within(envelope) {
        return Err(AppendEnvelopeError::EnvelopeExceeded);
    }
    if !erases_fit(request) {
        return Err(AppendEnvelopeError::EnvelopeExceeded);
    }
    let append_bytes = match source {
        AppendMode::Submission => submit_append_bytes(request, wire_bytes)?,
        AppendMode::PublicationPart => wire_bytes.max(request.encoded_len()),
    };
    if append_bytes > envelope.max_bytes as usize {
        return Err(AppendEnvelopeError::EnvelopeExceeded);
    }
    rtdb_value::needed::agrees("conditions", request.conditions, request.held_conditions()).map_err(field_refused)?;
    let mut tables = BTreeSet::new();
    for rows in &request.rows {
        table(rows.table.as_ref())?;
        let named = rows
            .table
            .as_ref()
            .map(|table| (&table.schema, &table.name));
        require(tables.insert(named), "adapter rows name one table once")?;
    }
    let mut budget = AppendBudget(source);
    for expectation in &request.expect_global {
        budget.operation(expectation)?;
    }
    super::fences::claims(&request.fence_claims)?;
    if let Some(expected) = proto::submit_request::Incarnation::told(request.incarnation.as_ref()).map_err(field_refused)? {
        super::fences::incarnation(expected)?;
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
                require(
                    !group.guards.is_empty(),
                    "adapter assertion group must be nonempty",
                )?;
                for predicate in &group.guards {
                    guard(predicate, &mut budget)?;
                }
            }
            Some(Condition::Adds(group)) => {
                require(
                    !group.adds.is_empty(),
                    "adapter counter group must be nonempty",
                )?;
                let mut cells = BTreeSet::new();
                for add in &group.adds {
                    bounded_add(add)?;
                    if let Some(fault) = append_step::condition_counter(
                        proto::Overflow::try_from(add.overflow) == Ok(proto::Overflow::Refuse), add.bindings.len(),
                    ) {
                        return Err(invalid_request_status(match fault {
                            CounterFault::Overflow => "a condition add refuses overflow",
                            CounterFault::Binding => "a condition add binds no unit",
                        }).into());
                    }
                    let named = add.table.as_ref().map(|table| (&table.schema, &table.name));
                    require(
                        cells.insert((named, &add.place, &add.id, &add.column)),
                        "adapter counter group contains a duplicate cell",
                    )?;
                    budget.operation(add)?;
                }
            }
            Some(Condition::RequireUnique(condition)) => {
                unique(condition)?;
                budget.operation(condition)?;
            }
            Some(Condition::RequireUniqueAll(group)) => {
                require(
                    !group.tuples.is_empty(),
                    "a uniqueness group must be nonempty",
                )?;
                for condition in &group.tuples {
                    unique(condition)?;
                    budget.operation(condition)?;
                }
            }
            Some(Condition::ScopedUnique(condition)) => {
                table(condition.table.as_ref())?;
                require(append_step::both(!condition.index.is_empty(), !condition.scope.is_empty()),
                    "a scoped uniqueness condition needs an index and exact scope")?;
                require(append_step::scope_admitted(condition.held_log.len(), condition.held_through, condition.tuples.len()),
                    "a prepared scoped uniqueness condition needs a log, held cut and nonempty tuples")?;
                budget.operation(condition)?;
            }
            Some(Condition::AdmittedBoundFit(condition)) => {
                require(!condition.groups.is_empty(), "a fit condition needs bound groups")?;
                budget.operation(condition)?;
                for group in &condition.groups {
                    table(group.table.as_ref())?;
                    require(
                        !group.index.is_empty(),
                        "a fit condition must name a bounded index",
                    )?;
                }
            }
            None if append_step::conditionless(matches!(source, AppendMode::PublicationPart), alternative.on_false.len()) => {}
            None => {
                return Err(invalid_request_status("missing adapter alternative condition").into());
            }
        }
        mutations(&alternative.on_false, &mut budget)?;
    }
    Ok(AppendUsage {
        guards: guard_count,
        mutations: mutation_count,
        bytes: append_bytes,
    })
}

/// Counts and byte use against the portable append envelope.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AppendUsage {
    pub guards: usize,
    pub mutations: usize,
    pub bytes: usize,
}

/// Sender-side measurement holds one bounded allocation budget for the
/// complete decode. The host backs the allowance for the duration of this
/// call. Requests without Arrow streams need no decompression allowance.
pub struct AppendMeter(Arc<MemoryBudget>);

impl AppendMeter {
    pub fn new(backed_bytes: usize) -> Self {
        Self(MemoryBudget::new(backed_bytes))
    }

    pub fn submission(&self, request: &proto::SubmitRequest) -> Result<AppendUsage, AppendEnvelopeError> {
        measure(request, request.encoded_len(), AppendMode::Submission, &self.0)
    }

    /// Allow a renewal to carry the digest of the part it replaces.
    pub fn stage(&self, request: &proto::AdmitPublicationPartRequest) -> Result<AppendUsage, AppendEnvelopeError> {
        let target = present("stage.target", request.target.as_ref()).map_err(field_refused)?;
        let part = present("stage.part", request.part.as_ref()).map_err(field_refused)?;
        let previous = proto::admit_publication_part_request::Replaces::told(request.replaces.as_ref()).map_err(field_refused)?;
        let bytes = append_step::stage_bytes(request.encoded_len(), request.lease_until_micros.is_some(), previous.is_some());
        self.part(target, part, bytes)
    }

    /// The manifest has a fixed width. Check the indivisible terminal part
    /// with the maximum lease and framing before any part is staged.
    pub fn publication(&self, request: &proto::PublishRequest, lease_bytes: usize) -> Result<(), AppendEnvelopeError> {
        require(append_step::lease_fits(request.generation_lease.len(), 0), "measure publication before attaching its lease")?;
        let bytes = append_step::publication_bytes(request.encoded_len(), lease_bytes, SUBMIT_ENVELOPE.max_bytes)
            .ok_or(AppendEnvelopeError::EnvelopeExceeded)?;
        let target = present("publish.target", request.target.as_ref()).map_err(field_refused)?;
        if let Some(part) = &request.terminal { self.part(target, part, bytes)?; }
        Ok(())
    }

    fn part(
        &self, target: &proto::PublicationTarget, part: &proto::PublicationPart, wire_bytes: usize,
    ) -> Result<AppendUsage, AppendEnvelopeError> {
        let request = part.clone().append_at(target)?;
        measure(&request, wire_bytes, AppendMode::PublicationPart, &self.0)
    }

    /// Keep a retry on the same route even when its lease, epoch, basis
    /// and blinding change. Restore all fields on every return path.
    pub fn inline(
        &self, request: &mut proto::SubmitRequest, lease_bytes: usize,
    ) -> Result<AppendUsage, AppendEnvelopeError> {
        require(append_step::lease_fits(request.generation_lease.len(), lease_bytes), "a lease exceeds its reserved width")?;
        let lease = std::mem::take(&mut request.generation_lease);
        let epoch = request.bound.take();
        let basis = request.basis_generation.take();
        let blinding = request.blinding.take();
        let bytes = append_step::inline_bytes(request.encoded_len(), lease_bytes);
        let measured = measure(request, bytes, AppendMode::Submission, &self.0);
        request.generation_lease = lease;
        request.bound = epoch;
        request.basis_generation = basis;
        request.blinding = blinding;
        measured
    }
}

/// Measures a whole request in the same envelope as server admission, including referenced rows.
pub fn measure(
    request: &proto::SubmitRequest,
    wire_bytes: usize,
    mode: AppendMode,
    memory: &Arc<MemoryBudget>,
) -> Result<AppendUsage, AppendEnvelopeError> {
    let framing = framing(request, wire_bytes, mode)?;
    let (_, bytes) = decode_rows_columnar(request, framing.bytes, mode, memory)?;
    Ok(AppendUsage { bytes, ..framing })
}

/// Decode Arrow rows and include their use in an admitted request's append budget.
pub fn decode_rows(
    request: &proto::SubmitRequest,
    append_bytes: usize,
    mode: AppendMode,
) -> Result<(BTreeMap<TableName, Vec<SubmitRow>>, usize), AppendEnvelopeError> {
    let rows = submit_rows(&request.rows)?;
    let charged = charge_named_rows(request, &rows, append_bytes, mode.limits(request.expect_epochs.is_some()))?;
    Ok((rows, charged))
}

/// Decode Arrow rows directly into zero-`BTreeMap` [`SubmitBatch`]es and charge them against the append envelope.
pub fn decode_rows_columnar(
    request: &proto::SubmitRequest,
    append_bytes: usize,
    mode: AppendMode,
    memory: &Arc<MemoryBudget>,
) -> Result<(BTreeMap<TableName, SubmitBatch>, usize), AppendEnvelopeError> {
    let rows = submit_rows_columnar(&request.rows, memory)?;
    let charged = charge_named_rows_columnar(request, &rows, append_bytes, mode.limits(request.expect_epochs.is_some()))?;
    Ok((rows, charged))
}

fn require(valid: bool, message: &'static str) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| invalid_request_status(message))
}

fn table(table: Option<&proto::Table>) -> Result<(), Status> {
    require(
        table.is_some_and(|table| append_step::both(!table.schema.is_empty(), !table.name.is_empty())),
        "adapter table requires a schema and name",
    )
}

/// Charges a typed submission's envelope (`AppendEnvelope`) with the key and value bytes of the typed row each put of
/// either arm names, each time it names it ([`rtdb_typed::model::Row::charged_bytes`]): a put with its row is one operation, and the
/// append bytes and every charged row are the whole. A row a thousand puts name costs a thousand times its
/// bytes, so a submission can materialise no more than its envelope however its puts share rows.
/// Over either bound it refuses `AppendEnvelopeExceeded`, before anything is lowered; [`framing`] bounds the wire size before row decoding.
/// The transaction decoder checks whether each put references a row.
fn charge_named_rows(
    request: &proto::SubmitRequest,
    rows: &BTreeMap<TableName, Vec<SubmitRow>>,
    append_bytes: usize,
    envelope: SubmitEnvelope,
) -> Result<usize, AppendEnvelopeError> {
    charge_named_rows_with(request, append_bytes, envelope, |table, ordinal| {
        rows.get(table)
            .and_then(|rows| rows.get(ordinal))
            .map(|row| row.image().charged_bytes())
    })
}

fn charge_named_rows_columnar(
    request: &proto::SubmitRequest,
    rows: &BTreeMap<TableName, SubmitBatch>,
    append_bytes: usize,
    envelope: SubmitEnvelope,
) -> Result<usize, AppendEnvelopeError> {
    charge_named_rows_with(request, append_bytes, envelope, |table, ordinal| {
        rows.get(table).and_then(|batch| batch.row_charged_bytes(ordinal))
    })
}

fn charge_named_rows_with(
    request: &proto::SubmitRequest,
    append_bytes: usize,
    envelope: SubmitEnvelope,
    row_bytes_for: impl Fn(&TableName, usize) -> Option<usize>,
) -> Result<usize, AppendEnvelopeError> {
    use proto::mutation::Op;

    let arms = request.mutations.iter().chain(
        request
            .alternative
            .iter()
            .flat_map(|alternative| alternative.on_false.iter()),
    );
    let mut charged = append_bytes;
    for mutation in arms {
        let put = match &mutation.op {
            Some(Op::Put(put)) => Some(put),
            Some(Op::PutBound(bound)) => bound.carrier.as_ref(),
            _ => None,
        };
        let Some(put) = put else { continue };
        // A put without its table or its row is refused where it is lowered.
        let (Ok(table), Some(row)) = (super::table(put.table.as_ref()), put.row) else {
            continue;
        };
        let Some(row_bytes) = row_bytes_for(&table, row as usize) else {
            continue;
        };
        charged = append_step::charge_row(
            charged, mutation.encoded_len(), row_bytes, envelope.max_bytes_per_operation, envelope.max_bytes,
        ).ok_or(AppendEnvelopeError::EnvelopeExceeded)?;
    }
    Ok(charged)
}

pub fn binding_ref_from_wire(binding: &proto::UnitBindingRef) -> Result<BindingRef, Status> {
    let invalid = || invalid_request_status("invalid ordered unit binding");
    if binding.place.is_empty() || binding.place.len() > MAX_KEY_BYTES {
        return Err(invalid());
    }
    let BindingFlags { must_exist, attach_only } = binding_flags(binding);
    Ok(BindingRef {
        place: binding.place.to_vec(),
        subject: binding.subject.as_ref().try_into().map_err(|_| invalid())?,
        intent: BindingIntent::from_unit(
            BoundUnit::from_bytes(&binding.proposed_unit).ok_or_else(invalid)?,
            present("binding.must_exist", must_exist).map_err(field_refused)?,
            binding.descendant.as_deref().map(|id| rtdb_value::coord::DatabaseId::from_slice(id).ok_or_else(invalid)).transpose()?,
            present("binding.attach_only", attach_only).map_err(field_refused)?,
        ).ok_or_else(invalid)?,
    })
}

pub fn binding_ref_to_wire(binding: &BindingRef) -> proto::UnitBindingRef {
    proto::UnitBindingRef {
        place: Bytes::copy_from_slice(&binding.place),
        subject: Bytes::copy_from_slice(&binding.subject),
        proposed_unit: binding.intent.unit().bytes().into(),
        must_exist: Some(matches!(binding.intent, BindingIntent::Existing(_))),
        descendant: binding.intent.descendant().map(|id| Bytes::copy_from_slice(&id.0)),
        attach_only: Some(binding.intent.attach_only()),
    }
}

pub fn binding_refs(bindings: &[proto::UnitBindingRef]) -> Result<Vec<BindingRef>, Status> {
    if !append_step::counted_within(bindings.len(), MAX_ROW_UNITS) {
        return Err(invalid_request_status("invalid ordered unit binding"));
    }
    bindings.iter().map(binding_ref_from_wire).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_submission_admits_only_empty_or_complete_preparation_evidence() {
        for width in [0, 31, 32, 33] {
            for held_through in [0, 1, u64::MAX] {
                for tuples in [0, 1] {
                    let condition = proto::ScopedUnique {
                        table: Some(proto::Table { schema: "app".into(), name: "items".into() }),
                        index: "by_name".into(),
                        scope: Bytes::from_static(&[1]),
                        held_log: vec![1; width].into(),
                        held_through,
                        tuples: vec![Default::default(); tuples],
                    };
                    let request = proto::SubmitRequest {
                        alternative: Some(proto::Alternative {
                            condition: Some(proto::alternative::Condition::ScopedUnique(condition)),
                            on_false: vec![],
                        }),
                        incarnation: Some(proto::submit_request::Incarnation::of(None)),
                        ..Default::default()
                    };
                    let measured = framing(&request, request.encoded_len(), AppendMode::Submission);
                    match (width, held_through, tuples) {
                        (0, 0, 0) | (32, 1.., 1) => assert_eq!(measured.unwrap().mutations, tuples),
                        _ => assert!(matches!(measured, Err(AppendEnvelopeError::Malformed(_)))),
                    }
                }
            }
        }
    }

    #[test]
    fn both_arms_charge_observations_once_and_only_parts_can_omit_a_condition() {
        let observed = || proto::Mutation {
            op: Some(proto::mutation::Op::Observe(proto::Guard {
                guard: Some(proto::guard::Guard::Answer(Bytes::from_static(&[1]))),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut request = proto::SubmitRequest {
            mutations: vec![observed()],
            alternative: Some(proto::Alternative { condition: None, on_false: vec![observed()] }),
            incarnation: Some(proto::submit_request::Incarnation::of(None)),
            ..Default::default()
        };
        let usage = framing(&request, 0, AppendMode::PublicationPart).unwrap();
        assert_eq!((usage.guards, usage.mutations), (2, 0));
        assert!(matches!(framing(&request, 0, AppendMode::Submission), Err(AppendEnvelopeError::Malformed(_))));
        request.alternative.as_mut().unwrap().on_false.clear();
        assert!(matches!(framing(&request, 0, AppendMode::PublicationPart), Err(AppendEnvelopeError::Malformed(_))));
    }

    #[test]
    fn both_arms_pay_for_the_same_row_against_both_caps() {
        use proto::mutation::Op;
        let put = proto::Put {
            table: Some(proto::Table { schema: "app".into(), name: "items".into() }),
            row: Some(0),
            ..Default::default()
        };
        let bound = proto::Mutation {
            op: Some(Op::PutBound(proto::PutBound { carrier: Some(put.clone()), bindings: vec![] })),
            ..Default::default()
        };
        let row = SUBMIT_ENVELOPE.max_bytes_per_operation as usize - bound.encoded_len();
        let request = proto::SubmitRequest {
            mutations: vec![proto::Mutation { op: Some(Op::Put(put)), ..Default::default() }],
            alternative: Some(proto::Alternative { on_false: vec![bound], ..Default::default() }),
            ..Default::default()
        };
        let limit = SUBMIT_ENVELOPE.max_bytes as usize;
        let framing = limit - row * 2;
        let total = |base, bytes| charge_named_rows_with(&request, base, SUBMIT_ENVELOPE, |_, ordinal| (ordinal == 0).then_some(bytes));
        assert_eq!(total(framing, row).unwrap(), limit);
        assert!(matches!(total(framing + 1, row), Err(AppendEnvelopeError::EnvelopeExceeded)));
        assert!(matches!(total(0, row + 1), Err(AppendEnvelopeError::EnvelopeExceeded)));
        assert!(matches!(total(0, usize::MAX), Err(AppendEnvelopeError::EnvelopeExceeded)));
    }

    #[test]
    fn a_whole_submit_exceeds_one_part_unless_it_expects_epochs() {
        let request = proto::SubmitRequest {
            incarnation: Some(proto::submit_request::Incarnation::of(None)),
            ..Default::default()
        };
        let part = SUBMIT_ENVELOPE.max_bytes as usize;
        let batch = SUBMIT_BATCH.max_bytes as usize;
        let exceeded = |request: &proto::SubmitRequest, bytes, mode|
            matches!(framing(request, bytes, mode), Err(AppendEnvelopeError::EnvelopeExceeded));
        assert_eq!(framing(&request, batch, AppendMode::Submission).unwrap().bytes, batch);
        assert!(exceeded(&request, batch + 1, AppendMode::Submission));
        assert!(!exceeded(&request, part, AppendMode::PublicationPart));
        assert!(exceeded(&request, part + 1, AppendMode::PublicationPart));
        let bound = proto::SubmitRequest { expect_epochs: Some(Default::default()), ..request };
        assert!(!exceeded(&bound, part, AppendMode::Submission));
        assert!(exceeded(&bound, part + 1, AppendMode::Submission));
    }

    #[test]
    fn a_submit_recipe_leaves_its_framing_on_the_larger_envelope() {
        let request = proto::SubmitRequest {
            guards: vec![proto::Guard {
                guard: Some(proto::guard::Guard::Answer(Bytes::from_static(&[1]))),
                answer_recipe: Bytes::from_static(&[2; 7]),
            }],
            ..Default::default()
        };
        let encoded = request.encoded_len();
        assert_eq!(submit_append_bytes(&request, 0).unwrap(), encoded - 7);
        assert_eq!(submit_append_bytes(&request, encoded + 5).unwrap(), encoded - 2);
        assert_eq!(append_step::submission_bytes(30, 25, 35), 0);
    }

    #[test]
    fn publication_reserves_the_lease_once_including_at_the_append_limit() {
        let meter = AppendMeter::new(0);
        let mut request = proto::PublishRequest {
            target: Some(proto::PublicationTarget::default()),
            ..Default::default()
        };
        let room = SUBMIT_ENVELOPE.max_bytes as usize - request.encoded_len() - 8;
        assert!(meter.publication(&request, room).is_ok());
        for lease in [room + 1, usize::MAX] {
            assert!(matches!(meter.publication(&request, lease), Err(AppendEnvelopeError::EnvelopeExceeded)));
        }
        request.generation_lease = Bytes::from_static(&[1]);
        assert!(matches!(meter.publication(&request, 0), Err(AppendEnvelopeError::Malformed(_))));
        assert_eq!(append_step::stage_bytes(100, true, false), 134);
        assert_eq!(append_step::stage_bytes(134, true, true), 134);
        assert_eq!(append_step::stage_bytes(100, false, false), 100);
    }

    #[test]
    fn both_codecs_apply_the_same_indivisible_erase_limit() {
        use rtdb_typed::submit::{EraseUnits, Mutation, SubmissionPlan, Submit};
        use rtdb_value::{coord::{DatabaseId, LogId}, retry_identity::RetryIdentity};
        let database = DatabaseId([6; 16]);
        let erase = |n: u32| Mutation::Erase(EraseUnits {
            units: [u64::from(n).to_be_bytes().to_vec()].into(), permit: [9; 32], hold: None, requested_at: None,
        });
        let mut submit = Submit {
            database_id: LogId::of(database).bytes(),
            retry_key: RetryIdentity::perpetual([1; 16]).unwrap(),
            ops: (0..SUBMIT_ENVELOPE.max_mutations).map(erase).collect(),
            guards: vec![], alternative: None, within: None, blinding: None, fence_lineage: None,
        };
        let meter = AppendMeter::new(0);
        let wire = |submit: &Submit| crate::typed::submit_to_wire(submit, database, "test", Some(7), None).unwrap();
        let mut request = wire(&submit);
        let before = request.clone();
        let usage = meter.inline(&mut request, 0).unwrap();
        assert_eq!(request, before);
        request.generation_lease = Bytes::from_static(&[1; 16]);
        let leased = request.clone();
        assert!(matches!(meter.inline(&mut request, 15), Err(AppendEnvelopeError::Malformed(_))));
        assert_eq!(request, leased);
        assert_eq!(meter.inline(&mut request, 16).unwrap().bytes, usage.bytes + 16);
        assert_eq!(request, leased);
        assert_eq!(usage.mutations, submit.records().mutations);
        assert_eq!(submit.local_plan(false), SubmissionPlan::Inline);
        submit.ops.push(erase(SUBMIT_ENVELOPE.max_mutations));
        let mut request = wire(&submit);
        request.generation_lease = Bytes::from_static(&[7; 16]);
        request.blinding = Some(Bytes::from_static(&[9; 32]));
        let before = request.clone();
        assert!(matches!(meter.inline(&mut request, 16), Err(AppendEnvelopeError::EnvelopeExceeded)));
        assert_eq!(request, before);
        assert_eq!(submit.local_plan(false), SubmissionPlan::Exceeded);
    }

    #[test]
    fn undated_binding_references_are_refused_in_every_intent() {
        let dated = BoundUnit::new_dated(54, 100, [7; 10]).unwrap();
        let mut undated = dated.bytes();
        undated[8..16].copy_from_slice(b"RTDBIND1");
        for (must_exist, descendant, attach_only) in [
            (false, None, false),
            (true, None, false),
            (false, Some(Bytes::from_static(&[9; 16])), false),
            (false, Some(Bytes::from_static(&[9; 16])), true),
        ] {
            let mut reference = proto::UnitBindingRef {
                place: Bytes::from_static(b"place"),
                subject: Bytes::from_static(&[4; 32]),
                proposed_unit: dated.bytes().into(),
                must_exist: Some(must_exist),
                descendant,
                attach_only: Some(attach_only),
            };
            assert_eq!(binding_ref_from_wire(&reference).unwrap().intent.unit(), dated);
            let silent = proto::UnitBindingRef { must_exist: None, ..reference.clone() };
            assert_eq!(binding_ref_from_wire(&silent).unwrap_err().message(), "binding.must_exist is missing");
            let silent = proto::UnitBindingRef { attach_only: None, ..reference.clone() };
            assert_eq!(binding_ref_from_wire(&silent).unwrap_err().message(), "binding.attach_only is missing");
            reference.proposed_unit = undated.clone().into();
            let refusal = binding_ref_from_wire(&reference).unwrap_err();
            assert_eq!(refusal.code(), rtdb_wire::status::Code::InvalidArgument);
            assert_eq!(
                proto::Refusal::decode(refusal.details()).unwrap(),
                proto::Refusal::new(
                    proto::refusal::Reason::InvalidRequest(Default::default()),
                    proto::RefusalEffect::NotApplied,
                ),
            );
        }
    }

    #[test]
    fn the_part_names_every_condition_and_both_limits() {
        let mut target = proto::PublicationTarget {
            publication_identity: Some(proto::RetryKey::default()),
            incarnation: Some(proto::publication_target::Incarnation::of(None)),
            ..Default::default()
        };
        let part = proto::PublicationPart { conditions: 1, ..Default::default() };
        assert!(part.clone().append_at(&target).is_err());
        target.bound = Some(proto::publication_target::Bound::of(None));
        let request = part.append_at(&target).unwrap();
        assert_eq!(request.conditions, 1);
        assert_eq!(request.held_conditions(), 0);
        assert!(framing(&request, 128, AppendMode::PublicationPart).is_err());
    }
}
