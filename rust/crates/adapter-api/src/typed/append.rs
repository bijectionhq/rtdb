//! Shared measurement of a Data submit against its envelope.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

#[cfg(test)]
use bytes::Bytes;
use prost::Message;
use rtdb_budget::memory::MemoryBudget;
use rtdb_index::read_token::READ_ENVELOPE_BYTES;
use rtdb_typed_model::{
    model::{MAX_KEY_BYTES, TableName},
    submit::{SUBMIT_ENVELOPE, SubmitEnvelope, SubmitRecords},
};
use rtdb_value::error::Anomaly;
use rtdb_wire::status::Status;

use super::{rows::{SubmitBatch, SubmitRow}, submit_rows, submit_rows_columnar};
use crate::{v1::tables as proto, status::{field_refused, invalid_request_status}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_w38_step;

fn permit(digest: &[u8]) -> Result<(), Status> {
    require(append_step::permit_digest(digest.len()), "adapter permit digest must be 32 bytes")
}

fn mutations(
    mutations: &[proto::Mutation],
) -> Result<(), AppendEnvelopeError> {
    for mutation in mutations {
        well_formed(mutation)?;
        operation(mutation)?;
    }
    Ok(())
}

/// The shape of each kind of mutation. Each kind stands in one of the four, and a new one has to be placed in all of them.
fn well_formed(mutation: &proto::Mutation) -> Result<(), Status> {
    require(mutation.op.is_some(), "missing adapter mutation")?;
    schema_shape(mutation)?;
    row_shape(mutation)?;
    change_shape(mutation)?;
    upkeep_shape(mutation)
}

fn schema_shape(mutation: &proto::Mutation) -> Result<(), Status> {
    use proto::mutation::Op;
    match &mutation.op {
        Some(Op::Define(def)) => table(def.table.as_ref())?,
        Some(Op::RequireUnique(condition)) => unique(condition)?,
        Some(Op::DropTable(drop)) => {
            table(drop.table.as_ref())?;
            permit(&drop.permit_digest)?;
        }
        None | Some(
            Op::Put(_) | Op::DeleteRow(_) | Op::Retract(_) | Op::InstantSeries(_)
            | Op::AtomicAdd(_) | Op::Erase(_) | Op::Floor(_)
        ) => {}
    }
    Ok(())
}

fn row_shape(mutation: &proto::Mutation) -> Result<(), Status> {
    use proto::mutation::Op;
    match &mutation.op {
        Some(Op::Put(put)) => table(put.table.as_ref())?,
        Some(Op::DeleteRow(delete)) => table(delete.row.as_ref().and_then(|row| row.table.as_ref()))?,
        Some(Op::Retract(retract)) => table(retract.row.as_ref().and_then(|row| row.table.as_ref()))?,
        None | Some(
            Op::Define(_) | Op::RequireUnique(_) | Op::DropTable(_) | Op::InstantSeries(_)
            | Op::AtomicAdd(_) | Op::Erase(_) | Op::Floor(_)
        ) => {}
    }
    Ok(())
}

/// An edit of what a row already holds.
fn change_shape(mutation: &proto::Mutation) -> Result<(), Status> {
    use proto::mutation::Op;
    match &mutation.op {
        Some(Op::InstantSeries(edit)) => { super::instant_edit(edit)?; }
        Some(Op::AtomicAdd(d)) => table(d.table.as_ref())?,
        None | Some(
            Op::Define(_) | Op::RequireUnique(_) | Op::DropTable(_) | Op::Put(_)
            | Op::DeleteRow(_) | Op::Retract(_) | Op::Erase(_) | Op::Floor(_)
        ) => {}
    }
    Ok(())
}

/// What ends rows or waits for them. A guard is here for its want of a shape: it draws from the envelope by its own rule.
fn upkeep_shape(mutation: &proto::Mutation) -> Result<(), Status> {
    use proto::mutation::Op;
    match &mutation.op {
        Some(Op::Erase(erase)) => {
            permit(&erase.permit_digest)?;
            require(
                !erase.units.is_empty(),
                "an erase names at least one unit",
            )?;
        }
        Some(Op::Floor(floor)) => {
            table(floor.table.as_ref())?;
            permit(&floor.permit_digest)?;
        }
        None | Some(
            Op::Define(_) | Op::RequireUnique(_) | Op::DropTable(_) | Op::Put(_)
            | Op::DeleteRow(_) | Op::Retract(_) | Op::InstantSeries(_) | Op::AtomicAdd(_)
        ) => {}
    }
    Ok(())
}

fn guard(guard: &proto::Guard) -> Result<(), AppendEnvelopeError> {
    use proto::guard::Guard;
    let predicate = match &guard.guard {
        Some(Guard::Unchanged(unchanged)) => unchanged.predicate.as_ref(),
        Some(Guard::Absent(predicate)) => Some(predicate),
        Some(Guard::Answer(_)) => {
            return operation_bytes(
                guard
                    .encoded_len()
                    .saturating_sub(answer_recipe_bytes(guard)),
            );
        }
        Some(Guard::Witnessed(_)) => return operation(guard),
        None => None,
    };
    table(
        predicate
            .ok_or_else(|| invalid_request_status("missing adapter guard predicate"))?
            .table
            .as_ref(),
    )?;
    // Predicate guards draw from the whole append envelope.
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

fn operation(message: &impl Message) -> Result<(), AppendEnvelopeError> {
    operation_bytes(message.encoded_len())
}

fn operation_bytes(bytes: usize) -> Result<(), AppendEnvelopeError> {
    if !append_step::operation_fits(bytes, SUBMIT_ENVELOPE.max_bytes_per_operation as usize) {
        return Err(AppendEnvelopeError::EnvelopeExceeded);
    }
    Ok(())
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

/// What the whole request may hold. A batch under an epoch premise is never divided.
pub fn limits(expects_versions: bool) -> SubmitEnvelope {
    SubmitEnvelope::limits(expects_versions)
}

/// Whether the submitted erases fit the one piece that they share, as [`rtdb_typed_model::submit::Submit::local_plan`] has it.
fn erases_fit(request: &crate::v1::TransactRequest) -> bool {
    let (mutations, bytes) = arm_erases(request)
        .fold((0, 0), |held, erase| append_w38_step::with_erase(held, erase.encoded_len()));
    let records = SubmitRecords { guards: 0, mutations }.within(SUBMIT_ENVELOPE);
    append_w38_step::piece_fits(records, bytes, SUBMIT_ENVELOPE.max_bytes as usize)
}

fn arm_erases(request: &crate::v1::TransactRequest) -> impl Iterator<Item = &proto::Mutation> {
    request.mutations.iter()
        .filter(|mutation| matches!(mutation.op, Some(proto::mutation::Op::Erase(_))))
}

fn answer_recipe_bytes(guard: &proto::Guard) -> usize {
    if matches!(&guard.guard, Some(proto::guard::Guard::Answer(_))) {
        guard.answer_recipe.len()
    } else {
        0
    }
}

/// Submit funds answer recipe bytes under the read envelope and all framing under the append envelope.
fn submit_append_bytes(
    request: &crate::v1::TransactRequest,
    wire_bytes: usize,
) -> Result<usize, AppendEnvelopeError> {
    let recipe_bytes = request
        .guards
        .iter()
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
    request: &crate::v1::TransactRequest,
    wire_bytes: usize,
) -> Result<AppendUsage, AppendEnvelopeError> {
    let (guards, writes) = admitted_records(request)?;
    let bytes = admitted_bytes(request, wire_bytes)?;
    rtdb_value::needed::agrees("conditions", request.conditions, request.held_conditions()).map_err(field_refused)?;
    named_rows(&request.rows)?;
    if let Some(expected) = crate::v1::transact_request::Incarnation::told(request.incarnation.as_ref()).map_err(field_refused)? {
        super::incarnation(expected)?;
    }
    for predicate in &request.guards {
        guard(predicate)?;
    }
    mutations(&request.mutations)?;
    Ok(AppendUsage { guards, mutations: writes, bytes })
}

fn admitted_records(request: &crate::v1::TransactRequest) -> Result<(usize, usize), AppendEnvelopeError> {
    let (guard_count, mutation_count) = (request.guards.len(), request.mutations.len());
    let records = SubmitRecords { guards: guard_count, mutations: mutation_count };
    let envelope = limits(request.expect_versions.is_some());
    if !records.within(envelope) {
        return Err(AppendEnvelopeError::EnvelopeExceeded);
    }
    Ok((guard_count, mutation_count))
}

/// The bytes that the request draws from the append envelope, where its erases fit their one piece.
fn admitted_bytes(request: &crate::v1::TransactRequest, wire_bytes: usize) -> Result<usize, AppendEnvelopeError> {
    if !erases_fit(request) {
        return Err(AppendEnvelopeError::EnvelopeExceeded);
    }
    let envelope = limits(request.expect_versions.is_some());
    let append_bytes = submit_append_bytes(request, wire_bytes)?;
    if append_bytes > envelope.max_bytes as usize {
        return Err(AppendEnvelopeError::EnvelopeExceeded);
    }
    Ok(append_bytes)
}

fn named_rows(rows: &[proto::TableRows]) -> Result<(), Status> {
    let mut tables = BTreeSet::new();
    for rows in rows {
        table(rows.table.as_ref())?;
        let named = rows.table.as_ref().map(|table| (&table.schema, &table.name));
        require(tables.insert(named), "adapter rows name one table once")?;
    }
    Ok(())
}

/// A choice states its condition, and its other arm is an append like the first.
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

    pub fn submission(&self, request: &crate::v1::TransactRequest) -> Result<AppendUsage, AppendEnvelopeError> {
        measure(request, request.encoded_len(), &self.0)
    }

    /// Keep a retry on the same route even when its epoch, basis
    /// and blinding change. Restore all fields on every return path.
    pub fn inline(
        &self, request: &mut crate::v1::TransactRequest,
    ) -> Result<AppendUsage, AppendEnvelopeError> {
        let epoch = request.bound.take();
        let basis = request.basis_generation.take();
        let blinding = request.blinding.take();
        let bytes = append_step::inline_bytes(request.encoded_len());
        let measured = measure(request, bytes, &self.0);
        request.bound = epoch;
        request.basis_generation = basis;
        request.blinding = blinding;
        measured
    }
}

/// Measures a whole request in the same envelope as server admission, including referenced rows.
pub fn measure(
    request: &crate::v1::TransactRequest,
    wire_bytes: usize,
    memory: &Arc<MemoryBudget>,
) -> Result<AppendUsage, AppendEnvelopeError> {
    let framing = framing(request, wire_bytes)?;
    let (_, bytes) = decode_rows_columnar(request, framing.bytes, memory)?;
    Ok(AppendUsage { bytes, ..framing })
}

/// Decode Arrow rows and include their use in an admitted request's append budget.
pub fn decode_rows(
    request: &crate::v1::TransactRequest,
    append_bytes: usize,
) -> Result<(BTreeMap<TableName, Vec<SubmitRow>>, usize), AppendEnvelopeError> {
    let rows = submit_rows(&request.rows)?;
    let charged = charge_named_rows(request, &rows, append_bytes, limits(request.expect_versions.is_some()))?;
    Ok((rows, charged))
}

/// Decode Arrow rows directly into zero-`BTreeMap` [`SubmitBatch`]es and charge them against the append envelope.
pub fn decode_rows_columnar(
    request: &crate::v1::TransactRequest,
    append_bytes: usize,
    memory: &Arc<MemoryBudget>,
) -> Result<(BTreeMap<TableName, SubmitBatch>, usize), AppendEnvelopeError> {
    let rows = submit_rows_columnar(&request.rows, memory)?;
    let charged = charge_named_rows_columnar(request, &rows, append_bytes, limits(request.expect_versions.is_some()))?;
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
/// the batch names, each time it names it ([`rtdb_typed_model::model::Row::charged_bytes`]): a put with its row is one operation, and the
/// append bytes and every charged row are the whole. A row a thousand puts name costs a thousand times its
/// bytes, so a submission can materialise no more than its envelope however its puts share rows.
/// Over either bound it refuses `AppendEnvelopeExceeded`, before anything is lowered; [`framing`] bounds the wire size before row decoding.
/// The transaction decoder checks whether each put references a row.
fn charge_named_rows(
    request: &crate::v1::TransactRequest,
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
    request: &crate::v1::TransactRequest,
    rows: &BTreeMap<TableName, SubmitBatch>,
    append_bytes: usize,
    envelope: SubmitEnvelope,
) -> Result<usize, AppendEnvelopeError> {
    charge_named_rows_with(request, append_bytes, envelope, |table, ordinal| {
        rows.get(table).and_then(|batch| batch.row_charged_bytes(ordinal))
    })
}

fn charge_named_rows_with(
    request: &crate::v1::TransactRequest,
    append_bytes: usize,
    envelope: SubmitEnvelope,
    row_bytes_for: impl Fn(&TableName, usize) -> Option<usize>,
) -> Result<usize, AppendEnvelopeError> {
    use proto::mutation::Op;

    let arms = request.mutations.iter();
    let mut charged = append_bytes;
    for mutation in arms {
        let put = match &mutation.op {
            Some(Op::Put(put)) => Some(put),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_is_whole_unless_it_expects_versions() {
        let request = crate::v1::TransactRequest {
            incarnation: Some(crate::v1::transact_request::Incarnation::of(None)),
            ..Default::default()
        };
        let piece = SUBMIT_ENVELOPE.max_bytes as usize;
        let batch = rtdb_typed_model::submit::SUBMIT_BATCH.max_bytes as usize;
        let exceeded = |request: &crate::v1::TransactRequest, bytes|
            matches!(framing(request, bytes), Err(AppendEnvelopeError::EnvelopeExceeded));
        assert_eq!(framing(&request, batch).unwrap().bytes, batch);
        assert!(exceeded(&request, batch + 1));
        let bound = crate::v1::TransactRequest { expect_versions: Some(Default::default()), ..request };
        assert!(!exceeded(&bound, piece));
        assert!(exceeded(&bound, piece + 1));
    }

    #[test]
    fn held_conditions_counts_every_guard_independently_of_the_declared_count() {
        let mut request = crate::v1::TransactRequest { conditions: 1, ..Default::default() };
        assert_eq!(request.held_conditions(), 0);
        request.guards = vec![proto::Guard::default(); 2];
        assert_eq!(request.held_conditions(), 2);
    }

    #[test]
    fn a_submit_recipe_leaves_its_framing_on_the_larger_envelope() {
        let request = crate::v1::TransactRequest {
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
    fn both_codecs_apply_the_same_indivisible_erase_limit() {
        use rtdb_typed_model::submit::{EraseUnits, Mutation, SubmissionPlan, Submit};
        use {rtdb_storage_encoding::coord::{DatabaseId, LogId}, rtdb_domain::retry_identity::RetryIdentity};
        let database = DatabaseId([6; 16]);
        let erase = |n: u32| Mutation::Erase(EraseUnits {
            units: [u64::from(n).to_be_bytes().to_vec()].into(), permit: [9; 32], requested_at: None,
        });
        let mut submit = Submit {
            database_id: LogId::of(database).bytes(),
            retry_key: RetryIdentity::perpetual([1; 16]).unwrap(),
            ops: (0..SUBMIT_ENVELOPE.max_mutations).map(erase).collect(),
            guards: vec![], within: None, blinding: None, fence_lineage: None,
        };
        let meter = AppendMeter::new(0);
        let wire = |submit: &Submit| crate::typed::submit_to_wire(submit, database, "test", Some(7), None).unwrap();
        let mut request = wire(&submit);
        let before = request.clone();
        let usage = meter.inline(&mut request).unwrap();
        assert_eq!(request, before);
        assert_eq!(usage.mutations, submit.records().mutations);
        assert_eq!(submit.local_plan(false), SubmissionPlan::Inline);
        submit.ops.push(erase(SUBMIT_ENVELOPE.max_mutations));
        let mut request = wire(&submit);
        request.blinding = Some(Bytes::from_static(&[9; 32]));
        let before = request.clone();
        assert!(matches!(meter.inline(&mut request), Err(AppendEnvelopeError::EnvelopeExceeded)));
        assert_eq!(request, before);
        assert_eq!(submit.local_plan(false), SubmissionPlan::Exceeded);
    }

}
