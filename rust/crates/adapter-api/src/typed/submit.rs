use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_history::row_deadline::Edit;
use rtdb_index::total::Overflow;
use rtdb_typed::{
    model::{self, ColumnDef, ColumnType, FieldType, Row, TableDef, TableName, ValidTime, Value},
    submit::{BoundedAdd, BoundedAddGroup, Condition, EraseUnits, GlobalRef, Guard, HeldUnit, HistoryWindow, HoldAt, Instant, Mutation, PutRow, RowDeadlineEdit, ScopedTuple, ScopedUnique, Submit, Term, UniqueCondition},
};
use rtdb_typed::erase::binding::BindingRef;
use rtdb_typed::submit::reaction::{OwedWork, ReactionInterest, ReactionMutation, reaction_id};
use rtdb_value::{coord::{DatabaseId, LogId, Version}, place::Selector, retry_identity::RetryIdentity, timestamp::Timestamp, unit_digest::GenerationUnit};
use rtdb_domain::{cell::KeyHashRange};
use rtdb_wire::told::{field::present, holds::{Placement, placed}, reach::{Reach, limit_of, reach}, unit::{Unit, UnitForm, unit_form}};
use tonic::Status;

use crate::{carried::{self, HolderRow}, status::field_refused};
use super::{definition_to_wire, guard_to_wire, invalid, proto, rows, SpeculativeGeneration, speculative_generation_to_wire, prepare_index_to_wire, table_to_wire};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_step;

/// Encodes a typed [`RetryIdentity`] into its protobuf wire form.
pub fn retry_key_to_wire(key: &RetryIdentity) -> proto::RetryKey {
    use proto::retry_key::Kind;
    let kind = match key {
        RetryIdentity::Perpetual(perpetual) => Kind::Perpetual(Bytes::copy_from_slice(perpetual.payload())),
        RetryIdentity::Bounded(bounded) => Kind::Bounded(proto::BoundedRetryKey {
            horizon_micros: bounded.horizon().0,
            nonce: Bytes::copy_from_slice(bounded.nonce()),
        }),
    };
    proto::RetryKey { kind: Some(kind) }
}

/// Decodes a protobuf [`proto::RetryKey`] into a validated [`RetryIdentity`].
pub fn retry_key_from_wire(wire: Option<&proto::RetryKey>) -> Result<RetryIdentity, Status> {
    use proto::retry_key::Kind;
    match wire.and_then(|key| key.kind.as_ref()) {
        Some(Kind::Perpetual(payload)) => RetryIdentity::perpetual(payload)
            .map_err(|_| invalid("adapter perpetual retry identity must contain 16 to 63 non-zero bytes")),
        Some(Kind::Bounded(bounded)) => RetryIdentity::bounded(Timestamp(bounded.horizon_micros), &bounded.nonce)
            .map_err(|_| invalid("adapter bounded retry identity needs a nonnegative horizon and 16 to 56 non-zero nonce bytes")),
        None => Err(invalid("adapter request is missing its typed retry identity")),
    }
}

/// Wire form of an ordering owner's reservation ticket.
pub fn dedicated_turn_to_wire(ticket: &rtdb_typed::reservation::Ticket) -> proto::DedicatedTurnTicket {
    let (database, sequence, lapse_micros) = submit_step::ticket_fields(ticket.database(), ticket.sequence(), ticket.lapse().0);
    proto::DedicatedTurnTicket {
        database_id: Bytes::copy_from_slice(&database),
        sequence,
        lapse_micros,
    }
}

/// Open a present ticket. A malformed ticket cannot request an unticketed turn.
pub fn dedicated_turn_from_wire(wire: &proto::DedicatedTurnTicket) -> Option<rtdb_typed::reservation::Ticket> {
    let database = wire.database_id.as_ref().try_into().ok();
    let (id, sequence, lapse) = submit_step::open_ticket(database, wire.sequence, wire.lapse_micros)?;
    Some(rtdb_typed::reservation::Ticket::new(id, sequence, Timestamp(lapse)))
}

fn reaction_to_wire(edit: &ReactionMutation) -> Result<proto::ReactionEdit, Status> {
    use proto::reaction_edit::{Advance, Edit, Repartition, Withdraw};

    edit.check().map_err(|_| invalid("invalid reaction edit"))?;
    let edit = match edit {
        ReactionMutation::Enroll(interest) => enrollment_to_wire(interest),
        ReactionMutation::Withdraw { id, owed } => Edit::Withdraw(Withdraw {
            id: Bytes::copy_from_slice(id.as_bytes()),
            owed: owed_to_wire(*owed).into(),
        }),
        ReactionMutation::Advance { interest, place, event, through, lost } => Edit::Advance(Advance {
            id: Bytes::copy_from_slice(interest.as_bytes()), place: Bytes::copy_from_slice(place),
            event_id: Bytes::copy_from_slice(event.as_bytes()), through: Some(through.0),
            lost: lost.map(super::changes::keyed::lost_history_to_wire),
        }),
        ReactionMutation::Repartition { id, expected_generation, lane_count } => Edit::Repartition(Repartition {
            id: Bytes::copy_from_slice(id.as_bytes()), expected_generation: Some(expected_generation.0), lane_count: Some(lane_count.get()),
        }),
        ReactionMutation::Lane(lane) => Edit::Lane(super::changes::keyed::lane_edit_to_wire(lane)),
    };
    Ok(proto::ReactionEdit { edit: Some(edit) })
}

fn enrollment_to_wire(interest: &ReactionInterest) -> proto::reaction_edit::Edit {
    use proto::reaction_edit::{Edit, Enroll, EnrollKeyed, KeyHashRange};

    let enrollment = Enroll {
        id: Bytes::copy_from_slice(interest.id.as_bytes()), table: Some(table_to_wire(&interest.table)),
        members: Some(members_to_wire(interest.members.as_ref())),
        range: interest.range.map(|range| KeyHashRange { start: Some(range.start()), end: range.end() }),
    };
    match interest.keyed() {
        None => Edit::Enroll(enrollment),
        Some(keyed) => Edit::EnrollKeyed(EnrollKeyed {
            enrollment: Some(enrollment), key: Some(super::changes::keyed::key_selector_to_wire(keyed.key())),
            lane_count: Some(keyed.lane_count().get()),
        }),
    }
}

fn members_to_wire(members: Option<&Selector>) -> proto::reaction_edit::enroll::Members {
    use proto::reaction_edit::{Places, enroll::Members};

    match reach(members) {
        Reach::Everything => Members::EveryPlace(proto::Empty {}),
        Reach::To(Selector::Places(places)) => Members::Places(Places {
            place: places.iter().map(|place| Bytes::copy_from_slice(place)).collect(),
        }),
        Reach::To(Selector::Family(family)) => Members::Family(Bytes::copy_from_slice(family)),
    }
}

fn owed_to_wire(owed: OwedWork) -> proto::reaction_edit::withdraw::Owed {
    use proto::reaction_edit::withdraw::Owed;

    match owed {
        OwedWork::Refuse => Owed::Refuse,
        OwedWork::GiveUp => Owed::GiveUp,
    }
}

fn owed_from_wire(owed: i32) -> Result<OwedWork, Status> {
    use proto::reaction_edit::withdraw::Owed;

    match Owed::try_from(owed) {
        Ok(Owed::Refuse) => Ok(OwedWork::Refuse),
        Ok(Owed::GiveUp) => Ok(OwedWork::GiveUp),
        Ok(Owed::Unspecified) | Err(_) => Err(invalid("A withdrawal states what happens to work still owed")),
    }
}

/// The interest of an enrollment that names no key.
fn ordinary_interest(enroll: &proto::reaction_edit::Enroll) -> Result<ReactionInterest, Status> {
    use proto::reaction_edit::enroll::Members;

    let id = reaction_id(&enroll.id).ok_or_else(invalid_reaction_id)?;
    let told = enroll.members.as_ref().map(|members| match members {
        Members::EveryPlace(_) => Reach::Everything,
        members => Reach::To(members),
    });
    let members = match limit_of("enroll.members", told).map_err(field_refused)? {
        Some(Members::Places(places)) => {
            let unique: BTreeSet<_> = places.place.iter().map(|place| place.to_vec()).collect();
            if !submit_step::all_distinct(unique.len(), places.place.len()) { return Err(invalid("reaction member places must be distinct")); }
            Some(Selector::Places(unique))
        }
        Some(Members::Family(family)) => Some(Selector::Family(family.to_vec())),
        Some(Members::EveryPlace(_)) | None => None,
    };
    let range = enroll.range.as_ref().map(|range| {
        let start = present("enroll.range.start", range.start).map_err(field_refused)?;
        KeyHashRange::new(start, range.end).ok_or_else(|| invalid("invalid reaction hash range"))
    }).transpose()?;
    ReactionInterest::new(id, super::table(enroll.table.as_ref())?, members, range)
        .map_err(|_| invalid("invalid reaction enrollment"))
}

/// The interest of an enrollment that names a key. Its lanes divide the key hashes, so it has no range of them.
fn keyed_interest(enroll: &proto::reaction_edit::EnrollKeyed) -> Result<ReactionInterest, Status> {
    let ordinary = enroll.enrollment.as_ref().ok_or_else(|| invalid("missing keyed enrollment"))?;
    if ordinary.range.is_some() { return Err(invalid("a keyed enrollment cannot include an ordinary reaction range")); }
    let interest = ordinary_interest(ordinary)?;
    let key = super::changes::keyed::key_selector(enroll.key.as_ref())?;
    let count = super::changes::keyed::lane_count(enroll.lane_count)?;
    ReactionInterest::new_keyed(interest.id, interest.table, interest.members, key, count)
        .map_err(|_| invalid("invalid keyed reaction enrollment"))
}

fn invalid_reaction_id() -> Status { invalid("a reaction id must be a nonzero UUID") }

pub fn reaction_from_wire(wire: &proto::ReactionEdit) -> Result<ReactionMutation, Status> {
    use proto::reaction_edit::Edit;

    let id = |bytes: &[u8]| reaction_id(bytes).ok_or_else(invalid_reaction_id);
    let edit = match wire.edit.as_ref().ok_or_else(|| invalid("missing reaction edit"))? {
        Edit::Enroll(enroll) => ReactionMutation::Enroll(ordinary_interest(enroll)?),
        Edit::Withdraw(withdraw) => ReactionMutation::Withdraw {
            id: id(&withdraw.id)?,
            owed: owed_from_wire(withdraw.owed)?,
        },
        Edit::Advance(advance) => ReactionMutation::Advance {
            interest: id(&advance.id)?, place: advance.place.to_vec(), event: id(&advance.event_id)?,
            through: Version(advance.through.ok_or_else(|| invalid("missing consumed reaction position"))?),
            lost: advance.lost.as_ref().map(super::changes::keyed::lost_history).transpose()?,
        },
        Edit::EnrollKeyed(enroll) => ReactionMutation::Enroll(keyed_interest(enroll)?),
        Edit::Repartition(repartition) => ReactionMutation::Repartition {
            id: id(&repartition.id)?,
            expected_generation: Version(repartition.expected_generation.ok_or_else(|| invalid("missing expected layout generation"))?),
            lane_count: super::changes::keyed::lane_count(repartition.lane_count)?,
        },
        Edit::Lane(lane) => ReactionMutation::Lane(super::changes::keyed::lane_edit(lane)?),
    };
    edit.check().map_err(|_| invalid("invalid reaction edit"))?;
    Ok(edit)
}

pub fn global_key(bytes: &[u8]) -> Result<Vec<u8>, Status> {
    if !submit_step::key_sized(bytes.len(), model::MAX_KEY_BYTES) {
        return Err(invalid("a named global has a nonempty bounded key"));
    }
    Ok(bytes.to_vec())
}

pub fn expect_global_from_wire(wire: &proto::ExpectGlobal) -> Result<Guard, Status> {
    let record = wire.record.as_ref().ok_or_else(|| invalid("a global expectation names a record"))?;
    Ok(Guard::Global {
        record: global_ref_from_wire(record)?,
        generation: Version(present("expect_global.generation", wire.generation).map_err(field_refused)?),
    })
}

pub fn global_ref_from_wire(wire: &proto::GlobalRef) -> Result<GlobalRef, Status> {
    use proto::global_ref::Record;
    match wire.record.as_ref() {
        Some(Record::Definition(def)) => Ok(GlobalRef::Definition(super::table(def.table.as_ref())?)),
        Some(Record::Named(named)) => Ok(GlobalRef::Named(global_key(&named.key)?)),
        None => Err(invalid("a global reference names a record")),
    }
}

pub fn global_ref_to_wire(record: &GlobalRef) -> Result<proto::GlobalRef, Status> {
    use proto::{GlobalRef as Wire, global_ref::{Definition, Named, Record}};
    let record = match record {
        GlobalRef::Definition(table) => Record::Definition(Definition { table: Some(table_to_wire(table)) }),
        GlobalRef::Named(key) => Record::Named(Named { key: global_key(key)?.into() }),
    };
    Ok(Wire { record: Some(record) })
}

fn expect_to_wire(record: &GlobalRef, generation: Version) -> Result<proto::ExpectGlobal, Status> {
    Ok(proto::ExpectGlobal { record: Some(global_ref_to_wire(record)?), generation: Some(generation.0) })
}

/// Encode a typed submission as one complete Data Submit request.
///
/// The database ID identifies the routed database and must match the log identity in `submit`.
/// The primary and alternative arms share one Arrow stream per table, with a row ordinal for each put.
/// Literal values determine the Arrow column types, and commit terms travel with their put for the writer to resolve.
/// The writer checks the request against the definitions at ordering and authorizes it under the authenticated caller.
/// Pass the generation returned by a speculative read to bind the write to that head generation.
///
/// Returns InvalidRequest for a mismatched log identity, unencodable rows or an internal expiry sweep.
pub fn submit_to_wire(
    submit: &Submit, database: DatabaseId, name: &str, writer_epoch: Option<u64>,
    basis_generation: Option<SpeculativeGeneration>,
) -> Result<proto::SubmitRequest, Status> {
    if !submit_step::same_log(&submit.database_id, &LogId::of(database).bytes()) {
        return Err(invalid("a typed submission must bind the routed database log"));
    }

    let (guards, expect_global) = premises_to_wire(&submit.guards)?;
    let mut puts = BTreeMap::new();
    let mutations = mutations_to_wire(&submit.ops, &mut puts)?;
    let alternative = submit.alternative.as_ref().map(|alternative| Ok::<_, Status>(proto::Alternative {
        condition: Some(condition_to_wire(&alternative.condition)?),
        on_false: mutations_to_wire(&alternative.on_false, &mut puts)?,
    })).transpose()?;
    let rows = puts.into_iter().map(|(table, puts)| {
        Ok(proto::TableRows { table: Some(table_to_wire(table)), arrow_ipc: put_rows_to_wire(table, puts)? })
    }).collect::<Result<_, Status>>()?;
    let within = submit.within.map_or_else(proto::HistoryWindow::open, window_to_wire);

    Ok(proto::SubmitRequest {
        fence_lineage: submit.fence_lineage.as_ref().map(|name| name.as_str().to_owned()),
        blinding: submit.blinding.map(|blinding| Bytes::copy_from_slice(blinding.expose())),
        custody_edep: None,
        client_admission_tag: None,
        generation_lease: Bytes::new(),
        database: name.to_owned(),
        database_id: Bytes::copy_from_slice(&database.0),
        bound: Some(proto::submit_request::Bound::of(writer_epoch)),
        basis_generation: basis_generation.map(speculative_generation_to_wire),
        retry_identity: Some(retry_key_to_wire(&submit.retry_key)),
        conditions: submit_step::condition_count(guards.len(), expect_global.len()),
        guards,
        expect_global,
        mutations,
        alternative,
        within: Some(within),
        rows,
        dedicated_turn: None,
        reserve_dedicated_turn_before_micros: None,
        report_work: false,
        require_keeper_quorum: false,
        fence_claims: Vec::new(),
        incarnation: Some(proto::submit_request::Incarnation::of(None)),
        expect_epochs: None,
    })
}

/// The guards of a submission, and the globals that it expects. The wire lists the two apart.
pub(super) fn premises_to_wire(stated: &[Guard]) -> Result<(Vec<proto::Guard>, Vec<proto::ExpectGlobal>), Status> {
    let (mut guards, mut globals) = (Vec::new(), Vec::new());
    for guard in stated {
        match guard {
            Guard::Global { record, generation } => globals.push(expect_to_wire(record, *generation)?),
            guard => guards.push(guard_to_wire(guard)?),
        }
    }
    Ok((guards, globals))
}

fn window_to_wire(window: HistoryWindow) -> proto::HistoryWindow {
    let (not_before, before) = match window {
        HistoryWindow::NotBefore(at) => (Some(at.0), None),
        HistoryWindow::Before(at) => (None, Some(at.0)),
        HistoryWindow::Between { not_before, before } => (Some(not_before.0), Some(before.0)),
    };
    proto::HistoryWindow::between(not_before, before)
}

pub(super) fn condition_to_wire(condition: &Condition) -> Result<proto::alternative::Condition, Status> {
    use proto::alternative::Condition as Wire;

    Ok(match condition {
        Condition::Guards(group) => Wire::Guards(proto::AssertionGroup {
            guards: group.guards().iter().map(guard_to_wire).collect::<Result<_, _>>()?,
        }),
        Condition::RequireUnique(condition) => Wire::RequireUnique(unique_to_wire(condition)),
        Condition::ScopedUnique(condition) => Wire::ScopedUnique(scoped_unique_to_wire(condition)),
        Condition::RequireUniqueAll(group) => Wire::RequireUniqueAll(proto::UniqueGroup {
            tuples: group.tuples().iter().map(unique_to_wire).collect(),
        }),
        Condition::AdmittedBoundFit(condition) => Wire::AdmittedBoundFit(proto::AdmittedBoundFit {
            groups: condition.groups().map(super::bound_group_to_wire).collect(),
        }),
        Condition::Adds(group) => Wire::Adds(adds_to_wire(group)?),
    })
}

fn adds_to_wire(group: &BoundedAddGroup) -> Result<proto::BoundedAddGroup, Status> {
    if group.procedure_digest().is_some() {
        return Err(invalid("procedure requires shard-local dispatch"));
    }
    Ok(proto::BoundedAddGroup { adds: group.adds().iter().map(add_to_wire).collect() })
}

fn scoped_unique_to_wire(condition: &ScopedUnique) -> proto::ScopedUnique {
    let held = condition.held();
    proto::ScopedUnique {
        table: Some(table_to_wire(condition.table())),
        index: condition.index().into(),
        scope: condition.scope().to_vec().into(),
        held_log: held.map(|(cut, _)| cut.log.bytes().to_vec().into()).unwrap_or_default(),
        held_through: submit_step::held_through(held.map(|(cut, _)| cut.through.0)),
        tuples: held.into_iter().flat_map(|(_, tuples)| tuples).map(scoped_tuple_to_wire).collect(),
    }
}

fn scoped_tuple_to_wire(tuple: &ScopedTuple) -> proto::scoped_unique::Tuple {
    proto::scoped_unique::Tuple {
        values: tuple.values.iter().map(super::value_to_wire).collect(),
        holders: tuple.holders.iter().map(|holder| carried::holder_message(HolderRow {
            id: holder.id.clone().into(),
            database: holder.database.to_vec().into(),
            position: holder.position,
            valid_from: holder.valid_from,
            valid_to: holder.valid_to,
            custody: holder.custody.to_vec().into(),
        })).collect(),
        final_holders: tuple.final_holders.iter().map(|holder| proto::scoped_unique::FinalHolder {
            id: holder.id.clone().into(),
            custody: holder.custody.to_vec().into(),
        }).collect(),
    }
}

fn generation_unit_to_wire(unit: GenerationUnit) -> proto::GenerationUnit {
    let unit = Unit { protection: unit.protection, generation: unit.generation };
    let UnitForm { protection, generation } = unit_form(&unit);
    proto::GenerationUnit { protection: Bytes::copy_from_slice(protection), generation }
}

fn hold_to_wire(hold: &rtdb_typed::submit::Hold) -> Result<proto::Hold, Status> {
    let at = match &hold.at {
        HoldAt::Place(place) => Placement::At(place),
        HoldAt::Source => Placement::Source,
    };
    let at = match placed(Some(at)).map_err(field_refused)? {
        Placement::At(place) => proto::hold::At::Place(Bytes::copy_from_slice(place)),
        Placement::Source => proto::hold::At::SourcePlace(proto::Empty {}),
    };
    let on = hold.on.iter().map(|(unit, held)| proto::hold::On {
        unit: Bytes::copy_from_slice(unit), stands: Some(*held == HeldUnit::Stands),
    }).collect();
    let rows = hold.rows.iter().map(|(table, id)| proto::hold::Row {
        table: Some(table_to_wire(table)), id: Bytes::copy_from_slice(id),
    }).collect();
    Ok(proto::Hold { id: Bytes::copy_from_slice(&hold.id), at: Some(at), on, rows, listed: None }.counted())
}

fn mutations_to_wire<'a>(
    mutations: &'a [Mutation], puts: &mut BTreeMap<&'a TableName, Vec<rows::SubmitRow>>,
) -> Result<Vec<proto::Mutation>, Status> {
    mutations.iter().map(|mutation| mutation_to_wire(mutation, puts)).collect()
}

/// Each kind of mutation has its place here, so a new one has to say how it is sent.
pub(super) fn mutation_to_wire<'a>(
    mutation: &'a Mutation, puts: &mut BTreeMap<&'a TableName, Vec<rows::SubmitRow>>,
) -> Result<proto::Mutation, Status> {
    let op = match mutation {
        Mutation::PrepareIndex { def, lease } => return Ok(prepare_index_to_wire(def, lease)),
        Mutation::Put { table, row } => return put_to_wire(table, row, None, puts),
        Mutation::PutBound { table, row, bindings } => return put_to_wire(table, row, Some(bindings.as_slice()), puts),
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::DropTable { .. } =>
            table_op(mutation),
        Mutation::InstantSeries(_) | Mutation::Delete { .. } | Mutation::Delta(_) | Mutation::Add(_)
        | Mutation::RowDeadline(_) | Mutation::Retract { .. } => row_op(mutation),
        Mutation::Fence(_) | Mutation::RequireUnique(_) | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) =>
            premise_op(mutation),
        Mutation::Erase(_) | Mutation::Reaction(_) | Mutation::SetGlobal { .. } | Mutation::Observe(_) => checked_op(mutation)?,
        Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) | Mutation::ExpireIndexStage(_) => None,
    };
    let op = op.ok_or_else(|| invalid("a maintenance operation requires the writer's maintenance port"))?;
    Ok(proto::Mutation { op: Some(op), bound_debits: Vec::new() })
}

/// The operations that define a table or drop it.
fn table_op(mutation: &Mutation) -> Option<proto::mutation::Op> {
    use proto::mutation::Op;

    Some(match mutation {
        Mutation::Define(def) => Op::Define(definition_to_wire(def, None)),
        Mutation::DefineGoverned { def, visibility } => Op::Define(definition_to_wire(def, Some(&visibility.column))),
        Mutation::DefineWithCoverage { def, visibility, uncovered_fields } => Op::Define(
            super::definition_with_coverage_to_wire(def, visibility.as_ref().map(|v| v.column.as_str()), uncovered_fields),
        ),
        Mutation::DropTable { table, permit } => Op::DropTable(proto::DropTable {
            table: Some(table_to_wire(table)),
            permit_digest: Bytes::copy_from_slice(permit),
        }),
        _ => return None,
    })
}

/// The operations on one row beside a put.
fn row_op(mutation: &Mutation) -> Option<proto::mutation::Op> {
    use proto::mutation::Op;

    Some(match mutation {
        Mutation::InstantSeries(edit) => Op::InstantSeries(super::instant_edit_to_wire(edit)),
        Mutation::Delete { table, place, id, units } => Op::DeleteRow(proto::Delete { row: Some(row_id(table, place, id)), units: units_to_wire(units) }),
        Mutation::Delta(d) => Op::Delta(proto::FieldDelta {
            table: Some(table_to_wire(&d.table)), place: Bytes::copy_from_slice(&d.place),
            id: Bytes::copy_from_slice(&d.id), column: d.column.clone(), delta: Some(d.delta),
            min_bound: d.min_bound, max_bound: d.max_bound,
        }),
        Mutation::Add(add) => Op::Add(add_to_wire(add)),
        Mutation::RowDeadline(deadline) => Op::RowDeadline(deadline_to_wire(deadline)),
        Mutation::Retract { table, place, id, from, to, units } => {
            let bound = |limit| Some(crate::carried::bound_message(limit));
            Op::Retract(proto::Retract { row: Some(row_id(table, place, id)), from: bound(*from), to: bound(*to), units: units_to_wire(units) })
        }
        _ => return None,
    })
}

/// The operations on fences, unique tuples and owner counters.
fn premise_op(mutation: &Mutation) -> Option<proto::mutation::Op> {
    use proto::mutation::Op;

    Some(match mutation {
        Mutation::Fence(write) => super::fences::mutation_to_wire(write),
        Mutation::RequireUnique(condition) => Op::RequireUnique(unique_to_wire(condition)),
        Mutation::AddOwnerCounter(add) => Op::AddOwnerCounter(super::owner_counter::add_to_wire(add)),
        Mutation::SettleOwnerCounter(settlement) => Op::SettleOwnerCounter(super::owner_counter::settlement_to_wire(settlement)),
        _ => return None,
    })
}

/// The operations whose wire form can be refused.
fn checked_op(mutation: &Mutation) -> Result<Option<proto::mutation::Op>, Status> {
    use proto::mutation::Op;

    Ok(Some(match mutation {
        Mutation::Erase(erase) => Op::Erase(erase_to_wire(erase)?),
        Mutation::Reaction(edit) => Op::Reaction(reaction_to_wire(edit)?),
        Mutation::SetGlobal { key, value_digest } => Op::SetGlobal(proto::SetGlobal {
            key: global_key(key)?.into(), value_digest: Bytes::copy_from_slice(value_digest),
        }),
        Mutation::Observe(observation) => Op::Observe(guard_to_wire(observation)?),
        _ => return Ok(None),
    }))
}

/// A put, whose row goes to the stream of its table and is named by its ordinal there.
fn put_to_wire<'a>(
    table: &'a TableName, row: &PutRow, bindings: Option<&[BindingRef]>, puts: &mut BTreeMap<&'a TableName, Vec<rows::SubmitRow>>,
) -> Result<proto::Mutation, Status> {
    use proto::mutation::Op;

    let rows = puts.entry(table).or_default();
    let ordinal = submit_step::put_ordinal(rows.len()).ok_or_else(|| invalid("a submit has too many puts in one table"))?;
    let generation_units: Vec<_> = row.units.iter().filter_map(|unit| GenerationUnit::from_unit(unit))
        .map(generation_unit_to_wire).collect();
    if !submit_step::units_fit(generation_units.len(), model::MAX_ROW_UNITS) {
        return Err(invalid("a put exceeds its generation unit cap"));
    }
    let (image, terms) = put_image(row)?;
    rows.push(image);
    let put = proto::Put { table: Some(table_to_wire(table)), row: Some(ordinal), terms, generation_units };
    let op = match bindings {
        Some(bindings) => Op::PutBound(proto::PutBound {
            carrier: Some(put),
            bindings: bindings.iter().map(super::append::binding_ref_to_wire).collect(),
        }),
        None => Op::Put(put),
    };
    Ok(proto::Mutation { op: Some(op), bound_debits: bound_debits_to_wire(&row.bound_debits) })
}

fn erase_to_wire(erase: &EraseUnits) -> Result<proto::EraseUnits, Status> {
    Ok(proto::EraseUnits {
        units: erase.units.iter().filter(|unit| GenerationUnit::from_unit(unit).is_none())
            .map(|unit| Bytes::copy_from_slice(unit)).collect(),
        generation_units: erase.units.iter().filter_map(|unit| GenerationUnit::from_unit(unit))
            .map(generation_unit_to_wire).collect(),
        permit_digest: Bytes::copy_from_slice(&erase.permit),
        spared: Some(match reach(erase.hold.as_ref()) {
            Reach::Everything => proto::erase_units::Spared::NoHold(proto::Empty {}),
            Reach::To(hold) => proto::erase_units::Spared::Hold(hold_to_wire(hold)?),
        }),
        requested_micros: erase.requested_at.map(|at| at.0),
        listed: None,
    }.counted())
}

fn bound_debits_to_wire(debits: &rtdb_typed::submit::BoundDebits) -> Vec<proto::BoundDebit> {
    use rtdb_typed::submit::BoundDisposition;
    debits.entries().iter().map(|debit| proto::BoundDebit {
        group: Some(super::bound_group_to_wire(&debit.group)),
        disposition: match debit.disposition {
            BoundDisposition::Refuse => proto::BoundDisposition::Refuse as i32,
            BoundDisposition::OweDebt => proto::BoundDisposition::OweDebt as i32,
        },
    }).collect()
}

fn unique_to_wire(condition: &UniqueCondition) -> proto::UniqueCondition {
    proto::UniqueCondition {
        table: Some(table_to_wire(&condition.table)),
        index: condition.index.clone(),
        place: Bytes::copy_from_slice(&condition.place),
        values: condition.values.iter().map(super::value_to_wire).collect(),
    }
}

fn units_to_wire(units: &BTreeSet<Vec<u8>>) -> Vec<Bytes> {
    units.iter().map(|unit| Bytes::copy_from_slice(unit)).collect()
}

fn row_id(table: &TableName, place: &[u8], id: &[u8]) -> proto::RowId {
    proto::RowId {
        table: Some(table_to_wire(table)),
        id: Bytes::copy_from_slice(id),
        place: Bytes::copy_from_slice(place),
    }
}

fn add_to_wire(add: &BoundedAdd) -> proto::BoundedAdd {
    proto::BoundedAdd {
        table: Some(table_to_wire(&add.table)),
        place: Bytes::copy_from_slice(&add.place),
        id: Bytes::copy_from_slice(&add.id),
        column: add.column.clone(),
        delta: Some(add.delta),
        min: Some(add.min),
        max: Some(add.max),
        overflow: match add.overflow {
            Overflow::Clamp => proto::Overflow::Clamp,
            Overflow::Refuse => proto::Overflow::Refuse,
        } as i32,
        expires_at_micros: add.expires,
        units_on_create: add.units_on_create.iter().map(|unit| Bytes::copy_from_slice(unit)).collect(),
        bound_debits: bound_debits_to_wire(&add.bound_debits),
        bindings: add.bindings.iter().map(super::append::binding_ref_to_wire).collect(),
    }
}

fn deadline_to_wire(deadline: &RowDeadlineEdit) -> proto::RowDeadlineEdit {
    use proto::row_deadline_edit::{Cancel, Edit as Wire, Move, MoveAtCommit, SetMinimum};

    let key = &deadline.address.key;
    let edit = match deadline.edit {
        Edit::Set { at_micros } => Wire::SetAtMicros(at_micros),
        Edit::Move { event_id, at_micros } => Wire::Move(Move {
            event_id: Bytes::copy_from_slice(event_id.as_bytes()), at_micros: Some(at_micros),
        }),
        Edit::Cancel { event_id } => Wire::Cancel(Cancel { event_id: Bytes::copy_from_slice(event_id.as_bytes()) }),
        Edit::SetAtCommit { plus_micros } => Wire::SetAtCommitTimePlusMicros(plus_micros),
        Edit::MoveAtCommit { event_id, plus_micros } => Wire::MoveAtCommit(MoveAtCommit {
            event_id: Bytes::copy_from_slice(event_id.as_bytes()), commit_time_plus_micros: Some(plus_micros),
        }),
        Edit::SetMinimum { at_micros, plus_micros } => Wire::SetMinimum(SetMinimum {
            at_micros: Some(at_micros), commit_time_plus_micros: Some(plus_micros),
        }),
    };
    proto::RowDeadlineEdit {
        address: Some(proto::RowDeadlineAddress {
            table: Some(proto::Table { schema: key.table.schema.clone(), name: key.table.table.clone() }),
            row_key: key.bytes.clone(),
            purpose: deadline.address.role.clone(),
        }),
        edit: Some(edit),
    }
}

fn put_image(row: &PutRow) -> Result<(rows::SubmitRow, Vec<proto::CommitTerm>), Status> {
    let (columns, mut terms) = put_columns(row)?;
    let valid_from = literal(model::VALID_FROM, row.valid_from, &mut terms);
    let valid = ValidTime {
        from: submit_step::valid_start(valid_from, ValidTime::ALWAYS.from),
        to: literal(model::VALID_TO, row.valid_to, &mut terms),
    };
    let expires = literal(model::EXPIRES, row.expires, &mut terms);
    let units = row.units.iter().filter(|unit| GenerationUnit::from_unit(unit).is_none()).cloned().collect();
    let image = Row { id: row.id.clone(), place: row.place.clone(), units, valid, expires, columns };
    Ok((rows::SubmitRow { row: image, valid_from }, terms))
}

/// The literal columns of a put, and the terms that its commit fills in.
fn put_columns(row: &PutRow) -> Result<(BTreeMap<String, Value>, Vec<proto::CommitTerm>), Status> {
    use proto::commit_term::Term as Wire;

    let (mut columns, mut terms) = (BTreeMap::new(), Vec::new());
    for (column, term) in &row.columns {
        if !model::declared_identifier(column) {
            return Err(invalid("a put field must have a declared column name"));
        }
        match term {
            Term::Value(value) => { columns.insert(column.clone(), value.clone()); }
            Term::CommitTime { plus_micros } => terms.push(commit_term(column, Wire::CommitTimePlusMicros(*plus_micros))),
            Term::CommitPosition => terms.push(commit_term(column, Wire::CommitPosition(proto::Empty {}))),
        }
    }
    Ok((columns, terms))
}

fn commit_term(column: &str, term: proto::commit_term::Term) -> proto::CommitTerm {
    proto::CommitTerm { column: column.to_owned(), term: Some(term) }
}

/// The literal time of a put, if it states one. A time that its commit gives becomes a term.
fn literal(column: &str, instant: Option<Instant>, terms: &mut Vec<proto::CommitTerm>) -> Option<i64> {
    match instant {
        None => None,
        Some(Instant::At(at)) => Some(at),
        Some(Instant::CommitTime { plus_micros }) => {
            terms.push(commit_term(column, proto::commit_term::Term::CommitTimePlusMicros(plus_micros)));
            None
        }
    }
}

pub(super) fn put_rows_to_wire(table: &TableName, puts: Vec<rows::SubmitRow>) -> Result<Bytes, Status> {
    let mut values = BTreeMap::<&str, Vec<&Value>>::new();
    for put in &puts {
        for (name, value) in &put.image().columns {
            values.entry(name).or_default().push(value);
        }
    }
    let columns = values.into_iter().map(|(name, values)| {
        let ty = column_type_of(&values)?;
        if !values.iter().all(|value| submit_step::cell_fits(value.is_null(), ty.admits(value))) {
            return Err(invalid("put values in one column must share a typed Arrow representation"));
        }
        Ok(ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None })
    }).collect::<Result<_, Status>>()?;
    let layout = TableDef {
        table: table.clone(), columns, indexes: Vec::new(), valid_mode: true.into(), expires: true, place_by: None,
        domain: None,
    };
    rows::encode_submit(&layout, puts)
}

/// The type of a column, by the first of its values that is not null.
fn column_type_of(values: &[&Value]) -> Result<ColumnType, Status> {
    let Some(value) = values.iter().copied().find(|value| !value.is_null()) else {
        return Ok(ColumnType::Binary);
    };
    match value {
        Value::Decimal { scale, .. } => ColumnType::decimal(u32::from(model::MAX_DECIMAL_PRECISION), u32::from(*scale))
            .ok_or_else(|| invalid("a put decimal needs a valid scale")),
        Value::Vector(vector) => submit_step::vector_dims(vector.len()).map(|dims| ColumnType::Vector { dims })
            .ok_or_else(|| invalid("a put vector is too wide")),
        Value::List(_) => list_type_of(values),
        Value::Struct(_) => struct_type_of(values),
        plain => number_type(plain).or_else(|| byte_type(plain)).ok_or_else(|| invalid("a put value has no column type")),
    }
}

/// The type of a value that is one number or flag.
fn number_type(value: &Value) -> Option<ColumnType> {
    match value {
        Value::Bool(_) => Some(ColumnType::Bool),
        Value::Int64(_) => Some(ColumnType::Int64),
        Value::Float64(_) => Some(ColumnType::Float64),
        Value::Timestamp(_) => Some(ColumnType::Timestamp),
        _ => None,
    }
}

/// The type of a value that is bytes, a text or a shape on the earth.
fn byte_type(value: &Value) -> Option<ColumnType> {
    match value {
        Value::Null | Value::Binary(_) => Some(ColumnType::Binary),
        Value::Utf8(_) => Some(ColumnType::Utf8),
        Value::Id(_) => Some(ColumnType::Id),
        Value::Point { .. } => Some(ColumnType::Point),
        Value::Geometry(_) => Some(ColumnType::Geometry),
        _ => None,
    }
}

fn list_type_of(values: &[&Value]) -> Result<ColumnType, Status> {
    let items = values.iter().flat_map(|value| match value {
        Value::List(items) => items.as_slice(),
        _ => &[],
    }).collect::<Vec<_>>();
    Ok(ColumnType::List(Box::new(column_type_of(&items)?)))
}

fn struct_type_of(values: &[&Value]) -> Result<ColumnType, Status> {
    let mut members = BTreeMap::<&str, Vec<&Value>>::new();
    for value in values {
        if let Value::Struct(fields) = value {
            for (name, field) in fields {
                members.entry(name).or_default().push(field);
            }
        }
    }
    Ok(ColumnType::Struct(members.into_iter().map(|(name, values)| {
        if !model::declared_identifier(name) {
            return Err(invalid("a struct member must have a declared name"));
        }
        Ok(FieldType { name: name.to_owned(), ty: column_type_of(&values)?, nullable: true })
    }).collect::<Result<_, Status>>()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::{changes::KeySelector, submit::PutRow};

    #[test]
    fn a_withdrawal_states_what_happens_to_work_still_owed() {
        use proto::reaction_edit::{Edit, withdraw::Owed};
        let id = uuid::Uuid::from_u128(74);
        for (owed, sent) in [(OwedWork::Refuse, Owed::Refuse), (OwedWork::GiveUp, Owed::GiveUp)] {
            let edit = ReactionMutation::Withdraw { id, owed };
            let wire = reaction_to_wire(&edit).unwrap();
            assert!(matches!(&wire.edit, Some(Edit::Withdraw(withdraw)) if withdraw.owed == sent as i32));
            assert_eq!(reaction_from_wire(&wire).unwrap(), edit);
        }
        for owed in [Owed::Unspecified as i32, 3] {
            let edit = Edit::Withdraw(proto::reaction_edit::Withdraw { id: Bytes::copy_from_slice(id.as_bytes()), owed });
            assert!(reaction_from_wire(&proto::ReactionEdit { edit: Some(edit) }).is_err());
        }
    }

    #[test]
    fn keyed_enrollment_is_encoded_with_an_explicit_validated_count() {
        use proto::reaction_edit::Edit;
        let id = uuid::Uuid::from_u128(74);
        let interest = ReactionInterest::new_keyed(id, TableName::new("app", "jobs").unwrap(), None,
            KeySelector::DeclaredColumn("tenant".into()), rtdb_typed::changes::lanes::LaneCount::try_from(16).unwrap()).unwrap();
        let expected = ReactionMutation::Enroll(interest);
        let wire = reaction_to_wire(&expected).unwrap();
        assert_eq!(reaction_from_wire(&wire).unwrap(), expected);
        let Some(Edit::EnrollKeyed(keyed)) = wire.edit else { panic!("expected a keyed enrollment"); };
        assert_eq!(keyed.key.as_ref().unwrap().by, Some(proto::change_key_selector::By::DeclaredColumn("tenant".into())));
        assert_eq!(keyed.lane_count, Some(16));
        for count in [None, Some(0), Some(3), Some(512)] {
            let edit = Edit::EnrollKeyed(proto::reaction_edit::EnrollKeyed { lane_count: count, ..keyed.clone() });
            assert!(reaction_from_wire(&proto::ReactionEdit { edit: Some(edit) }).is_err());
        }
        let enrollment = keyed.enrollment.unwrap();
        assert_eq!(enrollment.id.as_ref(), id.as_bytes());
        assert!(enrollment.range.is_none());
    }

    #[test]
    fn one_generation_attachment_uses_the_repeated_put_field() {
        let unit = GenerationUnit { protection: [4; 32], generation: 7 };
        let mutations = [Mutation::Put {
            table: TableName::new("app", "rows").unwrap(),
            row: PutRow {
                bound_debits: Default::default(),
                id: b"one".to_vec(),
                place: b"here".to_vec(),
                units: [unit.to_unit()].into(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: BTreeMap::new(),
            },
        }];
        let wire = mutations_to_wire(&mutations, &mut BTreeMap::new()).unwrap();
        let Some(proto::mutation::Op::Put(put)) = &wire[0].op else {
            panic!("expected a put");
        };
        assert_eq!(put.generation_units, vec![generation_unit_to_wire(unit)]);
    }
}
