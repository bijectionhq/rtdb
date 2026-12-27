//! A transaction's canonical request as the tx outcome/retry family encodes it: the `rtdb.tx.GuardedWrite` message.
//!
//! The encoding is canonical: [`guarded_write`] writes a request's required features ascending and distinct and a row's
//! cells in name order, and a decoder's caller ([`GuardedWrite::decode_canonical_request`]) refuses
//! bytes that do not re-encode to themselves.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod request_step;

use std::{collections::{BTreeMap, BTreeSet}, ops::ControlFlow};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod canonical;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept_arm;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed;
mod recorded;
pub use canonical::CanonicalRequest;
pub(crate) use kept_arm::Answered;
pub use kept_arm::SubmissionKind;
pub use recorded::{Recorded, RecordedRequest, RecordedSubmission};

use {
    rtdb_fold_persisted::{meta::{CountRange, GroupedCount, HistoryAccess, IndexDefinition}, said_limits::{self, Ends, EndsTold}},
    rtdb_domain::scope::ScopeTagColumn,
};
use prost::Message as _;
use rtdb_domain::claim::evidence::Claim;
use rtdb_value::{error::{Anomaly, Result}, id::Place, ordered::StructFields, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};

use rtdb_tx_contract::proto;
use super::{
    array, cut, cut_of, each_once, entity_id, entity_id_of, interval, interval_of, invalid, kept_fields::{self, CountFields, WindowEnds, WriteFields, WriteRow}, placement, placement_of, required,
    table_of, table_ref, typed, value, value_of,
};
use crate::errors::invalid_record;
use crate::model::{
    AdapterSubmission, CatalogEffect, Cell, ClientAdmission, Declaration, Effects, Guard, GuardedWrite, PlacedEntity,
    Row, RowEffect, SideIndexDeclaration, Version, When, Window,
};
use rtdb_tx_contract::valid_time::{ValidTime, ValidTimeBound};

/// `request`'s message: everything but what its canonical bytes leave out (its anchor, which precedes the message,
/// and the fingerprint and memory a session attaches).
pub(crate) fn guarded_write(request: &GuardedWrite) -> proto::GuardedWrite {
    let require = if request.require.is_sorted_by(|left, right| left < right) {
        request.require.clone()
    } else {
        request.require.iter().collect::<BTreeSet<_>>().into_iter().cloned().collect()
    };
    kept_fields::write_message(WriteRow {
        key: request.key.as_bytes().to_vec(),
        require,
        window: window(&request.window),
        guards: request.guards.iter().map(guard).collect(),
        then: effects(&request.then),
        otherwise: effects(&request.otherwise),
        requires: request.requires.iter().map(guard).collect(),
        adapter: request.adapter.as_ref().map(|adapter| proto::AdapterSubmission {
            principal: Some(adapter.principal.to_vec()),
            submit: Some(typed::submit(&adapter.submit)),
            publication_manifest: adapter.publication_manifest.map(|digest| digest.to_vec()),
            publication_intent: adapter.publication_intent.map(|digest| digest.to_vec()),
            fences: super::fences::premises(&adapter.fences),
        }),
    })
}

/// The request `message` encodes, anchored at `Home` and carrying no fingerprint or memory of its own.
pub(crate) fn guarded_write_of(message: proto::GuardedWrite) -> Result<GuardedWrite> {
    let WriteFields { key, require, window, guards, then, otherwise, requires, adapter } = kept_fields::write(message);
    Ok(GuardedWrite {
        key: rtdb_domain::retry_identity::RetryIdentity::decode_ledger_bytes(&required(key, "a request's key")?)
            .map_err(|_| invalid("a request's key is not a valid retry identity"))?,
        require,
        window: window_of(required(window, "a request's window")?),
        guards: guards.into_iter().map(guard_of).collect::<Result<_>>()?,
        then: effects_of(required(then, "a request's then branch")?)?,
        otherwise: effects_of(required(otherwise, "a request's otherwise branch")?)?,
        requires: requires.into_iter().map(guard_of).collect::<Result<_>>()?,
        adapter: adapter.map(|adapter| {
            if !request_step::valid_publication(adapter.publication_intent.is_some(), adapter.publication_manifest.is_some()) {
                return Err(invalid("A publication intent requires a manifest"));
            }
            Ok(AdapterSubmission {
                principal: array(required(adapter.principal, "a submission's principal")?, "principal")?,
                work: None,
                append: Default::default(),
                span: None,
                submit: typed::submit_of(adapter.submit)?,
                custody_edep: None,
                decision: None,
                generation_lease: None,
                fences: super::fences::premises_of(adapter.fences)?,
                fence_gate: None,
                fence_admission: None,
                fence_read_count: None,
                fence_actor: None,
                publication_manifest: adapter.publication_manifest.map(|digest| array(digest, "publication manifest")).transpose()?,
                publication_intent: adapter.publication_intent.map(|digest| array(digest, "publication intent")).transpose()?,
                publication_settlement: None, publication_live_until: None,
                staged_unchanged: Default::default(),
                staged_absent: Default::default(),
                visibility: rtdb_domain::scope::DecisionScope::unrestricted(),
                witnesses: Default::default(), answers: Default::default(), answer_floor: Default::default(),
                turn: Default::default(), closed_ancestors: false, binding_retirement: None, binding_adoption: None, hold_family: None, looked_up: None, held_copies: None,
            })
        }).transpose()?,
        request_digest: None,
        request_memory: None, client_admission_tag: None, write_admission: None,
        anchor: Default::default(),
    })
}

fn window(window: &Window) -> proto::Window {
    kept_fields::window_message(WindowEnds {
        not_before: window.not_before.map(|time| time.0),
        before: window.before.map(|time| time.0),
    })
}

fn window_of(window: proto::Window) -> Window {
    let WindowEnds { not_before, before } = kept_fields::window(window);
    Window { not_before: not_before.map(Timestamp), before: before.map(Timestamp) }
}

fn count_range(range: &CountRange) -> proto::CountRange {
    let ends = Ends { lower: range.lower.clone(), upper: range.upper.clone(), valid_at: range.valid_at.map(|time| time.0) };
    kept_fields::count_message(table_ref(&range.table), range.index.clone(), ends, range.n)
}

fn count_range_of(range: Option<proto::CountRange>) -> Result<CountRange> {
    let CountFields { table, index, ends: EndsTold { lower, upper, valid_at }, n } = kept_fields::count(required(range, "a count range")?);
    Ok(CountRange {
        table: table_of(table)?,
        index: required(index, "a count range's index")?,
        lower: required(lower, "a count range's lower end")?,
        upper: required(upper, "a count range's upper end")?,
        valid_at: required(valid_at, "a count range's valid time")?.map(Timestamp),
        n: required(n, "a count range's bound")?,
    })
}

fn guard(guard: &Guard) -> proto::Guard {
    use proto::guard::{CountAtMost, Kind, Version as ProtoVersion, version::Expect};
    proto::Guard {
        kind: Some(match guard {
            Guard::Unchanged(claim) => Kind::Unchanged(claim.as_bytes().to_vec()),
            Guard::Version { table, id, valid_at, expect } => Kind::Version(ProtoVersion {
                table: Some(table_ref(table)),
                id: Some(entity_id(id)),
                valid_at: Some(said_limits::valid_at_message(valid_at.map(|time| time.0))),
                expect: Some(match expect {
                    Version::Absent => Expect::Absent(proto::Empty {}),
                    Version::Present => Expect::Present(proto::Empty {}),
                    Version::Written(basis) => Expect::Written(cut(*basis)),
                }),
            }),
            Guard::CountAtMost { range, when } => Kind::CountAtMost(CountAtMost {
                range: Some(count_range(range)),
                when: Some(request_step::wire_choice(matches!(when, When::After), proto::When::Before as i32, proto::When::After as i32)),
            }),
        }),
    }
}

fn guard_of(guard: proto::Guard) -> Result<Guard> {
    use proto::guard::{Kind, version::Expect};
    Ok(match required(guard.kind, "a guard's kind")? {
        Kind::Unchanged(claim) => Guard::Unchanged(Claim::from_bytes(claim)),
        Kind::Version(version) => Guard::Version {
            table: table_of(version.table)?,
            id: entity_id_of(version.id)?,
            valid_at: required(said_limits::valid_at(version.valid_at), "a version guard's valid time")?.map(Timestamp),
            expect: match required(version.expect, "a version guard's expectation")? {
                Expect::Absent(_) => Version::Absent,
                Expect::Present(_) => Version::Present,
                Expect::Written(basis) => Version::Written(cut_of(Some(basis))?),
            },
        },
        Kind::CountAtMost(count) => Guard::CountAtMost {
            range: count_range_of(count.range)?,
            when: match request_step::read_choice(
                required(count.when, "a count guard's side")?, proto::When::Before as i32, proto::When::After as i32,
            ) {
                Some(false) => When::Before,
                Some(true) => When::After,
                None => return Err(invalid("A tx outcome record names no guard side")),
            },
        },
    })
}

fn bound(bound: ValidTimeBound) -> proto::valid_time::Bound {
    use proto::valid_time::bound::Kind;
    proto::valid_time::Bound {
        kind: Some(match bound {
            ValidTimeBound::Instant(at) => Kind::Instant(at.0),
            ValidTimeBound::TransactionMicros(offset) => Kind::TransactionMicros(offset),
        }),
    }
}

fn bound_of(bound: Option<proto::valid_time::Bound>) -> Result<ValidTimeBound> {
    use proto::valid_time::bound::Kind;
    Ok(match required(required(bound, "a valid-time bound")?.kind, "a valid-time bound's kind")? {
        Kind::Instant(at) => ValidTimeBound::Instant(Timestamp(at)),
        Kind::TransactionMicros(offset) => ValidTimeBound::TransactionMicros(offset),
    })
}

/// The valid time that a request asks for, and `from_commit` where it asks for none.
fn valid_time(valid: Option<ValidTime>) -> proto::ValidTime {
    use proto::valid_time::{Kind, Relative};
    proto::ValidTime {
        kind: Some(match valid {
            None => Kind::FromCommit(proto::Empty {}),
            Some(ValidTime::Literal(literal)) => Kind::Literal(interval(literal)),
            Some(ValidTime::Relative { from, to }) => Kind::Relative(Relative { from: Some(bound(from)), to: Some(bound(to)) }),
        }),
    }
}

fn valid_time_of(valid: Option<proto::ValidTime>) -> Result<Option<ValidTime>> {
    use proto::valid_time::Kind;
    Ok(match required(required(valid, "a valid time")?.kind, "a valid time's kind")? {
        Kind::FromCommit(_) => None,
        Kind::Literal(literal) => Some(ValidTime::Literal(interval_of(Some(literal))?)),
        Kind::Relative(relative) => Some(ValidTime::Relative { from: bound_of(relative.from)?, to: bound_of(relative.to)? }),
    })
}

fn row(row: &Row) -> proto::RequestRow {
    use proto::request_cell::Kind;
    let cells: BTreeMap<_, _> = row.cells.iter().collect();
    proto::RequestRow {
        id: Some(entity_id(&row.id)),
        valid: Some(valid_time(row.valid)),
        cells: cells.into_iter().map(|(name, cell)| proto::RequestCell {
            name: Some(name.clone()),
            kind: Some(match cell {
                Cell::Value(literal) => Kind::Value(value_of(literal)),
                Cell::TxTime => Kind::TxTime(proto::Empty {}),
                Cell::TxBasis => Kind::TxBasis(proto::Empty {}),
            }),
        }).collect(),
    }
}

fn row_of(row: proto::RequestRow) -> Result<Row> {
    use proto::request_cell::Kind;
    let cells = each_once(row.cells, |cell| {
        let decoded = match required(cell.kind, "a cell's kind")? {
            Kind::Value(literal) => Cell::Value(value(Some(literal))?),
            Kind::TxTime(_) => Cell::TxTime,
            Kind::TxBasis(_) => Cell::TxBasis,
        };
        Ok((required(cell.name, "a cell's name")?, decoded))
    }, |cells: &StructFields<Cell>| cells.len(), "a row's cells")?;
    Ok(Row { id: entity_id_of(row.id)?, valid: valid_time_of(row.valid)?, cells })
}

fn placed(entity: &PlacedEntity) -> proto::PlacedEntity {
    proto::PlacedEntity { id: Some(entity_id(&entity.id)), locality: Some(entity_id(&entity.locality)) }
}

fn placed_of(entity: proto::PlacedEntity) -> Result<PlacedEntity> {
    Ok(PlacedEntity { id: entity_id_of(entity.id)?, locality: entity_id_of(entity.locality)? })
}

fn permit_of(permit: Option<Vec<u8>>) -> Result<Option<[u8; 32]>> {
    permit.map(|permit| array(permit, "erase permit digest")).transpose()
}

fn row_effect(effect: &RowEffect) -> proto::RowEffect {
    use proto::row_effect::{Delete, DeletePlaced, Erase, ErasePlaced, Kind, Put};
    let kind = match effect {
        RowEffect::Put { table, rows, if_absent } => Kind::Put(Put {
            table: Some(table_ref(table)), rows: rows.iter().map(row).collect(), if_absent: Some(*if_absent),
        }),
        RowEffect::Delete { table, ids, valid } => Kind::Delete(Delete {
            table: Some(table_ref(table)), ids: ids.iter().map(entity_id).collect(), valid: Some(valid_time(*valid)),
        }),
        RowEffect::DeletePlaced { table, rows, valid } => Kind::DeletePlaced(DeletePlaced {
            table: Some(table_ref(table)), rows: rows.iter().map(placed).collect(), valid: Some(valid_time(*valid)),
        }),
        RowEffect::Erase { table, ids, permit_digest } => Kind::Erase(Erase {
            table: Some(table_ref(table)), ids: ids.iter().map(entity_id).collect(), permit_digest: permit_digest.map(|digest| digest.to_vec()),
        }),
        RowEffect::ErasePlaced { table, rows, permit_digest } => Kind::ErasePlaced(ErasePlaced {
            table: Some(table_ref(table)), rows: rows.iter().map(placed).collect(), permit_digest: permit_digest.map(|digest| digest.to_vec()),
        }),
    };
    proto::RowEffect { kind: Some(kind) }
}

fn row_effect_of(effect: proto::RowEffect) -> Result<RowEffect> {
    use proto::row_effect::Kind;
    let ids = |ids: Vec<proto::EntityId>| ids.into_iter().map(|id| entity_id_of(Some(id))).collect::<Result<Vec<_>>>();
    let placed_rows = |rows: Vec<proto::PlacedEntity>| rows.into_iter().map(placed_of).collect::<Result<Vec<_>>>();
    Ok(match required(effect.kind, "a row effect's kind")? {
        Kind::Put(put) => RowEffect::Put {
            table: table_of(put.table)?,
            rows: put.rows.into_iter().map(row_of).collect::<Result<_>>()?,
            if_absent: required(put.if_absent, "a put's if-absent flag")?,
        },
        Kind::Delete(delete) => RowEffect::Delete {
            table: table_of(delete.table)?, ids: ids(delete.ids)?, valid: valid_time_of(delete.valid)?,
        },
        Kind::DeletePlaced(delete) => RowEffect::DeletePlaced {
            table: table_of(delete.table)?, rows: placed_rows(delete.rows)?, valid: valid_time_of(delete.valid)?,
        },
        Kind::Erase(erase) => RowEffect::Erase {
            table: table_of(erase.table)?, ids: ids(erase.ids)?, permit_digest: permit_of(erase.permit_digest)?,
        },
        Kind::ErasePlaced(erase) => RowEffect::ErasePlaced {
            table: table_of(erase.table)?, rows: placed_rows(erase.rows)?, permit_digest: permit_of(erase.permit_digest)?,
        },
    })
}

fn history_access(access: HistoryAccess) -> i32 {
    request_step::wire_choice(
        matches!(access, HistoryAccess::Archive), proto::HistoryAccess::Current as i32, proto::HistoryAccess::Archive as i32,
    )
}

fn history_access_of(access: i32) -> Result<HistoryAccess> {
    match request_step::read_choice(access, proto::HistoryAccess::Current as i32, proto::HistoryAccess::Archive as i32) {
        Some(false) => Ok(HistoryAccess::Current),
        Some(true) => Ok(HistoryAccess::Archive),
        None => Err(invalid("A tx outcome record names no history access")),
    }
}

fn declaration(change: &Declaration) -> proto::Declaration {
    proto::Declaration { kind: structure_kind(change).or_else(|| policy_kind(change)) }
}

fn index_definition(index: &IndexDefinition) -> proto::IndexDefinition {
    proto::IndexDefinition {
        name: Some(index.name.clone()), column: Some(index.column.clone()), additional_columns: index.additional_columns.clone(),
    }
}

fn side_index(side: &SideIndexDeclaration) -> proto::SideIndexDeclaration {
    proto::SideIndexDeclaration {
        name: Some(side.name.clone()),
        kind: Some(side.kind.as_str().to_owned()),
        columns: side.columns.clone(),
        partition_columns: side.partition_columns.clone(),
        spec: Some(side.spec.clone()),
        prepare: side.prepare.as_ref().map(|lease| super::typed::stage_lease(&lease.owner, lease.expires_at_micros)),
    }
}

fn grouped_count(rule: &GroupedCount) -> proto::GroupedCount {
    proto::GroupedCount {
        column: Some(rule.column.clone()),
        width: Some(said_limits::group_width_message(rule.prefix_bytes)),
        equals: rule.equals.iter().map(|(column, value)| proto::GroupEquals {
            column: Some(column.clone()), value: Some(value.clone()),
        }).collect(),
        valid_at: Some(said_limits::valid_at_message(rule.valid_at.map(|time| time.0))),
        n: Some(rule.n),
    }
}

/// The message of a declaration that carries a definition, and `None` for one that [`policy_kind`] writes.
fn structure_kind(change: &Declaration) -> Option<proto::declaration::Kind> {
    use proto::declaration::{Constraint, GroupedConstraint, Kind, Ttl};
    Some(match change {
        Declaration::Schema(columns) => Kind::Schema(rtdb_fold_persisted::history::logical_fields(columns)),
        Declaration::Index(index) => Kind::Index(index_definition(index)),
        Declaration::SideIndex(side) => Kind::SideIndex(side_index(side)),
        Declaration::Ttl(micros) => Kind::Ttl(Ttl { micros: *micros }),
        Declaration::Constraint { name, range } => Kind::Constraint(Constraint {
            name: Some(name.clone()), range: range.as_ref().map(count_range),
        }),
        Declaration::GroupedConstraint { name, rule } => Kind::GroupedConstraint(GroupedConstraint {
            name: Some(name.clone()), rule: Some(grouped_count(rule)),
        }),
        Declaration::Drop | Declaration::Visibility(_) | Declaration::SingleScopePerTx | Declaration::Erasable
            | Declaration::History(_) | Declaration::DropIndex(_) | Declaration::Place(_) => return None,
    })
}

/// The message of a declaration that names a policy, a class or an end, and `None` for one that [`structure_kind`] writes.
fn policy_kind(change: &Declaration) -> Option<proto::declaration::Kind> {
    use proto::declaration::Kind;
    Some(match change {
        Declaration::Drop => Kind::Drop(proto::Empty {}),
        Declaration::Visibility(visibility) => Kind::Visibility(visibility.column.clone()),
        Declaration::SingleScopePerTx => Kind::SingleScopePerTx(proto::Empty {}),
        Declaration::Erasable => Kind::Erasable(proto::Empty {}),
        Declaration::History(access) => Kind::History(history_access(*access)),
        Declaration::DropIndex(name) => Kind::DropIndex(name.clone()),
        Declaration::Place(class) => Kind::Place(placement(class)),
        Declaration::Schema(_) | Declaration::Index(_) | Declaration::SideIndex(_) | Declaration::Ttl(_)
            | Declaration::Constraint { .. } | Declaration::GroupedConstraint { .. } => return None,
    })
}

fn declaration_of(change: Option<proto::Declaration>) -> Result<Declaration> {
    let kind = required(required(change, "a declaration")?.kind, "a declaration's kind")?;
    match structure_of(kind)? {
        ControlFlow::Break(change) => Ok(change),
        ControlFlow::Continue(kind) => required(policy_of(kind)?, "a declaration's kind"),
    }
}

fn index_definition_of(index: proto::IndexDefinition) -> Result<IndexDefinition> {
    Ok(IndexDefinition {
        name: required(index.name, "an index's name")?,
        column: required(index.column, "an index's column")?,
        additional_columns: index.additional_columns,
    })
}

fn side_index_of(side: proto::SideIndexDeclaration) -> Result<SideIndexDeclaration> {
    Ok(SideIndexDeclaration {
        name: required(side.name, "a side index's name")?,
        kind: required(side.kind, "a side index's kind")?.parse().map_err(|_| invalid("A side index's kind is invalid"))?,
        columns: side.columns,
        partition_columns: side.partition_columns,
        spec: required(side.spec, "a side index's spec")?,
        prepare: side.prepare.map(|lease| super::typed::stage_lease_of(Some(lease))).transpose()?,
    })
}

fn grouped_constraint_of(constraint: proto::declaration::GroupedConstraint) -> Result<Declaration> {
    let rule = required(constraint.rule, "a grouped constraint's rule")?;
    let equals = each_once(rule.equals, |equal| Ok((
        required(equal.column, "a group equality's column")?, required(equal.value, "a group equality's value")?,
    )), BTreeMap::len, "a group's equalities")?;
    Ok(Declaration::GroupedConstraint {
        name: required(constraint.name, "a grouped constraint's name")?,
        rule: GroupedCount {
            column: required(rule.column, "a grouped count's column")?,
            prefix_bytes: required(said_limits::group_width(rule.width), "how much of a value names its group")?,
            equals,
            valid_at: required(said_limits::valid_at(rule.valid_at), "a grouped count's valid time")?.map(Timestamp),
            n: required(rule.n, "a grouped count's bound")?,
        },
    })
}

/// Reads what [`structure_kind`] writes, and hands on the kinds that [`policy_of`] reads.
fn structure_of(kind: proto::declaration::Kind) -> Result<ControlFlow<Declaration, proto::declaration::Kind>> {
    use proto::declaration::Kind;
    Ok(ControlFlow::Break(match kind {
        Kind::Schema(columns) => Declaration::Schema(rtdb_fold_persisted::history::logical_fields_of(columns)?),
        Kind::Index(index) => Declaration::Index(index_definition_of(index)?),
        Kind::SideIndex(side) => Declaration::SideIndex(side_index_of(side)?),
        Kind::Ttl(ttl) => Declaration::Ttl(ttl.micros),
        Kind::Constraint(constraint) => Declaration::Constraint {
            name: required(constraint.name, "a constraint's name")?,
            range: constraint.range.map(|range| count_range_of(Some(range))).transpose()?,
        },
        Kind::GroupedConstraint(constraint) => grouped_constraint_of(constraint)?,
        policy @ (Kind::Drop(_) | Kind::Visibility(_) | Kind::SingleScopePerTx(_) | Kind::Erasable(_)
            | Kind::History(_) | Kind::DropIndex(_) | Kind::Place(_)) => return Ok(ControlFlow::Continue(policy)),
    }))
}

/// Reads what [`policy_kind`] writes, and `None` for a kind that [`structure_of`] reads.
fn policy_of(kind: proto::declaration::Kind) -> Result<Option<Declaration>> {
    use proto::declaration::Kind;
    Ok(Some(match kind {
        Kind::Drop(_) => Declaration::Drop,
        Kind::Visibility(column) => Declaration::Visibility(ScopeTagColumn { column }),
        Kind::SingleScopePerTx(_) => Declaration::SingleScopePerTx,
        Kind::Erasable(_) => Declaration::Erasable,
        Kind::History(access) => Declaration::History(history_access_of(access)?),
        Kind::DropIndex(name) => Declaration::DropIndex(name),
        Kind::Place(class) => Declaration::Place(placement_of(Some(class))?),
        Kind::Schema(_) | Kind::Index(_) | Kind::SideIndex(_) | Kind::Ttl(_) | Kind::Constraint(_)
            | Kind::GroupedConstraint(_) => return Ok(None),
    }))
}

fn effects(branch: &Effects) -> proto::Effects {
    proto::Effects {
        catalog: branch.catalog.iter().map(|effect| match effect {
            CatalogEffect::Declare { table, change } => proto::CatalogEffect {
                table: Some(table_ref(table)), declare: Some(declaration(change)),
            },
        }).collect(),
        rows: branch.rows.iter().map(row_effect).collect(),
    }
}

fn effects_of(branch: proto::Effects) -> Result<Effects> {
    Ok(Effects {
        catalog: branch.catalog.into_iter().map(|effect| Ok(CatalogEffect::Declare {
            table: table_of(effect.table)?, change: declaration_of(effect.declare)?,
        })).collect::<Result<_>>()?,
        rows: branch.rows.into_iter().map(row_effect_of).collect::<Result<_>>()?,
    })
}

/// Precedes an anchored request's canonical encoding, followed by its anchor place's 4 bytes. Its first byte, `0xff`,
/// names wire type 7, which no protobuf key takes, so no `rtdb.tx.GuardedWrite` encoding begins with it.
pub(crate) const ANCHOR_CANONICAL: &[u8] = b"\xffrtdb.place.anchor.v1\0";

/// A canonical request's anchor place and the encoding that follows it: `Home` and the whole encoding unless it
/// begins with [`ANCHOR_CANONICAL`].
pub(crate) fn split_anchor(bytes: &[u8]) -> (Place, &[u8]) {
    match placed::split_place(ANCHOR_CANONICAL, bytes) {
        Some((place, rest)) => (Place::At(place), rest),
        None => (Place::Home, bytes),
    }
}

const CUSTODY_EDEP_CANONICAL: &[u8] = b"\xffrtdb.custody-edep.v1\0";

fn split_custody_edep(bytes: &[u8]) -> Result<(Option<u64>, &[u8])> {
    let (version, payload) = request_step::read_stamp(bytes, CUSTODY_EDEP_CANONICAL, 8).map_err(|()| invalid_record())?;
    let version = version.map(<[u8; 8]>::try_from).transpose().map_err(|_| invalid_record())?;
    Ok((version.map(u64::from_be_bytes), payload))
}

fn bind_custody_edep(payload: Vec<u8>, dependency: Option<u64>) -> Vec<u8> {
    request_step::custody_payload(CUSTODY_EDEP_CANONICAL, dependency.map(u64::to_be_bytes), payload)
}

// The optional v1 prefix precedes the protobuf body and follows any anchor and custody prefixes.
const CLIENT_ADMISSION_CANONICAL: &[u8] = b"\xffrtdb.client-admission.v1\0";

fn bind_client_admission(payload: Vec<u8>, tag: Option<[u8; 32]>) -> Vec<u8> {
    match tag {
        Some(tag) => [CLIENT_ADMISSION_CANONICAL, &tag, &payload].concat(),
        None => payload,
    }
}

fn bind_place(payload: Vec<u8>, anchor: Place) -> Vec<u8> {
    match anchor {
        Place::Home => payload,
        Place::At(place) => placed::bind(ANCHOR_CANONICAL, place, &payload),
    }
}

fn split_client_admission_tag(bytes: &[u8]) -> Result<(Option<&[u8; 32]>, &[u8])> {
    let (tag, payload) = request_step::read_stamp(bytes, CLIENT_ADMISSION_CANONICAL, 32).map_err(|()| invalid_record())?;
    Ok((tag.map(<&[u8; 32]>::try_from).transpose().map_err(|_| invalid_record())?, payload))
}

// The optional v2 prefix names the authenticated stable actor of a submit that writes a fence or adds to an owner counter,
// and its lineage name, which is empty without a fence write. It immediately precedes the protobuf body, so every other
// request keeps its exact bytes.
pub(crate) const FENCE_LINEAGE_CANONICAL: &[u8] = b"\xffrtdb.fence-lineage.v2\0";

/// The authenticated actor and its lineage name, before the frozen request body.
fn bind_fence_lineage(
    payload: Vec<u8>, actor: rtdb_typed_model::fence::FenceActor, lineage: Option<&rtdb_typed_model::fence::FenceLineageName>,
) -> Vec<u8> {
    let name = lineage.map_or(&[][..], |name| name.as_str().as_bytes());
    [FENCE_LINEAGE_CANONICAL, &actor.digest(), &[name.len() as u8], name, &payload].concat()
}

type BoundLineage = (rtdb_typed_model::fence::FenceActor, Option<rtdb_typed_model::fence::FenceLineageName>);

fn split_fence_lineage(bytes: &[u8]) -> Result<(Option<BoundLineage>, &[u8])> {
    let Some(named) = bytes.strip_prefix(FENCE_LINEAGE_CANONICAL) else {
        return Ok((None, bytes));
    };
    let (actor, named) = named.split_first_chunk::<32>().ok_or_else(invalid_record)?;
    let (&len, rest) = named.split_first().ok_or_else(invalid_record)?;
    let (name, payload) = rest.split_at_checked(usize::from(len)).ok_or_else(invalid_record)?;
    let name = (!name.is_empty()).then(|| {
        std::str::from_utf8(name).ok().and_then(rtdb_typed_model::fence::FenceLineageName::new).ok_or_else(invalid_record)
    }).transpose()?;
    Ok((Some((rtdb_typed_model::fence::FenceActor::new(*actor), name)), payload))
}

impl CanonicalRequest {
    pub fn decode(&self) -> Result<GuardedWrite> { GuardedWrite::decode_canonical_request(&self.0) }
}

impl GuardedWrite {
    pub fn logical_sha256(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(self.canonical_request()?.as_bytes()).into())
    }

    pub(crate) fn retry_fingerprint(&self, canonical: &CanonicalRequest) -> [u8; 32] {
        match self.request_digest {
            Some(intent) => crate::model::bind_client_admission_fingerprint(intent, self.client_admission_digest()),
            None => Sha256::digest(canonical.as_bytes()).into(),
        }
    }

    /// The fingerprint that a ledger keeps of this request when it is anchored at `anchor`.
    pub fn recorded_fingerprint(&self, anchor: Place) -> Result<[u8; 32]> {
        Ok(self.retry_fingerprint(&self.canonical_request_at(anchor)?))
    }

    pub fn canonical_request(&self) -> Result<CanonicalRequest> { self.canonical_request_at(self.anchor) }

    fn canonical_request_at(&self, anchor: Place) -> Result<CanonicalRequest> {
        if !self.cells_open() {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "A cell nests more deeply than a record can hold"));
        }
        let payload = guarded_write(self).encode_to_vec();
        let payload = match self.adapter.as_ref().filter(|submission| submission.submit.needs_actor())
            .map(|submission| (submission.fence_actor, submission.submit.fence_lineage.as_ref()))
        {
            Some((Some(actor), name)) => bind_fence_lineage(payload, actor, name),
            Some((None, _)) => return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "A fence lineage and an owner counter need their authenticated actor")),
            None => payload,
        };
        let payload = bind_client_admission(payload, self.client_admission_digest());
        let payload = bind_custody_edep(payload, self.adapter.as_ref().and_then(|submission| submission.custody_edep));
        Ok(CanonicalRequest(bind_place(payload, anchor)))
    }

    /// Whether a decoder reads back every cell the request writes. A cell lies six messages deep: branch, row effect, put,
    /// row, cell and value.
    fn cells_open(&self) -> bool {
        let Some(room) = super::nesting::Room::at(6) else { return false };
        self.then.rows.iter().chain(&self.otherwise.rows).all(|effect| match effect {
            RowEffect::Put { rows, .. } => rows.iter().flat_map(|row| row.cells.values()).all(|cell| match cell {
                Cell::Value(value) => super::nests_within(value, room),
                Cell::TxTime | Cell::TxBasis => true,
            }),
            RowEffect::Delete { .. } | RowEffect::DeletePlaced { .. } | RowEffect::Erase { .. } | RowEffect::ErasePlaced { .. } => true,
        })
    }

    /// Decode a request captured by an input log. The caller still resolves it
    /// at the writer's ordered prefix with the route's verified authority.
    pub fn decode_canonical_request(bytes: &[u8]) -> Result<Self> {
        let (anchor, payload) = split_anchor(bytes);
        let (cover, payload) = split_custody_edep(payload)?;
        let (tag, payload) = split_client_admission_tag(payload)?;
        let (fence_lineage, payload) = split_fence_lineage(payload)?;
        let mut request = Self::decode_write_payload(payload)?;
        request.anchor = anchor;
        if let Some(submission) = &mut request.adapter {
            let (actor, name) = fence_lineage.unzip();
            submission.submit.fence_lineage = name.flatten();
            submission.fence_actor = actor;
            if !submission.submit.fence_lineage_matches_writes() {
                return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "A fence write and its lineage name travel together"));
            }
        } else if fence_lineage.is_some() {
            return Err(invalid_record());
        }
        request.client_admission_tag = tag.map(|tag| ClientAdmission::Commitment(*tag));
        if cover.is_some() {
            request = request.with_custody_edep(cover)?;
        }
        if !request_step::canonical_bytes(request.canonical_request()?.as_bytes(), bytes) {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "The logged transaction request is not canonical"));
        }
        Ok(request)
    }

    fn decode_write_payload(payload: &[u8]) -> Result<Self> {
        if !request_step::payload_start(payload.first().copied()) { return Err(invalid_record()); }
        let message = proto::GuardedWrite::decode(payload)
            .map_err(|error| Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, error.to_string()))?;
        guarded_write_of(message).map_err(|error| {
            Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, error.message.unwrap_or_default())
        })
    }

    /// The bytes the batch is admitted against `U` with: the length of its canonical encoding.
    pub fn admission_bytes(&self) -> Result<u64> {
        if let Some((_, submit)) = self.adapter_submit() {
            submit.validate_unit_ids()?;
        }
        Ok(request_step::admission_bytes(self.canonical_request()?.as_bytes().len(), self.client_admission_payload_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_tx_contract::{receipt::Receipt, transaction_api::settlement::Outcome};
    use {rtdb_domain::{admission::client_tag::ClientAdmissionTag, retry_identity::RetryIdentity}, rtdb_value::{coord::Cut, id::{EntityId, TableRef}, value::Value}};

    #[test]
    fn a_request_holds_exactly_the_nesting_its_decoder_reads() {
        let nested = |depth: usize| {
            let value = (0..depth).fold(Value::I64(1), |inner, _| Value::Set(vec![inner]));
            GuardedWrite {
                key: RetryIdentity::perpetual([1; 16]).unwrap(), require: Vec::new(), window: Window::default(), guards: Vec::new(),
                then: Effects::rows(vec![RowEffect::Put {
                    table: TableRef::new("public", "items"), if_absent: false,
                    rows: vec![Row { id: EntityId::Integer(1), valid: None, cells: StructFields::from([("a".into(), Cell::Value(value))]) }],
                }]),
                otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None,
                client_admission_tag: None, write_admission: None, anchor: Place::Home,
            }
        };
        assert!(nested(47).canonical_request().unwrap().decode().is_ok());
        assert_eq!(nested(48).canonical_request().unwrap_err().code, crate::errors::TRANSACTION_ENCODING);
        assert!(proto::GuardedWrite::decode(guarded_write(&nested(48)).encode_to_vec().as_slice()).is_err());
    }

    #[test]
    fn a_request_says_that_it_asks_for_no_valid_time() {
        let asked = ValidTime::Relative { from: ValidTimeBound::Instant(Timestamp(3)), to: ValidTimeBound::TransactionMicros(9) };
        for valid in [None, Some(asked)] {
            assert_eq!(valid_time_of(Some(valid_time(valid))).unwrap(), valid);
        }
        assert!(valid_time_of(None).is_err(), "a lost interval is not the time from the commit on");
        assert!(valid_time_of(Some(proto::ValidTime { kind: None })).is_err());
    }

    #[test]
    fn standalone_request_and_receipt_round_trip_canonical_encoding() -> Result<()> {
        let key = RetryIdentity::bounded(Timestamp(9_000), [7; 16]).unwrap();
        let table = TableRef::new("public", "items");
        let row = Row {
            id: EntityId::String("r1".into()),
            valid: None,
            cells: StructFields::from([
                ("z".into(), Cell::Value(Value::I64(2))),
                ("a".into(), Cell::Value(Value::Utf8("ok".into()))),
            ]),
        };
        let tag = ClientAdmissionTag::from_versioned(ClientAdmissionTag::VERSION, b"client-tag").unwrap();
        let request = GuardedWrite {
            key: key.clone(),
            require: vec!["b".into(), "a".into(), "b".into()],
            window: Window { not_before: Some(Timestamp(10)), before: Some(Timestamp(50)) },
            guards: Vec::new(),
            then: Effects::rows(vec![RowEffect::Put { table: table.clone(), rows: vec![row], if_absent: false }]),
            otherwise: Effects::default(),
            requires: Vec::new(),
            adapter: None,
            request_digest: None,
            request_memory: None,
            client_admission_tag: Some(ClientAdmission::Payload(tag.clone())),
            write_admission: None,
            anchor: Place::At([1, 2, 3, 4]),
        };

        let canonical = request.canonical_request()?;
        let recorded = RecordedRequest::refused(&request)?;
        assert_eq!(recorded.anchor(), Place::At([1, 2, 3, 4]));
        assert_eq!(recorded.client_admission_digest()?, Some(tag.commitment()));
        let decoded = canonical.decode()?;
        assert_eq!(decoded.anchor, Place::At([1, 2, 3, 4]));
        assert_eq!(decoded.require, vec!["a".to_owned(), "b".to_owned()]);
        assert_eq!(decoded.client_admission_tag, Some(ClientAdmission::Commitment(tag.commitment())));
        assert_eq!(decoded.canonical_request()?, canonical);
        assert!(request.admission_bytes()? > canonical.as_bytes().len() as u64);

        let mut non_canonical = guarded_write(&request);
        non_canonical.require = vec!["z".into(), "a".into()];
        assert_eq!(
            GuardedWrite::decode_canonical_request(&non_canonical.encode_to_vec()).unwrap_err().code,
            crate::errors::TRANSACTION_ENCODING,
        );

        let receipt = Receipt {
            key,
            basis: Cut::new([9; 16], 4),
            system_time: Timestamp(40),
            outcome: Outcome::Then,
            replayed: false,
            erasure: None,
            adapter: None,
            reservation_guard: None,
            cancelled_deadlines: Vec::new(),
            admission: None, decision: None,
        };
        Ok(())
    }
}
