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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod recorded;
pub use canonical::CanonicalRequest;
pub use kept_arm::Answered;
pub use kept_arm::SubmissionKind;
pub use recorded::{Recorded, RecordedRequest, RecordedSubmission};

use {
    rtdb_fold_persisted::{meta::{CountRange, GroupedCount, HistoryAccess, IndexDefinition}, said_limits::{self, Ends, EndsTold}},
    rtdb_domain::scope::ScopeTagColumn,
};
use prost::Message as _;
use rtdb_domain::claim::evidence::Claim;
use rtdb_storage_encoding::id::Place;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};

use rtdb_tx_contract::proto;
use super::{
    array, cut, cut_of, each_once, entity_id, entity_id_of, fields_once, interval, interval_of, invalid, kept_fields::{self, CountFields, WindowEnds, WriteFields, WriteRow}, placement, placement_of, required,
    table_of, table_ref, typed, value, value_of,
};
use crate::errors::invalid_record;
use crate::model::{
    AdapterSubmission, CatalogEffect, Cell, Declaration, Effects, Guard, GuardedWrite, PlacedEntity,
    Row, RowEffect, SideIndexDeclaration, Version, When, Window,
};
use rtdb_tx_contract::valid_time::{ValidTime, ValidTimeBound};

/// `request`'s message: everything but what its canonical bytes leave out (its anchor, which precedes the message,
/// and the fingerprint and memory a session attaches).
pub fn guarded_write<Work, Replay, S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(request: &GuardedWrite<Work, Replay, S>) -> proto::GuardedWrite {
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
            submit: Some(typed::submit(adapter.submit.borrow())),
            publication_manifest: adapter.publication_manifest.map(|digest| digest.to_vec()),
            publication_intent: adapter.publication_intent.map(|digest| digest.to_vec()),
            expected_incarnation: adapter.expected_incarnation.map(|value| value.bytes().to_vec()),
            counter_actor: adapter.counter_actor.map(|actor| actor.digest().to_vec()),
        }),
    })
}

/// The request `message` encodes, anchored at `Home` and carrying no fingerprint or memory of its own.
pub(crate) fn guarded_write_of<Work, Replay>(message: proto::GuardedWrite) -> Result<GuardedWrite<Work, Replay>> {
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
                decision: None,
                expected_incarnation: adapter.expected_incarnation.map(|bytes| array(bytes, "database incarnation")
                    .map(rtdb_submit::submit::DatabaseIncarnation::from_bytes)).transpose()?,
                counter_actor: adapter.counter_actor.map(|bytes| array(bytes, "counter actor")
                    .map(rtdb_bounds::owner_counter::CounterActor::new)).transpose()?,
                publication_manifest: adapter.publication_manifest.map(|digest| array(digest, "publication manifest")).transpose()?,
                publication_intent: adapter.publication_intent.map(|digest| array(digest, "publication intent")).transpose()?,
                publication_settlement: None, publication_live_until: None,
                staged_unchanged: Default::default(),
                staged_absent: Default::default(),
                visibility: rtdb_domain::scope::DecisionScope::unrestricted(),
                witnesses: Default::default(), answers: Default::default(), answer_floor: Default::default(),
                turn: Default::default(), closed_ancestors: false, looked_up: None,
            })
        }).transpose()?,
        request_digest: None,
        request_memory: None,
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

fn expectation(expect: &Version) -> proto::guard::version::Expect {
    use proto::guard::version::Expect;
    match expect {
        Version::Absent => Expect::Absent(proto::Empty {}),
        Version::Present => Expect::Present(proto::Empty {}),
        Version::Written(basis) => Expect::Written(cut(*basis)),
    }
}

fn expectation_of(expect: proto::guard::version::Expect) -> Result<Version> {
    use proto::guard::version::Expect;
    Ok(match expect {
        Expect::Absent(_) => Version::Absent,
        Expect::Present(_) => Version::Present,
        Expect::Written(basis) => Version::Written(cut_of(Some(basis))?),
    })
}

fn guard(guard: &Guard) -> proto::Guard {
    use proto::guard::{CountAtMost, Kind, Version as ProtoVersion};
    proto::Guard {
        kind: Some(match guard {
            Guard::Unchanged(claim) => Kind::Unchanged(claim.as_bytes().to_vec()),
            Guard::Version { table, id, valid_at, expect } => Kind::Version(ProtoVersion {
                table: Some(table_ref(table)),
                id: Some(entity_id(id)),
                valid_at: Some(said_limits::valid_at_message(valid_at.map(|time| time.0))),
                expect: Some(expectation(expect)),
            }),
            Guard::CountAtMost { range, when } => Kind::CountAtMost(CountAtMost {
                range: Some(count_range(range)),
                when: Some(request_step::wire_choice(matches!(when, When::After), proto::When::Before as i32, proto::When::After as i32)),
            }),
        }),
    }
}

fn count_side_of(when: Option<i32>) -> Result<When> {
    let when = required(when, "a count guard's side")?;
    match request_step::read_choice(when, proto::When::Before as i32, proto::When::After as i32) {
        Some(false) => Ok(When::Before),
        Some(true) => Ok(When::After),
        None => Err(invalid("A tx outcome record names no guard side")),
    }
}

fn guard_of(guard: proto::Guard) -> Result<Guard> {
    use proto::guard::Kind;
    Ok(match required(guard.kind, "a guard's kind")? {
        Kind::Unchanged(claim) => Guard::Unchanged(Claim::from_bytes(claim)),
        Kind::Version(version) => Guard::Version {
            table: table_of(version.table)?,
            id: entity_id_of(version.id)?,
            valid_at: required(said_limits::valid_at(version.valid_at), "a version guard's valid time")?.map(Timestamp),
            expect: expectation_of(required(version.expect, "a version guard's expectation")?)?,
        },
        Kind::CountAtMost(count) => Guard::CountAtMost {
            range: count_range_of(count.range)?,
            when: count_side_of(count.when)?,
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
    let mut cells: Vec<_> = row.cells.iter().map(|(name, cell)| proto::RequestCell {
        name: Some(name.clone()),
        kind: Some(match cell {
            Cell::Value(literal) => Kind::Value(value_of(literal)),
            Cell::TxTime => Kind::TxTime(proto::Empty {}),
            Cell::TxBasis => Kind::TxBasis(proto::Empty {}),
        }),
    }).collect();
    cells.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    proto::RequestRow {
        id: Some(entity_id(&row.id)),
        valid: Some(valid_time(row.valid)),
        cells,
    }
}

fn row_of(row: proto::RequestRow) -> Result<Row> {
    use proto::request_cell::Kind;
    let cells = fields_once(row.cells, |cell| {
        let decoded = match required(cell.kind, "a cell's kind")? {
            Kind::Value(literal) => Cell::Value(value(Some(literal))?),
            Kind::TxTime(_) => Cell::TxTime,
            Kind::TxBasis(_) => Cell::TxBasis,
        };
        Ok((required(cell.name, "a cell's name")?, decoded))
    }, "a row's cells")?;
    Ok(Row { id: entity_id_of(row.id)?, valid: valid_time_of(row.valid)?, cells })
}

fn placed(entity: &PlacedEntity) -> proto::PlacedEntity {
    proto::PlacedEntity { id: Some(entity_id(&entity.id)), locality: Some(entity_id(&entity.locality)) }
}

fn placed_of(entity: proto::PlacedEntity) -> Result<PlacedEntity> {
    Ok(PlacedEntity { id: entity_id_of(entity.id)?, locality: entity_id_of(entity.locality)? })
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
        RowEffect::Erase { table, ids } => Kind::Erase(Erase {
            table: Some(table_ref(table)), ids: ids.iter().map(entity_id).collect(),
        }),
        RowEffect::ErasePlaced { table, rows } => Kind::ErasePlaced(ErasePlaced {
            table: Some(table_ref(table)), rows: rows.iter().map(placed).collect(),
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
            table: table_of(erase.table)?, ids: ids(erase.ids)?,
        },
        Kind::ErasePlaced(erase) => RowEffect::ErasePlaced {
            table: table_of(erase.table)?, rows: placed_rows(erase.rows)?,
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
        Declaration::Schema(columns, primary_key) => Kind::Schema(proto::declaration::Schema {
            columns: Some(rtdb_fold_persisted::history::logical_fields(columns)), primary_key: primary_key.clone(),
        }),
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
        Declaration::Schema(..) | Declaration::Index(_) | Declaration::SideIndex(_) | Declaration::Ttl(_)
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
        Kind::Schema(schema) => Declaration::Schema(
            rtdb_fold_persisted::history::logical_fields_of(required(schema.columns, "table columns")?)?, schema.primary_key,
        ),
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
pub const ANCHOR_CANONICAL: &[u8] = b"\xffrtdb.place.anchor.v1\0";

/// A canonical request's anchor place and the encoding that follows it: `Home` and the whole encoding unless it
/// begins with [`ANCHOR_CANONICAL`].
pub(crate) fn split_anchor(bytes: &[u8]) -> (Place, &[u8]) {
    match placed::split_place(ANCHOR_CANONICAL, bytes) {
        Some((place, rest)) => (Place::At(place), rest),
        None => (Place::Home, bytes),
    }
}

fn bind_place(payload: Vec<u8>, anchor: Place) -> Vec<u8> {
    match anchor {
        Place::Home => payload,
        Place::At(place) => placed::bind(ANCHOR_CANONICAL, place, &payload),
    }
}

impl CanonicalRequest {
    pub fn decode<Work, Replay>(&self) -> Result<GuardedWrite<Work, Replay>> { GuardedWrite::decode_canonical_request(&self.0) }
}

impl<Work, Replay, S: std::borrow::Borrow<rtdb_submit::submit::Submit>> GuardedWrite<Work, Replay, S> {
    pub fn logical_sha256(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(self.canonical_request()?.as_bytes()).into())
    }

    pub fn retry_fingerprint(&self, canonical: &CanonicalRequest) -> [u8; 32] {
        match self.request_digest {
            Some(intent) => intent,
            None => Sha256::digest(canonical.as_bytes()).into(),
        }
    }

    /// The fingerprint that a ledger keeps of this request when it is anchored at `anchor`.
    pub fn recorded_fingerprint(&self, anchor: Place) -> Result<[u8; 32]> {
        Ok(self.retry_fingerprint(&self.canonical_request_at(anchor)?))
    }

    pub fn validate_canonical(&self) -> Result<()> {
        if !self.cells_open() {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "A cell nests more deeply than a record can hold"));
        }
        if let Some(adapter) = &self.adapter
            && !crate::model::counter_actor_matches(adapter.submit.borrow().adds_owner_counters(), adapter.counter_actor.is_some())
        {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "Only a counter add requires its authenticated actor"));
        }
        Ok(())
    }

    pub fn canonical_request(&self) -> Result<CanonicalRequest> { self.canonical_request_at(self.anchor) }

    fn canonical_request_at(&self, anchor: Place) -> Result<CanonicalRequest> {
        self.validate_canonical()?;
        let payload = guarded_write(self).encode_to_vec();
        Ok(CanonicalRequest(bind_place(payload, anchor)))
    }

    /// Whether a decoder reads back every cell the request writes. A cell lies six messages deep: branch, row effect, put,
    /// row, cell and value.
    fn cells_open(&self) -> bool {
        let Some(room) = super::nesting::Room::at(6) else { return false };
        self.then.rows.iter().chain(&self.otherwise.rows).all(|effect| effect_opens(effect, room))
    }
}

fn effect_opens(effect: &RowEffect, room: super::nesting::Room) -> bool {
    match effect {
        RowEffect::Put { rows, .. } => rows.iter().flat_map(|row| row.cells.values()).all(|cell| cell_opens(cell, room)),
        RowEffect::Delete { .. } | RowEffect::DeletePlaced { .. } | RowEffect::Erase { .. } | RowEffect::ErasePlaced { .. } => true,
    }
}

fn cell_opens(cell: &Cell, room: super::nesting::Room) -> bool {
    match cell {
        Cell::Value(value) => super::nests_within(value, room),
        Cell::TxTime | Cell::TxBasis => true,
    }
}

impl<Work, Replay> GuardedWrite<Work, Replay> {
    /// Decode a request captured by an input log. The caller still resolves it
    /// at the writer's ordered prefix with the route's verified authority.
    pub fn decode_canonical_request(bytes: &[u8]) -> Result<Self> {
        let (anchor, payload) = split_anchor(bytes);
        let mut request = Self::decode_write_payload(payload)?;
        request.anchor = anchor;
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
        self.validate_canonical()?;
        let prefix = match self.anchor {
            Place::Home => 0,
            Place::At(place) => ANCHOR_CANONICAL.len() + place.len(),
        };
        guarded_write(self).encoded_len().checked_add(prefix).map(|size| size as u64)
            .ok_or_else(|| Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "The canonical request exceeds this platform's size limit"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::ordered::StructFields;
    type GuardedWrite = crate::model::GuardedWrite<(), ()>;
    use rtdb_tx_contract::{receipt::Receipt, transaction_api::settlement::Outcome};
    use {rtdb_domain::{retry_identity::RetryIdentity}, rtdb_storage_encoding::coord::Cut, rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value}};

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
                anchor: Place::Home,
            }
        };
        assert!(nested(47).canonical_request().unwrap().decode::<(), ()>().is_ok());
        assert_eq!(nested(48).canonical_request().unwrap_err().code, crate::errors::TRANSACTION_ENCODING);
        assert_eq!(nested(48).admission_bytes().unwrap_err().code, crate::errors::TRANSACTION_ENCODING);
        assert!(proto::GuardedWrite::decode(guarded_write(&nested(48)).encode_to_vec().as_slice()).is_err());
    }

    #[test]
    fn canonical_cells_sort_the_outer_names_only_and_reject_duplicates() {
        let nested = StructFields::from([("z".into(), Value::Null), ("a".into(), Value::I64(4))]);
        let input = Row {
            id: EntityId::Integer(1), valid: None,
            cells: StructFields::from([
                ("z".into(), Cell::TxTime), ("a".into(), Cell::Value(Value::Struct(nested))),
                ("µ".into(), Cell::TxBasis), ("".into(), Cell::Value(Value::Binary(vec![1]))),
            ]),
        };
        let mut message = row(&input);
        let decoded = row_of(message.clone()).unwrap();
        let names = |r: &Row| r.cells.keys().cloned().collect::<Vec<_>>();
        assert_eq!(names(&input), ["z", "a", "µ", ""]);
        assert_eq!(names(&decoded), ["", "a", "z", "µ"]);
        assert_eq!(row(&decoded), message);
        let Some(Cell::Value(Value::Struct(fields))) = decoded.cells.get("a") else { panic!("a struct") };
        assert_eq!(fields.keys().map(String::as_str).collect::<Vec<_>>(), ["z", "a"]);
        message.cells.push(message.cells[0].clone());
        assert_eq!(row_of(message).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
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
            anchor: Place::At([1, 2, 3, 4]),
        };

        let canonical = request.canonical_request()?;
        let recorded = RecordedRequest::refused(&request)?;
        assert_eq!(recorded.anchor(), Place::At([1, 2, 3, 4]));
        let decoded = canonical.decode::<(), ()>()?;
        assert_eq!(decoded.anchor, Place::At([1, 2, 3, 4]));
        assert_eq!(decoded.require, vec!["a".to_owned(), "b".to_owned()]);
        assert_eq!(decoded.canonical_request()?, canonical);
        assert_eq!(request.admission_bytes()?, canonical.as_bytes().len() as u64);
        let home = GuardedWrite { anchor: Place::Home, ..request.clone() };
        assert_eq!(home.admission_bytes()?, home.canonical_request()?.as_bytes().len() as u64);

        let mut non_canonical = guarded_write(&request);
        non_canonical.require = vec!["z".into(), "a".into()];
        assert_eq!(
            GuardedWrite::decode_canonical_request(&non_canonical.encode_to_vec()).unwrap_err().code,
            crate::errors::TRANSACTION_ENCODING,
        );

        let _receipt: Receipt = Receipt {
            key,
            basis: Cut::new([9; 16], 4),
            system_time: Timestamp(40),
            outcome: Outcome::Then,
            replayed: false,
            erasure: None,
            adapter: None,
            reservation_guard: None,
            decision: None,
        };
        Ok(())
    }
}
