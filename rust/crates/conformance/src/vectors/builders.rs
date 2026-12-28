#![allow(unexpected_cfgs)]
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_client_api::{
    filter::{Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, OnExpire, TableDef, Value},
    query::{Projection, Query, Shape},
    submit::{AtomicAdd, Mutation},
};
use rtdb_value::timestamp::Timestamp;

use crate::{Batch, Check, Database, Expected, Mark, Operation, ReadAnswer, Stage};

pub(crate) const HERE: &[u8; 11] = &[b't', b'e', b'n', b'a', b'n', b't', 0, b'h', b'e', b'r', b'e'];

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.keepsErased
pub open spec fn keeps_erased_spec(fold: bool) -> bool {
    if fold { true } else { false }
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.pageLimit
pub open spec fn page_limit_spec() -> u32 {
    32
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.home
pub open spec fn home_spec() -> Seq<u8> {
    seq![116u8, 101u8, 110u8, 97u8, 110u8, 116u8, 0u8, 104u8, 101u8, 114u8, 101u8]
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.boundFull
pub open spec fn bound_full_spec(room: u64) -> bool {
    room == 0
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.debitContributors
pub open spec fn debit_contributors_spec(first: i64) -> Seq<u32> {
    if first > 0 { seq![0u32, 1u32] } else { seq![1u32] }
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.priorMatches
pub open spec fn prior_matches_spec(images: usize) -> bool {
    images <= 1
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.frameInstant
pub open spec fn frame_instant_spec(moving: bool, live_at: i64) -> Option<i64> {
    if moving { Some(live_at) } else { None }
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.frameCount
pub open spec fn frame_count_spec(fold: bool, offset: i64) -> u64 {
    if offset < 0 { 1u64 } else if fold { 1u64 } else { 0u64 }
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.counterBounds
pub open spec fn counter_bounds_spec() -> (i64, i64) {
    (0i64, 10i64)
}

// lean-link: conformance_vectors = RTDB.Serve.ConformanceVectors.originBytes
pub open spec fn origin_bytes_spec(sign: u8) -> Seq<u8> {
    seq![1u8, 1u8, 0u8, 0u8, 0u8,
        0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8, sign,
        0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8]
}

pub open spec fn frame_valid(moving: bool, live_at: i64) -> ValidSelect {
    match frame_instant_spec(moving, live_at) {
        Some(instant) => ValidSelect::At(instant),
        None => ValidSelect::All,
    }
}

pub open spec fn body_index(index: IndexDef) -> bool {
    index.name@ == "by_body"@ && match index.kind {
        IndexKind::Text { column, analyzer, filter_fields } =>
            column@ == "body"@ && analyzer.is_simple() && filter_fields@.len() == 0,
        _ => false,
    }
}

pub open spec fn selects(p: Predicate, def: TableDef, place: Seq<u8>, valid: ValidSelect) -> bool {
    cloned(def.table, p.table) && p.partition_in.deep_view() == set![place]
        && p.partition_prefixes.deep_view() == Set::<Seq<u8>>::empty()
        && p.valid == valid && p.filter.is_none()
}

pub open spec fn fresh(q: Query, def: TableDef) -> bool {
    selects(q.predicate, def, home_spec(), ValidSelect::All) && q.staged.is_empty() && q.section_after.is_none()
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.name@ == name@ && out.ty == ty && out.nullable == nullable && out.backfill == backfill,
))]
pub(super) fn column(name: &str, ty: ColumnType, nullable: bool, backfill: Option<Value>) -> ColumnDef {
    ColumnDef {
        name: name.to_owned(),
        ty,
        nullable,
        backfill,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Mutation::Define(schema) => cloned(*def, schema), _ => false },
))]
pub(super) fn define(def: &TableDef) -> Mutation {
    Mutation::Define(def.clone())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures body_index(out),
))]
pub(super) fn text_index() -> IndexDef {
    IndexDef {
        name: "by_body".to_owned(),
        kind: IndexKind::Text {
            column: "body".to_owned(),
            analyzer: Default::default(),
            filter_fields: vec![],
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.indexes@.len() > 0 && body_index(out.indexes@.last()),
    exists|before: TableDef| #[trigger] cloned(*base, before)
        && out == (TableDef { indexes: out.indexes, ..before })
        && out.indexes@ == before.indexes@.push(out.indexes@.last()),
))]
pub(super) fn with_text(base: &TableDef) -> TableDef {
    let mut def = base.clone();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = def; }
    def.indexes.push(text_index());
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(cloned(*base, before));
        assert(def.indexes@ =~= before.indexes@.push(def.indexes@.last()));
    }
    def
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.name@ == "total"@ && match out.kind {
        IndexKind::Total { group_by, sums, keeps_erased, overflow, on_expire: policy, bound } =>
            group_by@.len() == 0 && sums@.len() == 0 && bound.is_none()
            && policy == on_expire && overflow is Refuse
            && keeps_erased == keeps_erased_spec(on_expire == OnExpire::Fold),
        _ => false,
    },
))]
pub(super) fn total_index(on_expire: OnExpire) -> IndexDef {
    IndexDef {
        name: "total".to_owned(),
        kind: IndexKind::Total {
            group_by: vec![],
            sums: vec![],
            keeps_erased: matches!(on_expire, OnExpire::Fold),
            overflow: Default::default(),
            on_expire,
            bound: None,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures selects(out, *def, place@, ValidSelect::All),
))]
pub(super) fn predicate(def: &TableDef, place: &[u8]) -> Predicate {
    let mut places = BTreeSet::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        crate::places_are_ordered();
        assert(places.deep_view() =~= Set::<Seq<u8>>::empty());
    }
    let key = copy_bytes(place);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = places; }
    let _fresh = places.insert(key);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(key.deep_view() =~= place@);
        vstd::std_specs::btree::lemma_btree_set_insert_ensures_if_obeys_cmp_deep_eq(
            &before, &places, key, _fresh,
        );
    }
    Predicate {
        table: def.table.clone(),
        partition_in: places,
        partition_prefixes: BTreeSet::new(),
        valid: ValidSelect::All,
        filter: None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures fresh(out, *def) && out.shape == requested,
))]
pub(super) fn shape(def: &TableDef, requested: Shape) -> Query {
    #[cfg(verus_keep_ghost)]
    proof! { assert(HERE@ =~= home_spec()); }
    Query {
        predicate: predicate(def, HERE),
        shape: requested,
        staged: Default::default(),
        section_after: None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures fresh(out, *def) && match out.shape {
        Shape::Rows { project, order, limit, after } =>
            project == Projection::All && order@.len() == 0 && limit == page_limit_spec() && after.is_none(),
        _ => false,
    },
))]
pub(super) fn rows(def: &TableDef) -> Query {
    shape(
        def,
        Shape::Rows {
            project: Projection::All,
            order: vec![],
            limit: 32,
            after: None,
        },
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures fresh(out, *def) && match out.shape {
        Shape::Text { index, query, project, limit, after } =>
            index@ == "by_body"@ && query@ == "fox"@ && project == Projection::All
            && limit == page_limit_spec() && after.is_none(),
        _ => false,
    },
))]
pub(super) fn ranked(def: &TableDef) -> Query {
    shape(
        def,
        Shape::Text {
            index: "by_body".to_owned(),
            query: "fox".to_owned(),
            project: Projection::All,
            limit: 32,
            after: None,
        },
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures fresh(out, *def) && match out.shape {
        Shape::Total { index, group, frame: window } =>
            index@ == "total"@ && group@.len() == 0 && window.is_none(),
        _ => false,
    },
))]
pub(super) fn total(def: &TableDef) -> Query {
    shape(
        def,
        Shape::Total {
            index: "total".to_owned(),
            group: vec![],
            frame: None,
        },
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.operation == (Operation::Read { database: Database::Parent, at, query })
        && out.expected == expected,
))]
pub(super) fn read(at: Option<Mark>, query: Query, expected: Expected) -> Check {
    Check {
        operation: Operation::Read {
            database: Database::Parent,
            at,
            query,
        },
        expected,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Expected::Described { def: schema, added, stage: current } =>
            cloned(*def, schema) && added@.dom().is_empty() && current == stage,
        _ => false,
    },
))]
pub(super) fn described(def: &TableDef, stage: Option<Stage>) -> Expected {
    Expected::Described {
        def: def.clone(),
        added: BTreeMap::new(),
        stage,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.operation == Operation::Submit(batch) && out.expected == expected,
))]
pub(super) fn submit(batch: Batch, expected: Expected) -> Check {
    Check {
        operation: Operation::Submit(batch),
        expected,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.operation == Operation::Submit(batch) && match out.expected {
        Expected::Applied { mark: saved, adds } => saved == mark && adds@.len() == 0,
        _ => false,
    },
))]
pub(super) fn applied(batch: Batch, mark: Mark) -> Check {
    submit(batch, Expected::Applied { mark, adds: vec![] })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Expected::Read(ReadAnswer::Total { count: n, sums }) => n == number && sums@.len() == 0,
        _ => false,
    },
))]
pub(super) fn count(number: u64) -> Expected {
    Expected::Read(ReadAnswer::Total {
        count: number,
        sums: vec![],
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == bytes@,
))]
fn copy_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    copy
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() <==> (i64::MIN <= seconds * 1_000_000 <= i64::MAX
            && i64::MIN <= epoch + seconds * 1_000_000 <= i64::MAX),
        out matches Some(time) ==> time == epoch + seconds * 1_000_000,
))]
pub(super) fn fixture_micros(epoch: i64, seconds: i64) -> Option<i64> {
    match seconds.checked_mul(1_000_000) {
        Some(delta) => epoch.checked_add(delta),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frame_valid(moving, live_at),
))]
fn frame_selector(moving: bool, live_at: i64) -> ValidSelect {
    if moving { ValidSelect::At(live_at) } else { ValidSelect::All }
}

/// A moving total selects the same instant at which the frame is evaluated.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match requested {
        Shape::Total { index, group, frame } => index@ == "total"@ && group@.len() == 0
            && frame matches Some(f) && f.live_at == live_at && f.moving_valid_time == moving,
        _ => false,
    },
    ensures
        selects(out.predicate, *def, home_spec(), frame_valid(moving, live_at.0)),
        out.staged.is_empty() && out.section_after.is_none(),
        match out.shape {
            Shape::Total { index, group, frame } =>
                index@ == "total"@ && group@.len() == 0
                && frame matches Some(f) && f.live_at == live_at && f.moving_valid_time == moving,
            _ => false,
        },
))]
pub(super) fn framed_total(def: &TableDef, requested: Shape, live_at: Timestamp, moving: bool) -> Query {
    let mut query = shape(def, requested);
    query.predicate.valid = frame_selector(moving, live_at.0);
    query
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound_full_spec(headroom),
))]
pub(super) fn bound_full(headroom: u64) -> bool {
    headroom == 0
}

/// The second mutation crosses the bound. Only a positive first debit contributes with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == debit_contributors_spec(first),
))]
pub(super) fn debit_contributors(first: i64) -> Vec<u32> {
    if first > 0 { vec![0, 1] } else { vec![1] }
}

/// A point transition has at most one matching prior image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> prior_matches_spec(images),
        out matches Some(count) ==> count == images,
))]
pub(super) fn prior_matches(images: usize) -> Option<u32> {
    match images {
        0 => Some(0),
        1 => Some(1),
        _ => None,
    }
}

/// Count the one event at a fixed system cut, before, at or after its exclusive end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frame_count_spec(policy == OnExpire::Fold, offset),
))]
pub(super) fn frame_count(policy: OnExpire, offset: i64) -> u64 {
    if matches!(policy, OnExpire::Fold) || offset < 0 { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures cloned(def.table, out.table) && out.key.prefix@ == place@ && out.key.suffix@ == seq![1u8]
        && out.column@ == column@ && out.delta == delta
        && out.min == Some(counter_bounds_spec().0) && out.max == Some(counter_bounds_spec().1),
))]
pub(super) fn add(def: &TableDef, place: &[u8], column: &str, delta: i64) -> AtomicAdd {
    AtomicAdd {
        table: def.table.clone(),
        key: rtdb_client_api::model::PrimaryKey { prefix: copy_bytes(place), suffix: vec![1] },
        column: column.to_owned(),
        delta,
        min: Some(0), max: Some(10),
    }
}

/// A little-endian WKB point at the origin with the supplied longitude sign byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Value::Geometry(bytes) && bytes@ == origin_bytes_spec(sign),
))]
pub(super) fn origin(sign: u8) -> Value {
    Value::Geometry(vec![1, 1, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, sign,
        0, 0, 0, 0, 0, 0, 0, 0])
}
