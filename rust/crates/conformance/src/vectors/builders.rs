use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::{lifecycle::StageLease, total::{Overflow, TotalFrame}};
use rtdb_typed::{
    filter::{Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, OnExpire, TableDef, Value},
    query::{Projection, Query, Shape},
    submit::Mutation,
};
use rtdb_value::timestamp::Timestamp;

use crate::{Batch, Check, Database, Expected, Mark, Operation, ReadAnswer, Stage};

pub(crate) const HERE: &[u8] = b"tenant\0here";

pub(super) fn column(name: &str, ty: ColumnType, nullable: bool, backfill: Option<Value>) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        ty,
        nullable,
        backfill,
    }
}

pub(super) fn define(def: &TableDef) -> Mutation {
    Mutation::Define(def.clone())
}

pub(super) fn text_index() -> IndexDef {
    IndexDef {
        name: "by_body".into(),
        kind: IndexKind::Text {
            column: "body".into(),
            analyzer: Default::default(),
            filter_fields: vec![],
        },
    }
}

pub(super) fn with_text(base: &TableDef) -> TableDef {
    let mut def = base.clone();
    def.indexes.push(text_index());
    def
}

pub(super) fn total_index(on_expire: OnExpire) -> IndexDef {
    IndexDef {
        name: "total".into(),
        kind: IndexKind::Total {
            group_by: vec![],
            sums: vec![],
            keeps_erased: on_expire == OnExpire::Fold,
            overflow: Overflow::Refuse,
            on_expire,
            bound: None,
        },
    }
}

pub(super) fn stage(def: &TableDef, owner: &[u8], expires_at: Timestamp) -> Mutation {
    Mutation::PrepareIndex {
        def: def.clone(),
        lease: StageLease {
            owner: owner.to_vec(),
            expires_at_micros: expires_at.0,
        },
    }
}

pub(super) fn predicate(def: &TableDef, place: &[u8]) -> Predicate {
    Predicate {
        table: def.table.clone(),
        places: BTreeSet::from([place.to_vec()]),
        families: BTreeSet::new(),
        valid: ValidSelect::All,
        filter: None,
    }
}

pub(super) fn shape(def: &TableDef, shape: Shape) -> Query {
    Query {
        predicate: predicate(def, HERE),
        shape,
        staged: Default::default(),
        section_after: None,
    }
}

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

pub(super) fn ranked(def: &TableDef) -> Query {
    shape(
        def,
        Shape::Text {
            index: "by_body".into(),
            query: "fox".into(),
            project: Projection::All,
            limit: 32,
            after: None,
        },
    )
}

pub(super) fn total(def: &TableDef, frame: Option<TotalFrame>) -> Query {
    shape(
        def,
        Shape::Total {
            index: "total".into(),
            group: vec![],
            frame,
        },
    )
}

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

pub(super) fn described(def: &TableDef, stage: Option<Stage>) -> Expected {
    Expected::Described {
        def: def.clone(),
        added: BTreeMap::new(),
        stage,
    }
}

pub(super) fn submit(batch: Batch, expected: Expected) -> Check {
    Check {
        operation: Operation::Submit(batch),
        expected,
    }
}

pub(super) fn applied(batch: Batch, mark: Mark) -> Check {
    submit(batch, Expected::Applied { mark, adds: vec![] })
}

pub(super) fn count(count: u64) -> Expected {
    Expected::Read(ReadAnswer::Total {
        count,
        sums: vec![],
    })
}
