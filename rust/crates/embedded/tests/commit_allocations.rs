use rtdb_read::filter::{Column, Compare, Filter, Predicate, ValidSelect};
use rtdb_submit::submit::{Guard, PutRow, Term};
use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value};
use rtdb_schema::model::{TableDef, TableName};
use rtdb_submit::submit::{Evidence, Mutation, Submit};
use rtdb_embedded::reference::Model;
use {rtdb_storage_encoding::coord::{DatabaseId, LogId}, rtdb_value::timestamp::Timestamp, rtdb_domain::scope::DecisionScope};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

thread_local! {
    static COUNT: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
}

struct Counter;
#[global_allocator]
static ALLOC: Counter = Counter;
// SAFETY: Each operation delegates the original pointer and layout to System.
// The thread-local counter is const initialized and has no destructor.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        COUNT.with(|c| {
            if let Some((n, b)) = c.get() {
                c.set(Some((n.saturating_add(1), b.saturating_add(l.size()))))
            }
        });
        // SAFETY: The caller supplied a valid nonzero layout.
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        // SAFETY: The caller returns a live System block with its original layout.
        unsafe { System.dealloc(p, l) }
    }
}

#[test]
fn guarded_insert_budget() {
    let id = DatabaseId([1; 16]);
    let mut db = Model::create(id.0, [7; 32]);
    let scope = DecisionScope::unrestricted();
    let table = |name| TableName::new("app", name).unwrap();
    let put = |name, i| Mutation::Put {
        table: table(name),
        row: PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![i] },
            units: [b"unit/tenant".to_vec()].into(),
            valid_from: None,
            valid_to: None,
            expires: None,
            columns: [("body".into(), Term::Value(Value::Utf8(name.into())))].into(),
        },
    };
    let request = |tag, guards, ops| Submit {
        blinding: None,
        database_id: LogId::of(id).bytes(),
        retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([tag; 16]).unwrap(),
        guards,

        within: None,
        ops,
    };
    let mut seed = vec![];
    for name in ["catalog", "grants", "records"] {
        seed.push(Mutation::Define(TableDef {
            table: table(name),
            columns: vec![ColumnDef {
                name: "body".into(),
                ty: ColumnType::Utf8,
                nullable: false,
                backfill: None,
            }],
            indexes: if name == "records" {
                vec![IndexDef {
                    name: "by_body".into(),
                    kind: IndexKind::Ordered {
                        columns: vec!["body".into()],
                    },
                }]
            } else {
                vec![]
            },
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        }));
        seed.extend((0..if name == "records" { 100 } else { 16 }).map(|i| put(name, i)));
    }
    db.submit(&request(1, vec![], seed), [9; 32], &scope, Timestamp(1))
        .unwrap();
    let guards = (0..47)
        .map(|i| Guard::Unchanged {
            since: 1,
            predicate: Predicate {
                table: table(["catalog", "grants", "records"][i / 16]),
                partition_in: [b"one".to_vec()].into(),
                partition_prefixes: Default::default(),
                valid: ValidSelect::All,
                filter: Some(Filter::Compare {
                    column: Column::Id,
                    op: Compare::Eq,
                    value: Value::Id(vec![(i % 16) as u8]),
                }),
            },
        })
        .collect();
    let insert = request(
        2,
        guards,
        vec![
            put("records", 100),
            put("catalog", 0),
            put("grants", 0),
            put("catalog", 1),
        ],
    );
    COUNT.set(Some((0, 0)));
    let result = db.submit(&insert, [9; 32], &scope, Timestamp(2));
    let (allocs, bytes) = COUNT.take().unwrap();
    assert!(matches!(result.unwrap(), Evidence::Applied { .. }));
    eprintln!("{allocs} allocs/op {bytes} bytes/op");
    assert!(allocs <= 1450, "{allocs} allocations");
    assert!(bytes <= 180_000, "{bytes} bytes");
}
