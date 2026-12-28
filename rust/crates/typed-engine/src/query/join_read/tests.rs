use rtdb_typed_model::{
    errors::INVALID_PREDICATE, filter::ValidSelect, model::{ColumnDef, TableName, ValidTime},
    query::{join_mode::Mode, join_read::{JoinOn, MAX_JOIN_ROWS}},
};
use std::{collections::VecDeque, future::ready, pin::pin, task::{Context, Poll, Waker}};

use super::*;
use rtdb_value::error::{BusyKind, Kind};

/// Tables that answer in pages of `page` rows and count what they were asked.
struct Tables {
    tables: Vec<(Arc<TableDef>, Vec<Row>)>,
    page: usize,
    asked: VecDeque<String>,
    ceiling: u64,
}

impl JoinPages for Tables {
    fn page(&mut self, query: Query) -> impl Future<Output = Result<JoinPage>> + Send {
        let Shape::Rows { project: Projection::Columns(columns), after, limit, .. } = query.shape else { panic!("a join reads rows") };
        assert!(columns.iter().all(|column| !column.starts_with('_')), "a system column is not projected");
        self.asked.push_back(query.predicate.table.to_string());
        let (def, rows) = self.tables.iter().find(|(def, _)| def.table == query.predicate.table).unwrap();
        let from = match after.as_ref().map(|after| after.0.as_slice()) {
            None => 0,
            Some([Value::Int64(from)]) => *from as usize,
            Some(other) => panic!("{other:?}"),
        };
        let to = rows.len().min(from + self.page.min(limit as usize));
        let resume = (to < rows.len()).then(|| Keyset(vec![Value::Int64(to as i64)]));
        ready(Ok(JoinPage { def: Arc::clone(def), rows: rows[from..to].to_vec(), resume }))
    }

    fn fund(&mut self, peak: u64) -> Result<()> { if peak > self.ceiling { Err(exhausted()) } else { Ok(()) } }

    fn pause(&mut self) -> impl Future<Output = ()> + Send { ready(()) }
}

fn wait<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("nothing here waits"),
    }
}

fn table(name: &str, columns: &[(&str, ColumnType)], rows: &[(&str, &[Value])]) -> (Arc<TableDef>, Vec<Row>) {
    let def = TableDef {
        table: TableName::new("app", name).unwrap(),
        columns: columns.iter().map(|(name, ty)| ColumnDef { name: (*name).into(), ty: ty.clone(), nullable: true, backfill: None }).collect(),
        indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    };
    let rows = rows.iter().map(|(id, values)| Row {
        key: rtdb_typed_model::model::PrimaryKey { prefix: b"shop".to_vec(), suffix: id.as_bytes().to_vec() }, units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
        columns: columns.iter().map(|(name, _)| (*name).to_owned()).zip(values.iter().cloned()).collect(),
    }).collect();
    (Arc::new(def), rows)
}

fn int(value: i64) -> Value { Value::Int64(value) }

fn text(value: &str) -> Value { Value::Utf8(value.into()) }

fn shop(page: usize) -> Tables {
    use rtdb_typed_model::model::ColumnType::{Id, Int64, Utf8, Vector};
    Tables {
        tables: vec![
            table("orders", &[("customer", Id), ("amount", Int64)], &[
                ("o1", &[Value::Id(b"c1".to_vec()), int(10)]),
                ("o2", &[Value::Id(b"c1".to_vec()), int(5)]),
                ("o3", &[Value::Id(b"c2".to_vec()), int(7)]),
                ("o4", &[Value::Id(b"c9".to_vec()), int(1)]),
                ("o5", &[Value::Null, int(2)]),
            ]),
            table("customers", &[("region", Utf8), ("shape", Vector { dims: 1 })], &[
                ("c1", &[text("north"), Value::Null]), ("c2", &[text("south"), Value::Null]), ("c3", &[text("south"), Value::Null]),
            ]),
            table("regions", &[("name", Utf8), ("tax", Int64)], &[("r1", &[text("north"), int(20)]), ("r2", &[text("south"), int(8)])]),
        ],
        page, asked: VecDeque::new(), ceiling: u64::MAX,
    }
}

fn all(name: &str) -> Predicate {
    Predicate {
        table: TableName::new("app", name).unwrap(), partition_in: [b"shop".to_vec()].into(), partition_prefixes: Default::default(),
        valid: ValidSelect::All, filter: None,
    }
}

fn of(relation: usize, field: &str) -> TupleColumn { TupleColumn { relation, field: field.into() } }

fn joined(name: &str, mode: Mode, relation: usize, left: &str, right: &str) -> Join {
    Join { relation: all(name), mode, on: vec![JoinOn { left: of(relation, left), right: right.into() }] }
}

fn sales(mode: Mode) -> JoinQuery {
    JoinQuery {
        base: all("orders"),
        joins: vec![joined("customers", mode, 0, "customer", "_id"), joined("regions", mode, 1, "region", "name")],
        output: JoinOutput::Rows(vec![of(0, "_id"), of(2, "tax")]), order: vec![], skip: 0, limit: 100,
    }
}

fn ask(pages: &mut Tables, query: &JoinQuery) -> Result<JoinAnswer> { wait(read_join(pages, query, Account::default())) }

fn id(name: &str) -> Value { Value::Id(name.as_bytes().to_vec()) }

#[test]
fn three_tables_join_alike_whatever_the_pages_hold() {
    for page in 1..=6 {
        let answer = ask(&mut shop(page), &sales(Mode::Inner)).unwrap();
        assert_eq!(answer.rows, [vec![id("o1"), int(20)], vec![id("o2"), int(20)], vec![id("o3"), int(8)]]);
        assert!(!answer.more);
        let left = ask(&mut shop(page), &sales(Mode::Left)).unwrap();
        assert_eq!(left.rows.len(), 5);
        assert_eq!(left.rows[3..], [vec![id("o4"), Value::Null], vec![id("o5"), Value::Null]]);
    }
}

#[test]
fn a_semi_join_keeps_the_rows_with_a_partner_and_an_anti_join_the_others() {
    let orders = |mode| {
        let query = JoinQuery {
            joins: vec![joined("customers", mode, 0, "customer", "_id")], output: JoinOutput::Rows(vec![of(0, "_id")]), ..sales(mode)
        };
        ask(&mut shop(2), &query).unwrap().rows.concat()
    };
    assert_eq!(orders(Mode::Semi), [id("o1"), id("o2"), id("o3")]);
    assert_eq!(orders(Mode::Anti), [id("o4"), id("o5")]);
}

#[test]
fn groups_sum_over_the_pairs_and_order_by_a_measure() {
    let query = JoinQuery {
        output: JoinOutput::Groups {
            by: vec![of(1, "region")], measures: vec![JoinMeasure::Count, JoinMeasure::Sum(of(0, "amount")), JoinMeasure::Max(of(2, "tax"))],
        },
        order: vec![JoinOrder { output: 2, descending: true }], ..sales(Mode::Inner)
    };
    assert_eq!(ask(&mut shop(2), &query).unwrap().rows, [
        vec![text("north"), int(2), int(15), int(20)], vec![text("south"), int(1), int(7), int(8)],
    ]);
    let first = ask(&mut shop(2), &JoinQuery { limit: 1, ..query }).unwrap();
    assert_eq!((first.rows.len(), first.more), (1, true));
}

#[test]
fn groups_without_a_measure_are_distinct_and_one_without_a_key_counts_nothing_too() {
    let distinct = JoinQuery { output: JoinOutput::Groups { by: vec![of(1, "region")], measures: vec![] }, ..sales(Mode::Inner) };
    assert_eq!(ask(&mut shop(3), &distinct).unwrap().rows, [vec![text("north")], vec![text("south")]]);
    let mut empty = shop(3);
    empty.tables[0].1.clear();
    let count = JoinQuery { output: JoinOutput::Groups { by: vec![], measures: vec![JoinMeasure::Count] }, ..sales(Mode::Inner) };
    assert_eq!(ask(&mut empty, &count).unwrap().rows, [vec![int(0)]]);
}

#[test]
fn a_window_ranks_after_the_last_join_and_before_the_page_limit() {
    let output = |op| JoinOutput::Window(JoinWindow {
        columns: vec![of(2, "name"), of(0, "amount")], partition_by: vec![0],
        order: vec![JoinOrder { output: 1, descending: true }], op,
    });
    let query = JoinQuery {
        output: output(WindowOp::Rank { per_partition_limit: Some(1) }),
        order: vec![JoinOrder { output: 1, descending: false }], ..sales(Mode::Inner)
    };
    for page in [1, 2, 5] {
        assert_eq!(ask(&mut shop(page), &query).unwrap().rows, [
            vec![text("south"), int(7), int(1)], vec![text("north"), int(10), int(1)],
        ]);
    }
    let dedup = JoinQuery { output: output(WindowOp::Deduplicate), ..query.clone() };
    assert_eq!(ask(&mut shop(1), &dedup).unwrap().rows, [vec![text("south"), int(7)], vec![text("north"), int(10)]]);
    let all = JoinQuery { output: output(WindowOp::Rank { per_partition_limit: None }), limit: 1, ..query };
    let first = ask(&mut shop(1), &all).unwrap();
    assert_eq!(first.rows, [vec![text("north"), int(5), int(2)]]);
    assert!(first.more);
}

#[test]
fn equal_joined_rows_share_rank_and_can_straddle_pages() {
    let mut query = JoinQuery {
        output: JoinOutput::Window(JoinWindow {
            columns: vec![of(1, "region")], partition_by: vec![],
            order: vec![JoinOrder { output: 0, descending: false }], op: WindowOp::Rank { per_partition_limit: None },
        }),
        order: vec![JoinOrder { output: 1, descending: false }], limit: 1, ..sales(Mode::Inner)
    };
    let north = vec![text("north"), int(1)];
    for (skip, row) in [(0, north.clone()), (1, north), (2, vec![text("south"), int(3)])] {
        query.skip = skip;
        assert_eq!(ask(&mut shop(1), &query).unwrap(), JoinAnswer { rows: vec![row], more: skip < 2 });
    }
    query.skip = 0;
    query.limit = 3;
    let JoinOutput::Window(window) = &mut query.output else { panic!() };
    window.op = WindowOp::Rank { per_partition_limit: Some(1) };
    let answer = ask(&mut shop(2), &query).unwrap();
    assert_eq!(answer.rows, [vec![text("north"), int(1)], vec![text("north"), int(1)]]);
    assert!(!answer.more);
}

#[test]
fn pages_add_up_to_the_whole_answer() {
    let order = vec![JoinOrder { output: 1, descending: true }];
    let whole = ask(&mut shop(2), &JoinQuery { order: order.clone(), ..sales(Mode::Left) }).unwrap();
    let mut rows = Vec::new();
    loop {
        let page = JoinQuery { order: order.clone(), skip: rows.len() as u32, limit: 2, ..sales(Mode::Left) };
        let answer = ask(&mut shop(2), &page).unwrap();
        rows.extend(answer.rows);
        if !answer.more { break; }
    }
    assert_eq!(rows, whole.rows);
    assert_eq!(rows.last().unwrap()[1], Value::Null);
}

#[test]
fn a_large_answer_keeps_only_the_rows_that_it_can_show() {
    let mut pages = shop(1000);
    let many: Vec<_> = (0..20_000).map(|n| {
        let mut row = pages.tables[0].1[0].clone();
        row.key.suffix = format!("{n:05}").into_bytes();
        row
    }).collect();
    pages.tables[0].1 = many;
    pages.ceiling = 4 << 20;
    let answer = ask(&mut pages, &JoinQuery { limit: 3, ..sales(Mode::Inner) }).unwrap();
    assert_eq!(answer.rows.concat(), [id("00000"), int(20), id("00001"), int(20), id("00002"), int(20)]);
    assert!(answer.more);
}

#[test]
fn a_join_that_needs_more_than_it_may_hold_is_refused_whole() {
    let never = wait(read_join(&mut shop(2), &sales(Mode::Inner), Account::new(256))).unwrap_err();
    assert!(never.is(&JOIN_STATE.kind));
    let mut poor = shop(2);
    poor.ceiling = 256;
    assert!(ask(&mut poor, &sales(Mode::Inner)).unwrap_err().is(&Kind::Busy(BusyKind::ResourceExhausted)), "the host can have more later");
}

#[test]
fn a_join_that_no_table_could_answer_is_refused_before_a_read() {
    let inner = || sales(Mode::Inner);
    let mut later = inner();
    later.joins[0].on[0].left = of(2, "name");
    let mut keyless = inner();
    keyless.joins[1].on.clear();
    for refused in [
        later, keyless,
        JoinQuery { joins: vec![], ..inner() },
        JoinQuery { limit: 0, ..inner() },
        JoinQuery { limit: MAX_JOIN_ROWS + 1, ..inner() },
        JoinQuery { output: JoinOutput::Rows(vec![]), ..inner() },
        JoinQuery { output: JoinOutput::Rows(vec![of(3, "name")]), ..inner() },
        JoinQuery { order: vec![JoinOrder { output: 2, descending: false }], ..inner() },
        JoinQuery { order: vec![JoinOrder { output: 0, descending: false }, JoinOrder { output: 0, descending: true }], ..inner() },
        JoinQuery { joins: vec![joined("customers", Mode::Semi, 0, "customer", "_id")], output: JoinOutput::Rows(vec![of(1, "region")]), ..inner() },
    ] {
        let mut pages = shop(2);
        assert_eq!(ask(&mut pages, &refused).unwrap_err().code, INVALID_PREDICATE);
        assert!(pages.asked.is_empty());
    }
}

#[test]
fn a_column_that_the_table_lacks_or_that_has_no_order_is_refused() {
    let code = |query: JoinQuery| ask(&mut shop(2), &query).unwrap_err().code;
    assert_eq!(code(JoinQuery { output: JoinOutput::Rows(vec![of(1, "_expires")]), ..sales(Mode::Inner) }), INVALID_PREDICATE);
    assert_eq!(code(JoinQuery { output: JoinOutput::Rows(vec![of(1, "color")]), ..sales(Mode::Inner) }), INVALID_PREDICATE);
    let mut unordered = sales(Mode::Inner);
    unordered.joins[0].on[0].right = "shape".into();
    assert_eq!(code(unordered), INVALID_PREDICATE);
}
