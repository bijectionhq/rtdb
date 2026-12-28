//! Joins on the wire: the request in `ReadRequest.join`, and its rows in `ReadPage.join`.
use rtdb_typed_model::query::{
    equijoin::Mode, join_chain::TupleColumn,
    join_read::{Join, JoinAnswer, JoinMeasure, JoinOn, JoinOrder, JoinOutput, JoinQuery, JoinWindow, WindowOp},
};
use rtdb_wire::status::Status;

use super::{invalid, predicate, predicate_to_wire, value, value_to_wire};
use crate::{v1::tables::{self as proto, join as wire}, status::invalid_request_status};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_step;
use join_step::Judged;

/// A relation or a value is named by a small number. One that has no form on the wire is one that no join has.
fn ordinal(at: usize) -> Result<u32, Status> {
    join_step::word(at).ok_or_else(|| invalid("a join names a relation or a value that it does not have"))
}

fn place(told: Option<u32>) -> Result<usize, Status> {
    join_step::place_of(told).ok_or_else(|| invalid("a join column or order names its place"))
}

fn column_to_wire(column: &TupleColumn) -> Result<wire::Column, Status> {
    Ok(wire::Column { relation: Some(ordinal(column.relation)?), field: column.field.clone() })
}

fn column(told: &wire::Column) -> Result<TupleColumn, Status> {
    Ok(TupleColumn { relation: place(told.relation)?, field: told.field.clone() })
}

fn mode_to_wire(mode: Mode) -> wire::Mode {
    match mode {
        Mode::Inner => wire::Mode::Inner,
        Mode::Left => wire::Mode::Left,
        Mode::Semi => wire::Mode::Semi,
        Mode::Anti => wire::Mode::Anti,
    }
}

fn mode(told: i32) -> Result<Mode, Status> {
    match wire::Mode::try_from(told) {
        Ok(wire::Mode::Inner) => Ok(Mode::Inner),
        Ok(wire::Mode::Left) => Ok(Mode::Left),
        Ok(wire::Mode::Semi) => Ok(Mode::Semi),
        Ok(wire::Mode::Anti) => Ok(Mode::Anti),
        Ok(wire::Mode::Unspecified) | Err(_) => Err(invalid("a join step names its mode")),
    }
}

fn key_to_wire(on: &JoinOn) -> Result<wire::On, Status> {
    Ok(wire::On { left: Some(column_to_wire(&on.left)?), right: on.right.clone() })
}

fn key(told: &wire::On) -> Result<JoinOn, Status> {
    let left = told.left.as_ref().ok_or_else(|| invalid("a join key names its left column"))?;
    Ok(JoinOn { left: column(left)?, right: told.right.clone() })
}

fn step_to_wire(join: &Join) -> Result<wire::Step, Status> {
    let on = join.on.iter().map(key_to_wire).collect::<Result<_, Status>>()?;
    Ok(wire::Step { relation: Some(predicate_to_wire(&join.relation)), mode: mode_to_wire(join.mode).into(), on })
}

fn step(told: &wire::Step) -> Result<Join, Status> {
    let on = told.on.iter().map(key).collect::<Result<_, Status>>()?;
    Ok(Join { relation: predicate(told.relation.as_ref())?, mode: mode(told.mode)?, on })
}

fn measure_to_wire(measure: &JoinMeasure) -> Result<wire::Measure, Status> {
    use wire::measure::Measure as Wire;
    let measure = match measure {
        JoinMeasure::Count => Wire::Count(proto::Empty {}),
        JoinMeasure::Sum(at) => Wire::Sum(column_to_wire(at)?),
        JoinMeasure::Min(at) => Wire::Min(column_to_wire(at)?),
        JoinMeasure::Max(at) => Wire::Max(column_to_wire(at)?),
    };
    Ok(wire::Measure { measure: Some(measure) })
}

fn measure(told: &wire::Measure) -> Result<JoinMeasure, Status> {
    use wire::measure::Measure as Wire;
    match told.measure.as_ref().ok_or_else(|| invalid("a join measure names what it measures"))? {
        Wire::Count(_) => Ok(JoinMeasure::Count),
        Wire::Sum(at) => column(at).map(JoinMeasure::Sum),
        Wire::Min(at) => column(at).map(JoinMeasure::Min),
        Wire::Max(at) => column(at).map(JoinMeasure::Max),
    }
}

fn columns_to_wire(columns: &[TupleColumn]) -> Result<Vec<wire::Column>, Status> { columns.iter().map(column_to_wire).collect() }

fn columns(told: &[wire::Column]) -> Result<Vec<TupleColumn>, Status> { told.iter().map(column).collect() }

fn window_to_wire(window: &JoinWindow) -> Result<wire::Window, Status> {
    use wire::window::Operation;
    let operation = match window.op {
        WindowOp::Deduplicate => Operation::Deduplicate(proto::Empty {}),
        WindowOp::Rank { per_partition_limit } => Operation::Rank(wire::Rank { per_partition_limit }),
    };
    Ok(wire::Window {
        columns: columns_to_wire(&window.columns)?,
        partition_by: window.partition_by.iter().copied().map(ordinal).collect::<Result<_, _>>()?,
        order: window.order.iter().map(order_to_wire).collect::<Result<_, _>>()?,
        operation: Some(operation),
    })
}

fn window(told: &wire::Window) -> Result<JoinWindow, Status> {
    use wire::window::Operation;
    let op = match told.operation.as_ref().ok_or_else(|| invalid("a join window names its operation"))? {
        Operation::Deduplicate(_) => WindowOp::Deduplicate,
        Operation::Rank(rank) => WindowOp::Rank { per_partition_limit: rank.per_partition_limit },
    };
    Ok(JoinWindow {
        columns: columns(&told.columns)?,
        partition_by: told.partition_by.iter().map(|&at| place(Some(at))).collect::<Result<_, _>>()?,
        order: told.order.iter().map(order).collect::<Result<_, _>>()?,
        op,
    })
}

fn output_to_wire(output: &JoinOutput) -> Result<wire::Output, Status> {
    Ok(match output {
        JoinOutput::Window(asked) => wire::Output::Window(window_to_wire(asked)?),
        JoinOutput::Rows(shown) => wire::Output::Rows(wire::Columns { columns: columns_to_wire(shown)? }),
        JoinOutput::Groups { by, measures } => wire::Output::Groups(wire::Groups {
            by: columns_to_wire(by)?, measures: measures.iter().map(measure_to_wire).collect::<Result<_, _>>()?,
        }),
    })
}

fn output(told: Option<&wire::Output>) -> Result<JoinOutput, Status> {
    Ok(match told.ok_or_else(|| invalid("a join names its output"))? {
        wire::Output::Window(told) => JoinOutput::Window(window(told)?),
        wire::Output::Rows(shown) => JoinOutput::Rows(columns(&shown.columns)?),
        wire::Output::Groups(groups) => JoinOutput::Groups {
            by: columns(&groups.by)?,
            measures: groups.measures.iter().map(measure).collect::<Result<_, _>>()?,
        },
    })
}

fn order_to_wire(key: &JoinOrder) -> Result<wire::Order, Status> {
    Ok(wire::Order { output: Some(ordinal(key.output)?), descending: key.descending })
}

fn order(told: &wire::Order) -> Result<JoinOrder, Status> {
    Ok(JoinOrder { output: place(told.output)?, descending: told.descending })
}

pub fn join_to_wire(join: &JoinQuery) -> Result<proto::Join, Status> {
    Ok(proto::Join {
        base: Some(predicate_to_wire(&join.base)),
        steps: join.joins.iter().map(step_to_wire).collect::<Result<_, _>>()?,
        output: Some(output_to_wire(&join.output)?),
        order: join.order.iter().map(order_to_wire).collect::<Result<_, _>>()?,
        skip: join.skip,
        limit: join.limit,
    })
}

/// The join of a request, if it is one that tables could answer.
pub fn join(told: &proto::Join) -> Result<JoinQuery, Status> {
    let join = JoinQuery {
        base: predicate(told.base.as_ref())?,
        joins: told.steps.iter().map(step).collect::<Result<_, _>>()?,
        output: output(told.output.as_ref())?,
        order: told.order.iter().map(order).collect::<Result<_, _>>()?,
        skip: told.skip,
        limit: told.limit,
    };
    join.check().map_err(|refused| invalid_request_status(refused.to_string()))?;
    Ok(join)
}

pub fn join_answer_to_wire(answer: &JoinAnswer) -> proto::JoinRows {
    let row = |values: &Vec<_>| proto::join_rows::Row { values: values.iter().map(value_to_wire).collect() };
    proto::JoinRows { rows: answer.rows.iter().map(row).collect(), more: answer.more }
}

/// The rows of a page, each as wide as the request asked for and no more of them than its limit.
pub fn join_answer(asked: &JoinQuery, told: &proto::JoinRows) -> Result<JoinAnswer, Status> {
    let width = asked.output.width();
    let wide = told.rows.iter().all(|row| join_step::is_wide(row.values.len(), width));
    match join_step::judged(told.rows.len(), asked.limit, wide, told.more) {
        Judged::Taken => {}
        Judged::Unasked => return Err(invalid("a join answered with rows that were not asked for")),
        Judged::Stalled => return Err(invalid("a join that goes on answered nothing")),
    }
    let rows: Vec<Vec<_>> = told.rows.iter().map(|row| row.values.iter().map(|item| value(Some(item))).collect())
        .collect::<Result<_, Status>>()?;
    if let JoinOutput::Window(JoinWindow { op: WindowOp::Rank { per_partition_limit }, .. }) = &asked.output {
        for row in &rows {
            check_rank(row, *per_partition_limit)?;
        }
    }
    Ok(JoinAnswer { rows, more: told.more })
}

fn check_rank(row: &[rtdb_typed_model::model::Value], limit: Option<u32>) -> Result<(), Status> {
    use join_step::RankFault;
    let rank = match row.last() {
        Some(rtdb_typed_model::model::Value::Int64(value)) => Some(*value),
        _ => None,
    };
    join_step::rank_step(rank, limit).map_err(|fault| match fault {
        RankFault::MissingInt64 => invalid("a ranked join ends each row with its Int64 rank"),
        RankFault::OutsideWindow => invalid("a ranked join returned a rank outside the requested window"),
    })
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use rtdb_typed_model::{filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::{TableName, Value}};

    use super::*;

    fn all(name: &str) -> Predicate {
        let filter = Filter::Compare { column: Column::Field("open".into()), op: Compare::Eq, value: Value::Bool(true) };
        Predicate {
            table: TableName::new("app", name).unwrap(), partition_in: [b"shop".to_vec()].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: Some(filter),
        }
    }

    fn of(relation: usize, field: &str) -> TupleColumn { TupleColumn { relation, field: field.into() } }

    fn asked(output: JoinOutput) -> JoinQuery {
        let joined = |name, mode, relation| Join {
            relation: all(name), mode, on: vec![JoinOn { left: of(relation, "key"), right: "_id".into() }],
        };
        JoinQuery {
            base: all("orders"),
            joins: vec![
                joined("customers", Mode::Inner, 0), joined("regions", Mode::Left, 1), joined("holds", Mode::Anti, 0), joined("paid", Mode::Semi, 0),
            ],
            output, order: vec![JoinOrder { output: 1, descending: true }], skip: 7, limit: 2,
        }
    }

    #[test]
    fn a_join_comes_back_from_the_wire_as_it_was_sent() {
        let groups = JoinOutput::Groups {
            by: vec![of(1, "region")],
            measures: vec![JoinMeasure::Count, JoinMeasure::Sum(of(0, "n")), JoinMeasure::Min(of(0, "n")), JoinMeasure::Max(of(2, "n"))],
        };
        for query in [asked(JoinOutput::Rows(vec![of(0, "_id"), of(2, "name")])), asked(groups)] {
            let sent = join_to_wire(&query).unwrap().encode_to_vec();
            assert_eq!(join(&proto::Join::decode(sent.as_slice()).unwrap()).unwrap(), query);
        }
    }

    #[test]
    fn windows_require_an_operation_and_keys_in_the_input_projection() {
        for op in [WindowOp::Deduplicate, WindowOp::Rank { per_partition_limit: None }, WindowOp::Rank { per_partition_limit: Some(3) }] {
            let query = asked(JoinOutput::Window(JoinWindow {
                columns: vec![of(1, "region"), of(0, "n")], partition_by: vec![0],
                order: vec![JoinOrder { output: 1, descending: true }], op,
            }));
            let mut sent = join_to_wire(&query).unwrap();
            assert_eq!(join(&proto::Join::decode(sent.encode_to_vec().as_slice()).unwrap()).unwrap(), query);
            let Some(wire::Output::Window(window)) = &mut sent.output else { panic!() };
            window.order[0].output = Some(2);
            assert!(join(&sent).is_err());
            let Some(wire::Output::Window(window)) = &mut sent.output else { panic!() };
            window.order[0].output = Some(1);
            window.operation = None;
            assert!(join(&sent).is_err());
        }
    }

    #[test]
    fn a_rank_must_be_positive_and_within_the_requested_window() {
        let query = asked(JoinOutput::Window(JoinWindow {
            columns: vec![of(1, "region")], partition_by: vec![], order: vec![],
            op: WindowOp::Rank { per_partition_limit: Some(2) },
        }));
        let sent = |rank| join_answer_to_wire(&JoinAnswer { rows: vec![vec![Value::Null, rank]], more: false });
        assert!(join_answer(&query, &sent(Value::Int64(2))).is_ok());
        assert_eq!(join_answer(&query, &sent(Value::Null)).unwrap_err().message(),
            "a ranked join ends each row with its Int64 rank");
        for rank in [i64::MIN, 0, 3, i64::MAX] {
            assert_eq!(join_answer(&query, &sent(Value::Int64(rank))).unwrap_err().message(),
                "a ranked join returned a rank outside the requested window");
        }
        assert!(check_rank(&[Value::Int64(1)], Some(1)).is_ok());
        assert!(check_rank(&[Value::Int64(i64::MAX)], None).is_ok());
        assert!(check_rank(&[Value::Int64(i64::from(u32::MAX) + 1)], Some(u32::MAX)).is_err());
    }

    #[test]
    fn what_the_wire_leaves_out_is_refused_and_never_read_as_the_base() {
        let sent = join_to_wire(&asked(JoinOutput::Rows(vec![of(0, "_id"), of(2, "name")]))).unwrap();
        let broken: [fn(&mut proto::Join); 6] = [
            |join| join.steps[0].on[0].left.as_mut().unwrap().relation = None,
            |join| join.steps[0].mode = 0,
            |join| join.order[0].output = None,
            |join| join.output = None,
            |join| join.base = None,
            |join| join.limit = 0,
        ];
        for break_it in broken {
            let mut sent = sent.clone();
            break_it(&mut sent);
            assert!(join(&sent).is_err());
        }
    }

    #[test]
    fn an_answer_has_the_width_and_the_rows_that_were_asked_for() {
        let query = asked(JoinOutput::Rows(vec![of(0, "_id"), of(2, "name")]));
        let row = || vec![Value::Id(b"o1".to_vec()), Value::Null];
        let answer = JoinAnswer { rows: vec![row(), row()], more: true };
        assert_eq!(join_answer(&query, &join_answer_to_wire(&answer)).unwrap(), answer);
        for wrong in [
            JoinAnswer { rows: vec![row(), row(), row()], more: false },
            JoinAnswer { rows: vec![vec![Value::Null]], more: false },
            JoinAnswer { rows: vec![], more: true },
        ] {
            assert!(join_answer(&query, &join_answer_to_wire(&wrong)).is_err());
        }
    }
}
