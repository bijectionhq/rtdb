//! Project a logical node into its lowering strategy, physical operator and window key layout.

use rtdb_storage_encoding::logical::{ScalarType, TimeUnit};
use self::WindowKeyLayout as Layout;
use crate::physical_step::{Operator, Storage};
use crate::relation::relation_node::{MaterializedBinding, RelationNode as Node};
use std::sync::Arc;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Planned physical key layout for window input-order reuse.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WindowKeyLayout {
    Null,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
    Bool,
    Utf8,
    Timestamp(TimeUnit, bool),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Lowering<S, E, I, K> {
    Scan(S),
    Filter(E),
    Window(I, K),
    Join,
    Leaf,
    Unary,
    Binary,
}

/// Every lowering consumes exactly the edges of the full input walk, including both edges of a lexical binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Lowering::Scan(_) | Lowering::Leaf => node.inputs().len() == 0,
        Lowering::Filter(_) | Lowering::Window(_, _) | Lowering::Unary => node.inputs().len() == 1,
        Lowering::Join | Lowering::Binary => node.inputs().len() == 2,
    },
    match node {
        Node::Scan(scan) => out == Lowering::Scan(scan),
        Node::Filter { predicate, .. } => out == Lowering::Filter(predicate),
        Node::Window { partition_by, order_by, .. } => out == Lowering::Window(partition_by, order_by),
        Node::Join { .. } => out is Join,
        _ => out is Leaf || out is Unary || out is Binary,
    },
))]
pub(super) fn shape_step<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>(
    node: &Node<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>,
) -> Lowering<&S, &E, &Vec<I>, &Vec<K>> {
    use crate::node_walk::ChildInputs;
    match node {
        Node::Scan(scan) => Lowering::Scan(scan),
        Node::Filter { predicate, .. } => Lowering::Filter(predicate),
        Node::Window { partition_by, order_by, .. } => Lowering::Window(partition_by, order_by),
        Node::Join { .. } => Lowering::Join,
        _ => match node.child_inputs() {
            ChildInputs::Leaf => Lowering::Leaf,
            ChildInputs::One(_) => Lowering::Unary,
            ChildInputs::Pair(_, _) => Lowering::Binary,
        },
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shape<C, P, F, W, J> {
    Scan(P),
    Filter { input: [C; 1], row_number_limit: Option<F> },
    Window { input: [C; 1], input_order: Option<W> },
    Leaf,
    Unary([C; 1]),
    Binary([C; 2]),
    Join { inputs: [C; 2], evidence: Option<J> },
}

/// Consumers see the complete input sequence in the order recorded by lowering.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match shape {
        Shape::Leaf | Shape::Scan(_) => out@.len() == 0,
        Shape::Unary(input) | Shape::Filter { input, .. } | Shape::Window { input, .. } => out@ == input@,
        Shape::Binary(inputs) | Shape::Join { inputs, .. } => out@ == inputs@,
    },
))]
pub(super) fn children_step<C, P, F, W, J>(shape: &Shape<C, P, F, W, J>) -> &[C] {
    match shape {
        Shape::Leaf | Shape::Scan(_) => &[],
        Shape::Unary(input) | Shape::Filter { input, .. } | Shape::Window { input, .. } => input,
        Shape::Binary(inputs) | Shape::Join { inputs, .. } => inputs,
    }
}

/// A strategy sees its own child and arguments. Only joins carry build evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match rule {
        Lowering::Scan(scan) => children@.len() == 0 ==> call_requires(path, (scan,)),
        Lowering::Filter(expr) => children@.len() == 1 ==> call_requires(limit, (&children@[0], expr)),
        Lowering::Window(ids, keys) => children@.len() == 1 ==> call_requires(order, (&children@[0], ids, keys)),
        _ => true,
    },
    ensures
        out is Some <==> children@.len() == match rule {
            Lowering::Scan(_) | Lowering::Leaf => 0nat,
            Lowering::Filter(_) | Lowering::Window(_, _) | Lowering::Unary => 1nat,
            Lowering::Join | Lowering::Binary => 2nat,
        },
        match (rule, out) {
            (_, None) => true,
            (Lowering::Scan(scan), Some(Shape::Scan(selected))) => call_ensures(path, (scan,), selected),
            (Lowering::Filter(expr), Some(Shape::Filter { input, row_number_limit })) =>
                input@[0] == children@[0] && call_ensures(limit, (&children@[0], expr), row_number_limit),
            (Lowering::Window(ids, keys), Some(Shape::Window { input, input_order })) =>
                input@[0] == children@[0] && call_ensures(order, (&children@[0], ids, keys), input_order),
            (Lowering::Leaf, Some(Shape::Leaf)) => true,
            (Lowering::Unary, Some(Shape::Unary(input))) => input@[0] == children@[0],
            (Lowering::Binary, Some(Shape::Binary(inputs))) =>
                inputs@[0] == children@[0] && inputs@[1] == children@[1],
            (Lowering::Join, Some(Shape::Join { inputs, evidence: kept })) =>
                inputs@[0] == children@[0] && inputs@[1] == children@[1] && kept == evidence,
            _ => false,
        },
))]
pub(super) fn inputs_step<
    S, E, I, K, C, P, F, W, J,
    Path: FnOnce(S) -> P, Limit: FnOnce(&C, E) -> Option<F>, Order: FnOnce(&C, I, K) -> Option<W>,
>(
    rule: Lowering<S, E, I, K>, mut children: Vec<C>, evidence: Option<J>, path: Path, limit: Limit, order: Order,
) -> Option<Shape<C, P, F, W, J>> {
    match (rule, children.len()) {
        (Lowering::Scan(scan), 0) => Some(Shape::Scan(path(scan))),
        (Lowering::Filter(expr), 1) => {
            let child = children.pop()?;
            let row_number_limit = limit(&child, expr);
            Some(Shape::Filter { input: [child], row_number_limit })
        }
        (Lowering::Window(ids, keys), 1) => {
            let child = children.pop()?;
            let input_order = order(&child, ids, keys);
            Some(Shape::Window { input: [child], input_order })
        }
        (Lowering::Leaf, 0) => Some(Shape::Leaf),
        (Lowering::Unary, 1) => Some(Shape::Unary([children.pop()?])),
        (Lowering::Binary, 2) => {
            let right = children.pop()?;
            Some(Shape::Binary([children.pop()?, right]))
        }
        (Lowering::Join, 2) => {
            let right = children.pop()?;
            Some(Shape::Join { inputs: [children.pop()?, right], evidence })
        }
        _ => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn lowering_preserves_child_order_and_strategy_arguments() {
    let lower = |rule: Lowering<u8, u8, u8, u8>, children: Vec<u8>| {
        inputs_step(rule, children, Some(9), |scan| scan, |child, expr| Some((*child, expr)),
            |child, ids, keys| Some((*child, ids, keys)))
    };
    assert!(matches!(lower(Lowering::Scan(3), vec![]), Some(Shape::Scan(3))));
    assert!(matches!(lower(Lowering::Filter(3), vec![2]),
        Some(Shape::Filter { input: [2], row_number_limit: Some((2, 3)) })));
    assert!(matches!(lower(Lowering::Window(3, 5), vec![2]),
        Some(Shape::Window { input: [2], input_order: Some((2, 3, 5)) })));
    assert!(matches!(lower(Lowering::Binary, vec![2, 7]), Some(Shape::Binary([2, 7]))));
    assert!(matches!(lower(Lowering::Join, vec![2, 7]), Some(Shape::Join { inputs: [2, 7], evidence: Some(9) })));
    assert!(lower(Lowering::Join, vec![2]).is_none());
    assert!(lower(Lowering::Filter(1), vec![2, 7]).is_none());
    assert!(lower(Lowering::Leaf, vec![2]).is_none());
    assert!(children_step(&lower(Lowering::Scan(3), vec![]).unwrap()).is_empty());
    assert_eq!(children_step(&lower(Lowering::Window(3, 5), vec![2]).unwrap()), &[2]);
    assert_eq!(children_step(&lower(Lowering::Join, vec![2, 7]).unwrap()), &[2, 7]);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *scalar {
        ScalarType::I8 => Some(Layout::I8),
        ScalarType::I16 => Some(Layout::I16),
        ScalarType::I32 => Some(Layout::I32),
        ScalarType::I64 => Some(Layout::I64),
        ScalarType::F32 => Some(Layout::F32),
        ScalarType::F64 => Some(Layout::F64),
        ScalarType::Bool => Some(Layout::Bool),
        ScalarType::Utf8 => Some(Layout::Utf8),
        ScalarType::Timestamp { unit, timezone } => Some(Layout::Timestamp(unit, timezone is Some)),
        _ => None,
    },
))]
pub(super) fn layout_step(scalar: &ScalarType) -> Option<Layout> {
    Some(match scalar {
        ScalarType::I8 => Layout::I8,
        ScalarType::I16 => Layout::I16,
        ScalarType::I32 => Layout::I32,
        ScalarType::I64 => Layout::I64,
        ScalarType::F32 => Layout::F32,
        ScalarType::F64 => Layout::F64,
        ScalarType::Bool => Layout::Bool,
        ScalarType::Utf8 => Layout::Utf8,
        ScalarType::Timestamp { unit, timezone } => Layout::Timestamp(*unit, timezone.is_some()),
        _ => return None,
    })
}

/// A numeric window can reuse only the signed integer and float layouts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *scalar {
        ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 => Storage::Integer,
        ScalarType::F32 | ScalarType::F64 => Storage::Float,
        _ => Storage::Other,
    },
))]
pub(super) fn numeric_storage_step(scalar: &ScalarType) -> Storage {
    match layout_step(scalar) {
        Some(Layout::I8) | Some(Layout::I16) | Some(Layout::I32) | Some(Layout::I64) => Storage::Integer,
        Some(Layout::F32) | Some(Layout::F64) => Storage::Float,
        Some(Layout::Null) | Some(Layout::Bool) | Some(Layout::Utf8) | Some(Layout::Timestamp(..)) | None => Storage::Other,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn numeric_keys_exclude_non_numeric_layouts() {
    for ty in [ScalarType::I8, ScalarType::I16, ScalarType::I32, ScalarType::I64] {
        assert!(matches!(numeric_storage_step(&ty), Storage::Integer));
    }
    for ty in [ScalarType::F32, ScalarType::F64] {
        assert!(matches!(numeric_storage_step(&ty), Storage::Float));
    }
    for ty in [ScalarType::Bool, ScalarType::Utf8, ScalarType::Binary, ScalarType::U64, ScalarType::F16] {
        assert!(matches!(numeric_storage_step(&ty), Storage::Other));
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Planned<T, H, F, W, J> {
    Plain,
    Scan(T, H),
    Filter(F),
    Window(W),
    Join(J),
}

/// Keep the strategy of this physical shape, borrowing window and filter data in place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match (node, shape) {
        (Node::Scan(scan), Shape::Scan(_)) => call_requires(source, (scan,)),
        _ => true,
    },
    ensures match (node, shape) {
        (Node::Scan(scan), Shape::Scan(path)) => out matches Planned::Scan(table, selected)
            && selected == *path && call_ensures(source, (scan,), table),
        (_, Shape::Filter { row_number_limit, .. }) => out == Planned::Filter(match row_number_limit {
            Some(limit) => Some(limit),
            None => None,
        }),
        (_, Shape::Window { input_order, .. }) => out == Planned::Window(match input_order {
            Some(order) => Some(order),
            None => None,
        }),
        (_, Shape::Join { evidence, .. }) => out == Planned::Join(*evidence),
        _ => out is Plain,
    },
))]
pub(super) fn planned_step<
    'a, R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L,
    C, Path: Copy, Limit, Order, Evidence: Copy, Source, Read: FnOnce(&S) -> Source,
>(
    node: &Node<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>,
    shape: &'a Shape<C, Path, Limit, Order, Evidence>, source: Read,
) -> Planned<Source, Path, Option<&'a Limit>, Option<&'a Order>, Option<Evidence>> {
    match (node, shape) {
        (Node::Scan(scan), Shape::Scan(path)) => Planned::Scan(source(scan), *path),
        (_, Shape::Filter { row_number_limit, .. }) => Planned::Filter(row_number_limit.as_ref()),
        (_, Shape::Window { input_order, .. }) => Planned::Window(input_order.as_ref()),
        (_, Shape::Join { evidence, .. }) => Planned::Join(*evidence),
        _ => Planned::Plain,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (node, planned) {
        (Node::Scan(scan), Planned::Scan(source, path)) =>
            out == Some(Operator::Scan { scan, source, path }),
        (Node::Values { rows }, Planned::Plain) =>
            out == Some(Operator::Values { rows }),
        (Node::LiteralPages { pages }, Planned::Plain) =>
            out == Some(Operator::LiteralPages { pages }),
        (Node::ArrowLiteralPages { pages }, Planned::Plain) =>
            out == Some(Operator::ArrowLiteralPages { pages }),
        (Node::List { expr, element, page_rows }, Planned::Plain) =>
            out == Some(Operator::List { expr, element, page_rows: *page_rows }),
        (Node::ColumnTable { expr, element }, Planned::Plain) =>
            out == Some(Operator::ColumnTable { expr, element }),
        (Node::Ordinality { field, scope, .. }, Planned::Plain) =>
            out == Some(Operator::Ordinality { field, scope: *scope }),
        (Node::Project { expressions, .. }, Planned::Plain) =>
            out == Some(Operator::Project { expressions }),
        (Node::Extend { expressions, .. }, Planned::Plain) =>
            out == Some(Operator::Extend { expressions }),
        (Node::Rename { prefix, expressions, .. }, Planned::Plain) =>
            out matches Some(Operator::Rename { prefix: text, expressions: fields })
                && text@ == prefix@ && fields == expressions,
        (Node::Let { binding, .. }, Planned::Plain) =>
            out == Some(Operator::Let { binding }),
        (Node::Reference { binding }, Planned::Plain) =>
            out == Some(Operator::Reference { binding }),
        (Node::Filter { predicate, .. }, Planned::Filter(row_number_limit)) =>
            out == Some(Operator::Filter { predicate, row_number_limit }),
        (Node::Join { kind, condition, .. }, Planned::Join(evidence)) =>
            out == Some(Operator::Join { kind: *kind, condition, evidence }),
        (Node::Apply { arguments, kind, output, .. }, Planned::Plain) =>
            out == Some(Operator::Apply { arguments, kind: *kind, output }),
        (Node::Mark { arguments, condition, comparison, output, .. }, Planned::Plain) =>
            out == Some(Operator::Mark { arguments, condition, comparison, output }),
        (Node::Aggregate { groups, aggregates, .. }, Planned::Plain) =>
            out == Some(Operator::Aggregate { groups, aggregates }),
        (Node::Window { partition_by, order_by, expressions, .. }, Planned::Window(input_order)) =>
            out == Some(Operator::Window { partition_by, order_by, expressions, input_order }),
        (Node::Sort { order_by, .. }, Planned::Plain) =>
            out == Some(Operator::Sort { order_by }),
        (Node::SortLimit { order_by, offset, fetch, .. }, Planned::Plain) =>
            out == Some(Operator::SortLimit { order_by, offset, fetch }),
        (Node::Limit { offset, fetch, .. }, Planned::Plain) =>
            out == Some(Operator::Limit { offset, fetch }),
        (Node::Distinct { .. }, Planned::Plain) =>
            out == Some(Operator::Distinct),
        (Node::Set { operator, all, .. }, Planned::Plain) =>
            out == Some(Operator::Set { operator: *operator, all: *all }),
        (Node::Unnest { expr, element, ordinality, outer, .. }, Planned::Plain) =>
            out == Some(Operator::Unnest { expr, element, ordinality, outer: *outer }),
        (Node::PatchGaps { iid, valid_from, valid_to, document, from, to, .. }, Planned::Plain) =>
            out == Some(Operator::PatchGaps { iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from: *from, to: *to, }),
        (Node::Effect { dispatch, args, output, .. }, Planned::Plain) =>
            out == Some(Operator::Effect { dispatch, args, output }),
        _ => out is None,
    },
))]
pub(super) fn operator_step<
    'a, R, E, F, P: Copy, O: Copy, S, N, J: Copy, A: Copy, G, I: Copy, K, W, U: Copy, B: Copy, D, L,
    Source, Path, Limit, Order, Evidence,
>(
    node: &'a Node<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>,
    planned: Planned<Source, Path, Limit, Order, Evidence>,
) -> Option<Operator<
    &'a Vec<Vec<E>>, &'a Vec<Vec<Vec<E>>>, &'a L, &'a E, &'a F, Option<P>, O, &'a S, Source, Path,
    &'a Vec<N>, &'a str, &'a Arc<MaterializedBinding<R>>, Limit, J, &'a Option<E>, Evidence,
    &'a Vec<(usize, E)>, A, &'a Option<F>, &'a Vec<G>, &'a Vec<I>, &'a Vec<K>, &'a Vec<W>, Order,
    U, I, B, &'a D, &'a Vec<E>,
>> {
    use Operator as Op;
    match (node, planned) {
        (Node::Scan(scan), Planned::Scan(source, path)) =>
            Some(Op::Scan { scan, source, path }),
        (Node::Values { rows }, Planned::Plain) =>
            Some(Op::Values { rows }),
        (Node::LiteralPages { pages }, Planned::Plain) =>
            Some(Op::LiteralPages { pages }),
        (Node::ArrowLiteralPages { pages }, Planned::Plain) =>
            Some(Op::ArrowLiteralPages { pages }),
        (Node::List { expr, element, page_rows }, Planned::Plain) =>
            Some(Op::List { expr, element, page_rows: *page_rows }),
        (Node::ColumnTable { expr, element }, Planned::Plain) =>
            Some(Op::ColumnTable { expr, element }),
        (Node::Ordinality { field, scope, .. }, Planned::Plain) =>
            Some(Op::Ordinality { field, scope: *scope }),
        (Node::Project { expressions, .. }, Planned::Plain) =>
            Some(Op::Project { expressions }),
        (Node::Extend { expressions, .. }, Planned::Plain) =>
            Some(Op::Extend { expressions }),
        (Node::Rename { prefix, expressions, .. }, Planned::Plain) =>
            Some(Op::Rename { prefix: prefix.as_str(), expressions }),
        (Node::Let { binding, .. }, Planned::Plain) =>
            Some(Op::Let { binding }),
        (Node::Reference { binding }, Planned::Plain) =>
            Some(Op::Reference { binding }),
        (Node::Filter { predicate, .. }, Planned::Filter(row_number_limit)) =>
            Some(Op::Filter { predicate, row_number_limit }),
        (Node::Join { kind, condition, .. }, Planned::Join(evidence)) =>
            Some(Op::Join { kind: *kind, condition, evidence }),
        (Node::Apply { arguments, kind, output, .. }, Planned::Plain) =>
            Some(Op::Apply { arguments, kind: *kind, output }),
        (Node::Mark { arguments, condition, comparison, output, .. }, Planned::Plain) =>
            Some(Op::Mark { arguments, condition, comparison, output }),
        (Node::Aggregate { groups, aggregates, .. }, Planned::Plain) =>
            Some(Op::Aggregate { groups, aggregates }),
        (Node::Window { partition_by, order_by, expressions, .. }, Planned::Window(input_order)) =>
            Some(Op::Window { partition_by, order_by, expressions, input_order }),
        (Node::Sort { order_by, .. }, Planned::Plain) =>
            Some(Op::Sort { order_by }),
        (Node::SortLimit { order_by, offset, fetch, .. }, Planned::Plain) =>
            Some(Op::SortLimit { order_by, offset, fetch }),
        (Node::Limit { offset, fetch, .. }, Planned::Plain) =>
            Some(Op::Limit { offset, fetch }),
        (Node::Distinct { .. }, Planned::Plain) =>
            Some(Op::Distinct),
        (Node::Set { operator, all, .. }, Planned::Plain) =>
            Some(Op::Set { operator: *operator, all: *all }),
        (Node::Unnest { expr, element, ordinality, outer, .. }, Planned::Plain) =>
            Some(Op::Unnest { expr, element, ordinality, outer: *outer }),
        (Node::PatchGaps { iid, valid_from, valid_to, document, from, to, .. }, Planned::Plain) =>
            Some(Op::PatchGaps { iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from: *from, to: *to, }),
        (Node::Effect { dispatch, args, output, .. }, Planned::Plain) =>
            Some(Op::Effect { dispatch, args, output }),
        _ => None,
    }
}
