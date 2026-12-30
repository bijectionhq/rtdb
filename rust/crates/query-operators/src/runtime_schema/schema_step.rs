//! Which type a runtime schema takes for a value, a parameter and an operator, and what shape an emitted node has.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The inputs that an emitted node keeps.
#[derive(Clone, Copy)]
pub(super) enum NodeShape {
    Leaf,
    /// One input, beside the types of what is aggregated over it.
    Aggregate,
    Unary,
    Binary,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EmittedNode<T, A> {
    Leaf,
    Unary(T),
    Binary(T, T),
    Aggregate { input: T, types: A },
}

/// The retained prefix selects the next physical child.
/// A missing input or failed emission leaves that prefix intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        old(children)@.len() < inputs@.len() ==> call_requires(emit, (&inputs@[old(children)@.len() as int],)),
        old(children)@.len() >= inputs@.len() ==> call_requires(absent, ()),
    ensures ({
        let at = old(children)@.len() as int;
        match out {
            Ok(schema) => at < inputs@.len() && final(children)@.len() == at + 1
                && final(children)@ == old(children)@.push(final(children)@[at])
                && call_ensures(emit, (&inputs@[at],), Ok::<(T, S), E>((final(children)@[at], schema))),
            Err(error) => final(children)@ == old(children)@ && if at < inputs@.len() {
                call_ensures(emit, (&inputs@[at],), Err::<(T, S), E>(error))
            } else {
                call_ensures(absent, (), error)
            },
        }
    }),
))]
pub(super) fn emit_child_step<P, T, S, E, F: FnOnce(&P) -> Result<(T, S), E>, A: FnOnce() -> E>(
    inputs: &[P], children: &mut Vec<T>, emit: F, absent: A,
) -> Result<S, E> {
    let at = children.len();
    if at >= inputs.len() { return Err(absent()); }
    let (runtime, schema) = emit(&inputs[at])?;
    children.push(runtime);
    Ok(schema)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn failed_children_leave_the_same_input_next() {
    let inputs = [2, 5];
    let mut children = Vec::new();
    let emit = |child: &u8| Ok((*child, *child + 1));
    assert_eq!(emit_child_step(&inputs, &mut children, emit, || 9), Ok(3));
    assert_eq!(emit_child_step(&inputs, &mut children, |child| Err::<(u8, u8), _>(*child), || 9), Err(5));
    assert_eq!(children, [2]);
    assert_eq!(emit_child_step(&inputs, &mut children, emit, || 9), Ok(6));
    assert_eq!(emit_child_step(&inputs, &mut children, emit, || 9), Err(9));
    assert_eq!(children, [2, 5]);
}

/// A pair keeps physical order and only asks for the right schema after the left succeeds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first is Ok ==> call_requires(second, ()),
    ensures match first {
        Err(error) => out == Err::<(S, S), E>(error),
        Ok(left) => match out {
            Ok((a, b)) => a == left && call_ensures(second, (), Ok::<S, E>(b)),
            Err(error) => call_ensures(second, (), Err::<S, E>(error)),
        },
    },
))]
pub(super) fn emit_pair_step<S, E, F: FnOnce() -> Result<S, E>>(
    first: Result<S, E>, second: F,
) -> Result<(S, S), E> {
    let left = first?;
    let right = second()?;
    Ok((left, right))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn paired_schemas_stop_at_the_first_refusal_and_preserve_both_positions() {
    assert_eq!(emit_pair_step(Err::<u8, _>(3), || panic!()), Err(3));
    assert_eq!(emit_pair_step(Ok(5), || Err(7)), Err(7));
    assert_eq!(emit_pair_step(Ok(5), || Ok::<_, u8>(9)), Ok((5, 9)));
}

/// Keep the emitted dependent child with the output derived from it and the input.
/// A failure at either stage must reach the parent without installing a child.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires dependent matches Ok(child) ==> call_requires(project, (&input, &child)),
    ensures match dependent {
        Err(error) => out == Err::<(T, S), E>(error),
        Ok(child) => match out {
            Ok((kept, schema)) => kept == child && call_ensures(project, (&input, &child), Ok::<S, E>(schema)),
            Err(error) => call_ensures(project, (&input, &child), Err::<S, E>(error)),
        },
    },
))]
pub(super) fn dependent_output_step<S, T, E, F: FnOnce(&S, &T) -> Result<S, E>>(
    input: S, dependent: Result<T, E>, project: F,
) -> Result<(T, S), E> {
    let child = dependent?;
    let schema = project(&input, &child)?;
    Ok((child, schema))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn dependent_outputs_keep_the_child_only_after_both_checks_succeed() {
    assert_eq!(dependent_output_step(2, Err::<u8, _>(3), |_, _| panic!()), Err(3));
    assert_eq!(dependent_output_step(2, Ok(5), |_, child| Err(*child)), Err(5));
    assert_eq!(dependent_output_step(2, Ok(5), |a, b| Ok::<_, u8>(*a * 10 + *b)), Ok((5, 25)));
}

/// Check a written predicate against both inputs before applying join output nullability.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        condition matches Some(expr) ==> call_requires(check, (expr, left, right)),
        call_requires(result, (left, right)),
    ensures match condition {
        None => call_ensures(result, (left, right), out),
        Some(expr) => (out matches Err(error) && call_ensures(check, (expr, left, right), Err::<(), E>(error)))
            || (call_ensures(check, (expr, left, right), Ok::<(), E>(())) && call_ensures(result, (left, right), out)),
    },
))]
pub(super) fn join_schema_step<S: Copy, P, T, E, C: FnOnce(P, S, S) -> Result<(), E>, R: FnOnce(S, S) -> Result<T, E>>(
    left: S, right: S, condition: Option<P>, check: C, result: R,
) -> Result<T, E> {
    if let Some(expr) = condition { check(expr, left, right)?; }
    result(left, right)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn join_checks_precede_output_typing_and_keep_input_order() {
    let output = |a, b| Ok::<_, u8>((a, b));
    assert_eq!(join_schema_step(3, 5, None::<u8>, |_, _, _| panic!(), output), Ok((3, 5)));
    let check = |expr, a, b| if (expr, a, b) == (7, 3, 5) { Ok(()) } else { Err(expr) };
    assert_eq!(join_schema_step(3, 5, Some(7), check, output), Ok((3, 5)));
    assert_eq!(join_schema_step(3, 5, Some(9), check, |_, _| -> Result<(), _> { panic!() }), Err(9));
    assert_eq!(join_schema_step(3, 5, Some(7), check, |_, _| Err::<(), _>(11)), Err(11));
}

/// Retain the types paired with the emitted schema only after the aggregate succeeds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires input matches Ok(schema) ==> call_requires(emit, (schema,)),
    ensures
        input matches Err(error) ==> out == Err::<S, E>(error),
        out is Err ==> *final(types) == *old(types),
        input matches Ok(schema) ==> match out {
            Ok(output) => match *final(types) {
                Some(kept) => call_ensures(emit, (schema,), Ok::<(S, A), E>((output, kept))),
                None => false,
            },
            Err(error) => call_ensures(emit, (schema,), Err::<(S, A), E>(error)),
        },
))]
pub(super) fn emit_aggregate_step<S, A, E, F: FnOnce(S) -> Result<(S, A), E>>(
    input: Result<S, E>, types: &mut Option<A>, emit: F,
) -> Result<S, E> {
    let (schema, emitted) = emit(input?)?;
    *types = Some(emitted);
    Ok(schema)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn aggregate_types_are_installed_only_with_their_output_schema() {
    let mut types = Some(3);
    assert_eq!(emit_aggregate_step(Err::<u8, _>(5), &mut types, |_| panic!()), Err(5));
    assert_eq!(types, Some(3));
    assert_eq!(emit_aggregate_step(Ok(7), &mut types, Err), Err(7));
    assert_eq!(types, Some(3));
    let mut types = None;
    assert_eq!(emit_aggregate_step(Ok::<_, u8>(11), &mut types, |n| Ok((n + 1, n + 2))), Ok(12));
    assert_eq!(types, Some(13));
}

/// Transfer the emitted children in physical order, keeping the aggregate types with their input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if children@.len() == 0 {
        Some(EmittedNode::Leaf)
    } else if children@.len() == 1 {
        match aggregates {
            Some(types) => Some(EmittedNode::Aggregate { input: children@[0], types }),
            None => Some(EmittedNode::Unary(children@[0])),
        }
    } else if children@.len() == 2 {
        Some(EmittedNode::Binary(children@[0], children@[1]))
    } else {
        None
    },
))]
pub(super) fn emitted_step<T, A>(mut children: Vec<T>, aggregates: Option<A>) -> Option<EmittedNode<T, A>> {
    match node_shape(children.len(), aggregates.is_some())? {
        NodeShape::Leaf => Some(EmittedNode::Leaf),
        NodeShape::Unary => Some(EmittedNode::Unary(children.pop()?)),
        NodeShape::Aggregate => Some(EmittedNode::Aggregate { input: children.pop()?, types: aggregates? }),
        NodeShape::Binary => {
            let right = children.pop()?;
            let left = children.pop()?;
            Some(EmittedNode::Binary(left, right))
        }
    }
}

/// Keep the output schema paired with its emitted node, refusing an invalid physical arity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires node is None ==> call_requires(invalid, ()),
    ensures match node {
        Some(ready) => out == Ok::<(S, EmittedNode<T, A>), E>((schema, ready)),
        None => out matches Err(error) && call_ensures(invalid, (), error),
    },
))]
pub(super) fn finish_emission_step<S, T, A, E, F: FnOnce() -> E>(
    schema: S, node: Option<EmittedNode<T, A>>, invalid: F,
) -> Result<(S, EmittedNode<T, A>), E> {
    match node {
        Some(ready) => Ok((schema, ready)),
        None => Err(invalid()),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_valid_shapes_retain_the_output_schema() {
    let pair = emitted_step(vec![2, 5], None::<u8>);
    assert!(matches!(finish_emission_step(7, pair, || -> u8 { panic!() }), Ok((7, EmittedNode::Binary(2, 5)))));
    let invalid = emitted_step(vec![2, 5, 9], None::<u8>);
    assert!(matches!(finish_emission_step(7, invalid, || 11), Err(11)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match node {
        EmittedNode::Leaf => out is None,
        EmittedNode::Unary(input) | EmittedNode::Aggregate { input, .. } =>
            out == if index == 0 { Some(input) } else { None },
        EmittedNode::Binary(left, right) =>
            out == if index == 0 { Some(left) } else if index == 1 { Some(right) } else { None },
    },
))]
pub(super) fn child_step<T, A>(node: &EmittedNode<T, A>, index: usize) -> Option<&T> {
    match (node, index) {
        (EmittedNode::Unary(input) | EmittedNode::Aggregate { input, .. } | EmittedNode::Binary(input, _), 0) => Some(input),
        (EmittedNode::Binary(_, right), 1) => Some(right),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match node {
        EmittedNode::Aggregate { types, .. } => out == Some(types),
        EmittedNode::Leaf | EmittedNode::Unary(_) | EmittedNode::Binary(_, _) => out is None,
    },
))]
pub(super) fn aggregate_step<T, A>(node: &EmittedNode<T, A>) -> Option<&A> {
    match node {
        EmittedNode::Aggregate { types, .. } => Some(types),
        EmittedNode::Leaf | EmittedNode::Unary(_) | EmittedNode::Binary(_, _) => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn emitted_inputs_keep_order_and_aggregate_types() {
    let pair = emitted_step(vec![7, 9], None::<u8>).unwrap();
    assert_eq!(child_step(&pair, 0), Some(&7));
    assert_eq!(child_step(&pair, 1), Some(&9));
    assert_eq!(child_step(&pair, 2), None);
    assert_eq!(aggregate_step(&pair), None);
    assert_eq!(aggregate_step(&EmittedNode::<u8, u8>::Leaf), None);
    assert_eq!(aggregate_step(&EmittedNode::<u8, u8>::Unary(11)), None);
    let aggregate = emitted_step(vec![11], Some(13)).unwrap();
    assert_eq!(aggregate_step(&aggregate), Some(&13));
    assert_eq!(child_step(&aggregate, 0), Some(&11));
    assert_eq!(child_step(&aggregate, 1), None);
    assert!(matches!(aggregate, EmittedNode::Aggregate { input: 11, types: 13 }));
    assert!(emitted_step(vec![1, 2, 3], None::<u8>).is_none());
}

/// Where the type of a unary operator comes from.
#[derive(Clone, Copy)]
pub(super) enum UnaryRule {
    /// From the function of the same name, over the type that execution has.
    Function,
    Null,
    /// From the operator over the type that its operand has here.
    Operator,
}

/// Where the type of a binary operator comes from.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BinaryRule<T> {
    /// From the operator over the types that execution has.
    Bitwise,
    /// The plan's own, since both operands have the types that it planned with.
    Planned(T),
    Null,
    /// From the operator over the types that its operands have here.
    Operator,
}

/// What a comparison asks of the types of its operands.
#[derive(Clone, Copy)]
pub(super) enum OperandCheck {
    Ordered,
    Equated,
    Free,
}

/// What `REGEXP_REPLACE` makes of the type of its source.
#[derive(Clone, Copy)]
pub(super) enum SourceRule {
    Null,
    Refused,
    Text,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes that one more parameter type may take: four copies, and a fixed part.
pub(super) open spec fn parameter_bytes(retained: int) -> int { retained * 4 + 512 }

pub(super) open spec fn inputs_of(shape: NodeShape) -> int {
    match shape {
        NodeShape::Leaf => 0,
        NodeShape::Aggregate => 1,
        NodeShape::Unary => 1,
        NodeShape::Binary => 2,
    }
}

/// Whether the operator gives NULL without being asked: an operand came out as NULL that was planned with another type.
pub(super) open spec fn turns_null(planned: bool, null: bool, reads_null: bool) -> bool {
    !planned && null && !reads_null
}

}

/// Whether a value has the type that the plan declares for it. A NULL has it only where the type holds one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (is_null && !nullable)))]
pub(super) fn keeps_declared(is_null: bool, nullable: bool) -> bool {
    !is_null || nullable
}

/// Infer the value type only when the declaration is missing or cannot represent the value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        match declared {
            Some((ty, nullable)) => if !is_null || nullable {
                call_requires(keep, (ty,))
            } else {
                call_requires(infer, ())
            },
            None => call_requires(infer, ()),
        },
    ensures
        match declared {
            Some((ty, nullable)) => if is_null && !nullable {
                call_ensures(infer, (), out)
            } else {
                call_ensures(keep, (ty,), out)
            },
            None => call_ensures(infer, (), out),
        },
))]
pub(super) fn value_type_step<T, U, D: FnOnce(T) -> U, F: FnOnce() -> U>(
    declared: Option<(T, bool)>, is_null: bool, keep: D, infer: F,
) -> U {
    match declared {
        Some((ty, nullable)) if keeps_declared(is_null, nullable) => keep(ty),
        _ => infer(),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_missing_or_incompatible_declarations_infer_the_value_type() {
    assert_eq!(value_type_step(None::<(u8, bool)>, false, |_| panic!(), || 9), 9);
    assert_eq!(value_type_step(Some((3, false)), true, |_| panic!(), || 9), 9);
    assert_eq!(value_type_step(Some((3, true)), true, |ty| ty, || panic!()), 3);
    assert_eq!(value_type_step(Some((3, false)), false, |ty| ty, || panic!()), 3);
}

/// Whether a use of a parameter declares its type: not one that an enclosing node binds, and not one without a type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (local || untyped)))]
pub(super) fn declares(local: bool, untyped: bool) -> bool {
    !local && !untyped
}

/// The first use supplies the type directly. Each later use joins against the accumulated declaration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires previous matches Some(prior) ==> call_requires(join, (prior, next)),
    ensures
        previous is None ==> out == next,
        previous matches Some(prior) ==> call_ensures(join, (prior, next), out),
))]
pub(super) fn merge_declaration<T, F: FnOnce(T, T) -> T>(previous: Option<T>, next: T, join: F) -> T {
    match previous {
        Some(prior) => join(prior, next),
        None => next,
    }
}

/// Only a typed external use can update its own slot.
/// A later use joins against that slot's prior declaration.
#[allow(clippy::indexing_slicing, reason = "The parameter index is checked against the declaration width.")]
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        call_requires(field, ()),
        forall|a: T, b: T| #[trigger] call_requires(join, (a, b)),
    ensures
        if local || untyped || index >= old(slots)@.len() {
            final(slots)@ == old(slots)@
        } else {
            final(slots)@.len() == old(slots)@.len()
            && final(slots)@ == old(slots)@.update(index as int, final(slots)@[index as int])
            && match final(slots)@[index as int] {
                None => false,
                Some(ty) => match old(slots)@[index as int] {
                    None => call_ensures(field, (), ty),
                    Some(prior) => exists|next: T| #[trigger] call_ensures(field, (), next)
                        && call_ensures(join, (prior, next), ty),
                },
            }
        },
))]
pub(super) fn declare_step<T, F: FnOnce() -> T, J: FnOnce(T, T) -> T>(
    slots: &mut [Option<T>], index: usize, local: bool, untyped: bool, field: F, join: J,
) {
    if !declares(local, untyped) { return; }
    let next = field();
    if index < slots.len() {
        let prior = slots[index].take();
        slots[index] = Some(merge_declaration(prior, next, join));
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn declarations_preserve_other_slots_and_join_in_use_order() {
    let mut slots = [Some(1), None];
    for (local, untyped) in [(true, false), (false, true)] {
        declare_step(&mut slots, 0, local, untyped, || panic!(), |_, _| panic!());
    }
    declare_step(&mut slots, 2, false, false, || 9, |_, _| panic!());
    declare_step(&mut slots, 1, false, false, || 3, |_, _| panic!());
    declare_step(&mut slots, 1, false, false, || 5, |a, b| a * 10 + b);
    assert_eq!(slots, [Some(1), Some(35)]);
}

/// A resolved field type takes precedence over the caller's fallback.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires resolved is None ==> call_requires(fallback, ()),
    ensures
        resolved matches Some(found) ==> out == found,
        resolved is None ==> call_ensures(fallback, (), out),
))]
pub(super) fn resolved_type<T, F: FnOnce() -> T>(resolved: Option<T>, fallback: F) -> T {
    match resolved {
        Some(found) => found,
        None => fallback(),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_first_declaration_skips_the_join_and_a_resolved_field_skips_the_fallback() {
    let first = merge_declaration(None, 3, |_, _| panic!());
    assert_eq!(first, 3);
    let joined = merge_declaration(Some(first), 7, |prior, next| prior * 10 + next);
    assert_eq!(joined, 37);
    assert_eq!(resolved_type(Some(joined), || panic!()), 37);
    assert_eq!(resolved_type(None, || 9), 9);
}

/// A local or execution binding takes precedence over the type written on a parameter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bound is None && !untyped ==> call_requires(declared, ()),
    ensures
        bound matches Some(actual) ==> out == actual,
        bound is None && untyped ==> out == null,
        bound is None && !untyped ==> call_ensures(declared, (), out),
))]
pub(super) fn parameter_type<T, F: FnOnce() -> T>(bound: Option<T>, untyped: bool, null: T, declared: F) -> T {
    match bound {
        Some(actual) => actual,
        None if untyped => null,
        None => declared(),
    }
}

/// Depth zero is the last pushed scope. A missing scope must not resolve against another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> depth >= scopes@.len(),
    out matches Some(scope) ==> depth < scopes@.len() && *scope == scopes@[scopes@.len() - 1 - depth],
))]
pub(super) fn outer_scope<T>(scopes: &[T], depth: usize) -> Option<&T> {
    if depth < scopes.len() { Some(&scopes[scopes.len() - 1 - depth]) } else { None }
}

/// A dependent relation sees its own input first and all enclosing scopes one level deeper.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == scopes@.push(input),
))]
pub(super) fn dependent_scopes<T>(mut scopes: Vec<T>, input: T) -> Vec<T> {
    scopes.push(input);
    scopes
}

/// A simple CASE checks the test against its operand before typing the result.
/// A searched CASE has no operand to compare.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match operand {
        None => call_requires(value, ()),
        Some(ty) => call_requires(compare, (ty,))
            && (call_ensures(compare, (ty,), Ok::<(), E>(())) ==> call_requires(value, ())),
    },
    ensures match operand {
        None => call_ensures(value, (), out),
        Some(ty) => (call_ensures(compare, (ty,), Ok::<(), E>(())) && call_ensures(value, (), out))
            || (out matches Err(error) && call_ensures(compare, (ty,), Err::<(), E>(error))),
    },
))]
pub(super) fn case_branch_step<A, T, E, C: FnOnce(A) -> Result<(), E>, V: FnOnce() -> Result<T, E>>(
    operand: Option<A>, compare: C, value: V,
) -> Result<T, E> {
    if let Some(ty) = operand { compare(ty)?; }
    value()
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn case_comparison_refusal_precedes_the_branch_result() {
    assert_eq!(case_branch_step(None::<u8>, |_| panic!(), || Ok::<_, u8>(3)), Ok(3));
    assert_eq!(case_branch_step(Some(5), Err, || -> Result<u8, _> { panic!() }), Err(5));
    assert_eq!(case_branch_step(Some(5), |_| Ok(()), || Err::<u8, _>(7)), Err(7));
}

/// Type every input in written order, preserving the first refusal.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the input index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < items@.len() ==> #[trigger] check.requires((&items@[i],)),
    ensures
        out is Ok ==> forall|i: int| 0 <= i < items@.len() ==>
            #[trigger] check.ensures((&items@[i],), Ok::<(), E>(())),
        out is Err ==> exists|at: int| 0 <= at < items@.len()
            && #[trigger] check.ensures((&items@[at],), out)
            && (forall|i: int| 0 <= i < at ==> #[trigger] check.ensures((&items@[i],), Ok::<(), E>(()))),
))]
pub(super) fn check_inputs_step<T, E, F: Fn(&T) -> Result<(), E>>(items: &[T], check: F) -> Result<(), E> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= items@.len(),
            forall|i: int| 0 <= i < items@.len() ==> #[trigger] check.requires((&items@[i],)),
            forall|i: int| 0 <= i < at ==> #[trigger] check.ensures((&items@[i],), Ok::<(), E>(())),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        check(&items[at])?;
        at += 1;
    }
    Ok(())
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn runtime_input_checks_stop_before_the_item_after_a_refusal() {
    let check = |value: &u8| match *value {
        0 => Ok(()),
        1 => Err(7),
        _ => panic!(),
    };
    assert_eq!(check_inputs_step(&[], check), Ok(()));
    assert_eq!(check_inputs_step(&[0, 0], check), Ok(()));
    assert_eq!(check_inputs_step(&[0, 1, 2], check), Err(7));
}

/// Check a filter before the aggregate ordering expressions or the mark comparison.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        filter matches Some(expr) ==> call_requires(check, (expr,)),
        filter is None ==> call_requires(next, ()),
        filter matches Some(expr) && call_ensures(check, (expr,), Ok::<(), E>(())) ==> call_requires(next, ()),
    ensures match filter {
        None => call_ensures(next, (), out),
        Some(expr) => (out is Err && call_ensures(check, (expr,), out))
            || (call_ensures(check, (expr,), Ok::<(), E>(())) && call_ensures(next, (), out)),
    },
))]
pub(super) fn after_filter_step<T, E, C: FnOnce(T) -> Result<(), E>, O: FnOnce() -> Result<(), E>>(
    filter: Option<T>, check: C, next: O,
) -> Result<(), E> {
    if let Some(expr) = filter { check(expr)?; }
    next()
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn aggregate_ordering_waits_for_the_optional_filter() {
    assert_eq!(after_filter_step(None::<u8>, |_| panic!(), || Err(2)), Err(2));
    assert_eq!(after_filter_step(Some(3), Err, || panic!()), Err(3));
    assert_eq!(after_filter_step(Some(3), |_| Ok(()), || Err(5)), Err(5));
    assert_eq!(after_filter_step(Some(3), |_| Ok(()), || Ok::<_, u8>(())), Ok(()));
}

/// An absent argument gets the empty type.
/// An argument error takes precedence over errors in the filter or ordering.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match argument {
        Some(Err(_)) => true,
        _ => call_requires(modifiers, ()),
    },
    ensures match argument {
        Some(Err(error)) => out == Err::<T, E>(error),
        _ => match out {
            Ok(ty) => call_ensures(modifiers, (), Ok::<(), E>(())) && match argument {
                None => ty == empty,
                Some(result) => result == Ok::<T, E>(ty),
            },
            Err(error) => call_ensures(modifiers, (), Err::<(), E>(error)),
        },
    },
))]
pub(super) fn aggregate_input_step<T, E, F: FnOnce() -> Result<(), E>>(
    argument: Option<Result<T, E>>, empty: T, modifiers: F,
) -> Result<T, E> {
    let ty = match argument {
        Some(result) => result?,
        None => empty,
    };
    modifiers()?;
    Ok(ty)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn aggregate_arguments_preserve_type_and_first_refusal() {
    assert_eq!(aggregate_input_step(None, 0, || Ok(())), Ok::<_, u8>(0));
    assert_eq!(aggregate_input_step(Some(Ok(3)), 0, || Ok(())), Ok::<_, u8>(3));
    assert_eq!(aggregate_input_step(Some(Err(5)), 0, || panic!()), Err(5));
    assert_eq!(aggregate_input_step(None, 0, || Err(7)), Err(7));
    assert_eq!(aggregate_input_step(Some(Ok(3)), 0, || Err(7)), Err(7));
}

/// BETWEEN checks both bounds against the operand. A lower-bound refusal comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        compare.requires((operand, low)),
        compare.ensures((operand, low), Ok::<(), E>(())) ==> compare.requires((operand, high)),
    ensures
        (out matches Err(error) && compare.ensures((operand, low), Err::<(), E>(error)))
        || (compare.ensures((operand, low), Ok::<(), E>(())) && compare.ensures((operand, high), out)),
))]
pub(super) fn between_step<T: Copy, E, F: Fn(T, T) -> Result<(), E>>(
    operand: T, low: T, high: T, compare: F,
) -> Result<(), E> {
    compare(operand, low)?;
    compare(operand, high)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn between_checks_the_upper_bound_only_after_the_lower_bound_passes() {
    assert_eq!(between_step(3, 5, 7, |operand, bound| {
        assert_eq!((operand, bound), (3, 5));
        Err(bound)
    }), Err(5));
    let check = |operand, bound| if operand == bound { Ok(()) } else { Err((operand, bound)) };
    assert_eq!(between_step(3, 3, 7, check), Err((3, 7)));
    assert_eq!(between_step(3, 3, 3, check), Ok(()));
}

/// Only binary equality calls require a comparable pair, even when the plan type still applies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (equality && types@.len() == 2),
    out matches Some((left, right)) ==> types@.len() == 2 && *left == types@[0] && *right == types@[1],
))]
pub(super) fn equality_pair_step<T>(equality: bool, types: &[T]) -> Option<(&T, &T)> {
    if equality && types.len() == 2 { Some((&types[0], &types[1])) } else { None }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum CallRule<T> {
    Coalesce,
    Replacement(T),
    Ordinary,
}

/// Only REGEXP_REPLACE inspects literal syntax before ordinary overload selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !coalesce && regexp ==> call_requires(literals, ()),
    ensures match out {
        CallRule::Coalesce => coalesce,
        CallRule::Replacement(parts) => !coalesce && regexp && call_ensures(literals, (), Some(parts)),
        CallRule::Ordinary => !coalesce && (!regexp || call_ensures(literals, (), None::<T>)),
    },
))]
pub(super) fn call_type_step<T, F: FnOnce() -> Option<T>>(coalesce: bool, regexp: bool, literals: F) -> CallRule<T> {
    if coalesce { return CallRule::Coalesce; }
    if !regexp { return CallRule::Ordinary; }
    match literals() {
        Some(parts) => CallRule::Replacement(parts),
        None => CallRule::Ordinary,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn replacement_typing_requires_both_the_function_and_literal_arguments() {
    assert_eq!(call_type_step(true, false, || panic!()), CallRule::<u8>::Coalesce);
    assert_eq!(call_type_step(false, false, || panic!()), CallRule::<u8>::Ordinary);
    assert_eq!(call_type_step(false, true, || None), CallRule::<u8>::Ordinary);
    assert_eq!(call_type_step(false, true, || Some(7)), CallRule::Replacement(7));
}

/// Equality validation precedes both declared type reuse and fresh overload selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        pair matches Some((left, right)) ==> call_requires(check, (left, right)),
        call_requires(resolve, ()),
    ensures match pair {
        None => call_ensures(resolve, (), out),
        Some((left, right)) => (out matches Err(error) && call_ensures(check, (left, right), Err::<(), E>(error)))
            || (call_ensures(check, (left, right), Ok::<(), E>(())) && call_ensures(resolve, (), out)),
    },
))]
pub(super) fn checked_call_step<T, U, E, C: FnOnce(T, T) -> Result<(), E>, R: FnOnce() -> Result<U, E>>(
    pair: Option<(T, T)>, check: C, resolve: R,
) -> Result<U, E> {
    if let Some((left, right)) = pair { check(left, right)?; }
    resolve()
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn equality_refusal_preempts_resolution_even_with_an_unchanged_plan() {
    let check = |left, right| if (left, right) == (3, 5) { Ok(()) } else { Err(7) };
    assert_eq!(checked_call_step(None::<(u8, u8)>, |_, _| panic!(), || Ok::<_, u8>(9)), Ok(9));
    assert_eq!(checked_call_step(Some((5, 3)), check, || -> Result<u8, _> { panic!() }), Err(7));
    assert_eq!(checked_call_step(Some((3, 5)), check, || Ok(9)), Ok(9));
    assert_eq!(checked_call_step(Some((3, 5)), check, || Err::<u8, _>(11)), Err(11));
}

/// Changed input types require a fresh field lookup or overload selection, including any refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        agrees ==> call_requires(declared, ()),
        !agrees ==> call_requires(infer, ()),
    ensures
        agrees ==> match out {
            Ok(ty) => call_ensures(declared, (), ty),
            Err(_) => false,
        },
        !agrees ==> call_ensures(infer, (), out),
))]
pub(super) fn call_result_step<T, E, D: FnOnce() -> T, I: FnOnce() -> Result<T, E>>(
    agrees: bool, declared: D, infer: I,
) -> Result<T, E> {
    if agrees { Ok(declared()) } else { infer() }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn equality_checks_binary_operands_in_order_and_changed_calls_can_refuse() {
    assert_eq!(equality_pair_step(true, &[3, 5]), Some((&3, &5)));
    assert_eq!(equality_pair_step(false, &[3, 5]), None);
    assert_eq!(equality_pair_step(true, &[3]), None);
    assert_eq!(equality_pair_step(true, &[3, 5, 7]), None);
    assert_eq!(call_result_step(true, || 3, || panic!()), Ok::<_, u8>(3));
    assert_eq!(call_result_step(false, || panic!(), || Ok(5)), Ok::<_, u8>(5));
    assert_eq!(call_result_step(false, || 3, || Err(7)), Err(7));
}

/// A projected field may have a declared type wider than the expression in the plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !agrees ==> call_requires(infer, ()),
    ensures
        agrees ==> out == declared,
        !agrees ==> call_ensures(infer, (), out),
))]
pub(super) fn output_type<T, F: FnOnce() -> T>(agrees: bool, declared: T, infer: F) -> T {
    if agrees { declared } else { infer() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nullable ==> call_requires(widen, (ty,)),
    ensures
        nullable ==> call_ensures(widen, (ty,), out),
        !nullable ==> out == ty,
))]
pub(super) fn null_extend<T, F: FnOnce(T) -> T>(ty: T, nullable: bool, widen: F) -> T {
    if nullable { widen(ty) } else { ty }
}

/// EXTEND alone carries all existing columns before the new fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires extend ==> call_requires(input, ()),
    ensures
        !extend ==> out@ == fields@,
        extend ==> exists|prefix: Vec<T>| #[trigger] call_ensures(input, (), prefix)
            && out@ == prefix@ + fields@,
))]
pub(super) fn projection_fields<T, F: FnOnce() -> Vec<T>>(extend: bool, input: F, mut fields: Vec<T>) -> Vec<T> {
    if !extend { return fields; }
    let mut prefix = input();
    prefix.append(&mut fields);
    prefix
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn emitted_fields_and_scopes_preserve_their_order_and_declarations() {
    let scopes = dependent_scopes(vec![1, 2], 3);
    assert_eq!(outer_scope(&scopes, 0), Some(&3));
    assert_eq!(outer_scope(&scopes, 2), Some(&1));
    assert_eq!(projection_fields(true, || vec![1, 2], vec![3, 4]), [1, 2, 3, 4]);
    assert_eq!(projection_fields(false, || panic!(), vec![3, 4]), [3, 4]);
    assert_eq!(output_type(true, 7, || panic!()), 7);
    assert_eq!(output_type(false, 7, || 8), 8);
    assert_eq!(null_extend(7, false, |_| panic!()), 7);
    assert_eq!(null_extend(7, true, |field| field + 1), 8);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left ==> call_requires(right, ()),
    ensures
        out matches Some(plan) ==> plan == expr && left && call_ensures(right, (), true),
        out is None ==> !left || call_ensures(right, (), false),
))]
pub(super) fn binary_plan<T, F: FnOnce() -> bool>(expr: T, left: bool, right: F) -> Option<T> {
    if left && right() { Some(expr) } else { None }
}

/// The reservation of `bytes` with one more parameter type, or `None` where it is more than memory has addresses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(total) => total == bytes + parameter_bytes(retained as int),
        None => bytes + parameter_bytes(retained as int) > usize::MAX,
    },
))]
pub(super) fn with_parameter(bytes: usize, retained: usize) -> Option<usize> {
    if retained > (usize::MAX - 512) / 4 {
        return None;
    }
    let more = retained * 4 + 512;
    if bytes > usize::MAX - more { None } else { Some(bytes + more) }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ScanField { Declared, Null, Execution }

/// Arrow output preserves every declared field.
/// Only execution of a system scan consults the table for absent columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !arrow && system ==> call_requires(present, ()),
    ensures
        out is Declared <==> arrow,
        out is Null ==> !arrow && system && call_ensures(present, (), false),
        out is Execution ==> !arrow && (!system || call_ensures(present, (), true)),
))]
pub(super) fn scan_field_step<F: FnOnce() -> bool>(arrow: bool, system: bool, present: F) -> ScanField {
    if arrow { return ScanField::Declared; }
    if system && !present() { ScanField::Null } else { ScanField::Execution }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_executed_system_fields_depend_on_column_presence() {
    for system in [false, true] {
        assert_eq!(scan_field_step(true, system, || panic!()), ScanField::Declared);
    }
    assert_eq!(scan_field_step(false, false, || panic!()), ScanField::Execution);
    assert_eq!(scan_field_step(false, true, || true), ScanField::Execution);
    assert_eq!(scan_field_step(false, true, || false), ScanField::Null);
}

/// The shape of a node with `inputs` inputs, or `None` for more than a physical node has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(shape) => inputs_of(shape) == inputs && (shape is Aggregate <==> aggregate && inputs == 1),
        None => inputs > 2,
    },
))]
pub(super) fn node_shape(inputs: usize, aggregate: bool) -> Option<NodeShape> {
    match inputs {
        0 => Some(NodeShape::Leaf),
        1 => if aggregate { Some(NodeShape::Aggregate) } else { Some(NodeShape::Unary) },
        2 => Some(NodeShape::Binary),
        _ => None,
    }
}

/// `planned`: the operand has the type that the plan gave it. `null`: it came out as NULL. `reads_null`: the operator says
/// something of a NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Function <==> bit_not,
        out is Null <==> !bit_not && turns_null(planned, null, reads_null),
))]
pub(super) fn unary_rule(bit_not: bool, planned: bool, null: bool, reads_null: bool) -> UnaryRule {
    if bit_not {
        UnaryRule::Function
    } else if !planned && null && !reads_null {
        UnaryRule::Null
    } else {
        UnaryRule::Operator
    }
}

/// `planned`: both operands have the types that the plan gave them. `null`: one of them came out as NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Bitwise <==> bitwise,
        out is Planned <==> !bitwise && planned is Some,
        out matches BinaryRule::Planned(plan) ==> planned == Some(plan),
        out is Null <==> !bitwise && turns_null(planned is Some, null, reads_null),
))]
pub(super) fn binary_rule<T>(bitwise: bool, planned: Option<T>, null: bool, reads_null: bool) -> BinaryRule<T> {
    if bitwise {
        BinaryRule::Bitwise
    } else if let Some(plan) = planned {
        BinaryRule::Planned(plan)
    } else if null && !reads_null {
        BinaryRule::Null
    } else {
        BinaryRule::Operator
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn bindings_shadow_declarations_and_only_matching_operands_keep_the_plan() {
    assert_eq!(parameter_type(Some(7), true, 0, || panic!()), 7);
    assert_eq!(parameter_type(None, true, 0, || panic!()), 0);
    assert_eq!(parameter_type(None, false, 0, || 8), 8);
    assert_eq!(outer_scope(&[4, 5], 0), Some(&5));
    assert_eq!(outer_scope(&[4, 5], 1), Some(&4));
    assert_eq!(outer_scope(&[4, 5], 2), None);
    assert_eq!(outer_scope(&[4, 5], usize::MAX), None);
    assert_eq!(binary_plan(9, false, || panic!()), None);
    assert_eq!(binary_plan(9, true, || false), None);
    let plan = binary_plan(9, true, || true);
    assert!(matches!(binary_rule(false, plan, true, false), BinaryRule::Planned(9)));
    assert!(matches!(binary_rule(true, plan, true, false), BinaryRule::Bitwise));
    assert!(matches!(binary_rule::<u8>(false, None, true, false), BinaryRule::Null));
    assert!(matches!(binary_rule::<u8>(false, None, true, true), BinaryRule::Operator));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ordered <==> orders, out is Equated <==> !orders && equates,
))]
pub(super) fn operand_check(orders: bool, equates: bool) -> OperandCheck {
    if orders {
        OperandCheck::Ordered
    } else if equates {
        OperandCheck::Equated
    } else {
        OperandCheck::Free
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Null <==> null, out is Refused <==> !null && !text,
))]
pub(super) fn source_rule(null: bool, text: bool) -> SourceRule {
    if null {
        SourceRule::Null
    } else if text {
        SourceRule::Text
    } else {
        SourceRule::Refused
    }
}

/// The case flag selects which scalar signature validates the runtime operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    insensitive ==> out == ilike,
    !insensitive ==> out == like,
))]
pub(super) fn like_step<T>(insensitive: bool, like: T, ilike: T) -> T {
    if insensitive { ilike } else { like }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_insensitive_patterns_require_ilike() {
    assert_eq!(like_step(false, 1, 2), 1);
    assert_eq!(like_step(true, 1, 2), 2);
}
