//! Kernel capabilities and dispatch, independent of how the caller invokes the selected function.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One implementation per overload, parameterized by the four callback signatures.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Source<R, T, B, S> {
    /// An elementwise function lifted into both row and column forms.
    Elementwise(R),
    /// An elementwise function told the type of its result.
    Typed(T),
    /// A native column function, optionally specialized for a single row.
    Column { batch: B, row: Option<R> },
    /// A total function of a text.
    Text(S),
    /// Row-only evaluation, which blocks lowering.
    Row(R),
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Request { One, Column }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Call<R, T, B, S> { Scalar(R), Typed(T), Batch(B), Text(S) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R: Copy, T: Copy, B: Copy, S: Copy> Source<R, T, B, S> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (Self::Column { batch, row: Some(row) }),
    ))]
    pub const fn column(batch: B, row: R) -> Self {
        Self::Column { batch, row: Some(row) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(self is Row)))]
    pub const fn is_lowered(self) -> bool {
        matches!(self, Self::Elementwise(_) | Self::Typed(_) | Self::Column { .. } | Self::Text(_))
    }

    /// Whether a batch has its own evaluator without a generic lift.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (self is Column || self is Text)))]
    pub const fn is_columnar(self) -> bool {
        matches!(self, Self::Column { .. } | Self::Text(_))
    }

    /// Only the text callback signature guarantees an answer for every admitted input.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (self is Text)))]
    pub const fn is_total(self) -> bool {
        matches!(self, Self::Text(_))
    }

    /// A native column callback serves a single row only when it has no row specialization.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        Self::Row(f) | Self::Elementwise(f) => out == Call::Scalar(f),
        Self::Typed(f) => out == Call::Typed(f),
        Self::Text(f) => out == Call::Text(f),
        Self::Column { batch, row } => match (request, row) {
            (Request::One, Some(f)) => out == Call::Scalar(f),
            _ => out == Call::Batch(batch),
        },
    }))]
    pub(crate) fn call(self, request: Request) -> Call<R, T, B, S> {
        match self {
            Self::Elementwise(f) | Self::Row(f) => Call::Scalar(f),
            Self::Typed(f) => Call::Typed(f),
            Self::Text(text) => Call::Text(text),
            Self::Column { batch, row } => match request {
                Request::Column => Call::Batch(batch),
                Request::One => match row {
                    Some(f) => Call::Scalar(f),
                    None => Call::Batch(batch),
                },
            },
        }
    }
}

/// NULL arrays represent a constant even when annotated.
/// Other annotated arrays need a reader that understands their logical metadata.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ColumnRead { Null, Downcast, Logical }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Null <==> null_type,
    out is Downcast <==> (!null_type && plain),
    out is Logical <==> (!null_type && !plain),
))]
pub(crate) fn column_read(null_type: bool, plain: bool) -> ColumnRead {
    if null_type { ColumnRead::Null }
    else if plain { ColumnRead::Downcast }
    else { ColumnRead::Logical }
}

/// A constant has the same absence semantics for batch input and a single-row lift.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (null || undefined),
    out matches Some(cell) ==> cell == value,
))]
pub(crate) fn constant_cell<T>(value: T, null: bool, undefined: bool) -> Option<T> {
    if null || undefined { None } else { Some(value) }
}

/// Only a result declared NULL supplies a null count.
/// Replace the output by a NULL array only if this preserves all rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> nulls == Some(rows),
    out matches Some(length) ==> length == rows,
))]
pub(crate) fn null_array_len(rows: usize, nulls: Option<usize>) -> Option<usize> {
    match nulls {
        Some(count) if count == rows => Some(rows),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> row % 1024 == 0))]
pub(crate) fn poll_due(row: usize) -> bool {
    row % 1024 == 0
}

#[cfg(verus_keep_ghost)]
verus! {
/// Each argument read so far came from this row, in operand order.
pub(crate) open spec fn inputs<A, T, E, R: Fn(A, usize) -> Result<T, E>>(
    args: Seq<A>, row: usize, read: R, cells: Seq<T>,
) -> bool {
    &&& cells.len() <= args.len()
    &&& forall|j: int| 0 <= j < cells.len() ==> call_ensures(read, (args[j], row), Ok(#[trigger] cells[j]))
}

/// A row stops at cancellation, a refused operand after a successful prefix,
/// or the result of applying the evaluator to the whole argument list.
pub(crate) open spec fn lifted<A, T, E, C: Fn(usize) -> Result<(), E>, R: Fn(A, usize) -> Result<T, E>, F: Fn(&[T]) -> Result<T, E>>(
    args: Seq<A>, row: usize, check: C, read: R, apply: F, result: Result<T, E>,
) -> bool {
    ||| result matches Err(e) && call_ensures(check, (row,), Err(e))
    ||| call_ensures(check, (row,), Ok(())) && (
        (result matches Err(e) && exists|cells: Seq<T>| {
            &&& #[trigger] inputs(args, row, read, cells)
            &&& cells.len() < args.len()
            &&& call_ensures(read, (args[cells.len() as int], row), Err(e))
        })
        || exists|cells: &[T]| {
            &&& inputs(args, row, read, cells@)
            &&& cells@.len() == args.len()
            &&& #[trigger] call_ensures(apply, (cells,), result)
        }
    )
}

pub(crate) open spec fn lifted_prefix<A, T, E, C: Fn(usize) -> Result<(), E>, R: Fn(A, usize) -> Result<T, E>, F: Fn(&[T]) -> Result<T, E>>(
    args: Seq<A>, check: C, read: R, apply: F, values: Seq<T>,
) -> bool {
    forall|i: int| 0 <= i < values.len() ==> lifted(args, i as usize, check, read, apply, Ok(#[trigger] values[i]))
}
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the operand index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(*check, (row,)),
        forall|j: int| 0 <= j < args@.len() ==> #[trigger] call_requires(*read, (args@[j], row)),
        forall|values: &[T]| #[trigger] call_requires(*apply, (values,)),
    ensures lifted(args@, row, *check, *read, *apply, out),
))]
fn lift_row<A: Copy, T, E, C: Fn(usize) -> Result<(), E>, R: Fn(A, usize) -> Result<T, E>, F: Fn(&[T]) -> Result<T, E>>(
    args: &[A], row: usize, cells: &mut Vec<T>, check: &C, read: &R, apply: &F,
) -> Result<T, E> {
    let checked = check(row);
    match checked {
        Ok(unit) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(unit == () && checked == Ok::<(), E>(unit)); }
        }
        Err(error) => return Err(error),
    }
    cells.clear();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            call_ensures(*check, (row,), Ok(())),
            forall|j: int| 0 <= j < args@.len() ==> #[trigger] call_requires(*read, (args@[j], row)),
            forall|values: &[T]| #[trigger] call_requires(*apply, (values,)),
            inputs(args@, row, *read, cells@),
        decreases args@.len() - cells@.len(),
    ))]
    while cells.len() < args.len() {
        let arg = args[cells.len()];
        match read(arg, row) {
            Ok(value) => {
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost previous = cells@; }
                cells.push(value);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int| 0 <= i < cells@.len() implies
                        call_ensures(*read, (args@[i], row), Ok(#[trigger] cells@[i])) by {
                        if i < previous.len() { assert(cells@[i] == previous[i]); }
                    }
                }
            }
            Err(error) => return Err(error),
        }
    }
    apply(cells.as_slice())
}

/// Retain the answer at its row position. A refusal after any successful prefix ends the lift.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|row: usize| row < len ==> #[trigger] call_requires(check, (row,)),
        forall|j: int, row: usize| 0 <= j < args@.len() && row < len ==> #[trigger] call_requires(read, (args@[j], row)),
        forall|values: &[T]| #[trigger] call_requires(apply, (values,)),
    ensures match out {
        Ok(values) => values@.len() == len && lifted_prefix(args@, check, read, apply, values@),
        Err(error) => exists|before: Seq<T>| {
            &&& before.len() < len
            &&& #[trigger] lifted_prefix(args@, check, read, apply, before)
            &&& lifted(args@, before.len() as usize, check, read, apply, Err(error))
        },
    },
))]
pub(crate) fn lift_rows<A: Copy, T, E, C: Fn(usize) -> Result<(), E>, R: Fn(A, usize) -> Result<T, E>, F: Fn(&[T]) -> Result<T, E>>(
    args: &[A], len: usize, check: C, read: R, apply: F,
) -> Result<Vec<T>, E> {
    let mut values = Vec::with_capacity(len);
    let mut cells = Vec::with_capacity(args.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            values@.len() <= len,
            lifted_prefix(args@, check, read, apply, values@),
            forall|row: usize| row < len ==> #[trigger] call_requires(check, (row,)),
            forall|j: int, row: usize| 0 <= j < args@.len() && row < len ==> #[trigger] call_requires(read, (args@[j], row)),
            forall|slice: &[T]| #[trigger] call_requires(apply, (slice,)),
        decreases len - values@.len(),
    ))]
    while values.len() < len {
        match lift_row(args, values.len(), &mut cells, &check, &read, &apply) {
            Ok(value) => {
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost previous = values@; }
                values.push(value);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int| 0 <= i < values@.len() implies
                        lifted(args@, i as usize, check, read, apply, Ok(#[trigger] values@[i])) by {
                        if i < previous.len() { assert(values@[i] == previous[i]); }
                    }
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(values)
}

/// With no declared result, infer the type from all completed rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if nothing { None } else { Some(declared) },
))]
pub(crate) fn lift_type<T>(declared: T, nothing: bool) -> Option<T> {
    if nothing { None } else { Some(declared) }
}

/// Type derivation must read the selected operand or report that it is absent.
#[allow(clippy::indexing_slicing, reason = "The index is below the operand count.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> index < args@.len(),
    out matches Some(arg) ==> *arg == args@[index as int],
))]
pub(crate) fn argument<T>(args: &[T], index: usize) -> Option<&T> {
    if index < args.len() { Some(&args[index]) } else { None }
}

/// Lengths and positions use signed SQL INTEGER in both the row and column kernels.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> length <= i32::MAX,
    out matches Some(count) ==> 0 <= count && count == length,
))]
pub(crate) fn integer_count(length: usize) -> Option<i32> {
    if length > i32::MAX as usize { None } else { Some(length as i32) }
}

/// Reserve six bytes per input byte for case conversion, with an eight-byte minimum.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 6 * bytes <= usize::MAX,
    out matches Some(charge) ==> charge == if 6 * bytes < 8 { 8 } else { 6 * bytes },
))]
pub(crate) fn text_scratch(bytes: usize) -> Option<usize> {
    let expanded = match bytes.checked_mul(6) { Some(size) => size, None => return None };
    Some(if expanded < 8 { 8 } else { expanded })
}

/// Strict scalar calls propagate a missing operand before decoding values.
#[cfg_attr(verus_keep_ghost, verus_spec(null =>
    ensures null == !(!left_null && !right_null),
))]
pub(crate) fn strict_pair_null(left_null: bool, right_null: bool) -> bool {
    left_null || right_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(null =>
    ensures null == !(!first_null && !second_null && !third_null),
))]
pub(crate) fn strict_triple_null(first_null: bool, second_null: bool, third_null: bool) -> bool {
    strict_pair_null(first_null, second_null) || third_null
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn strict_calls_propagate_each_missing_position() {
        for left in [false, true] {
            for right in [false, true] {
                assert_eq!(strict_pair_null(left, right), [left, right].contains(&true));
                for last in [false, true] {
                    assert_eq!(strict_triple_null(left, right, last), [left, right, last].contains(&true));
                }
            }
        }
    }

    type Example = Source<u8, u16, u32, char>;

    #[test]
    fn a_lift_combines_the_operands_of_each_row_in_order() {
        let read = |operand: usize, row: usize| Ok::<_, u8>(operand + row);
        let apply = |cells: &[usize]| Ok(cells[0] * 100 + cells[1]);
        assert_eq!(lift_rows(&[3, 5], 3, |_| Ok(()), read, apply), Ok(vec![305, 406, 507]));
        assert_eq!(lift_rows(&[3, 5], 0, |_| Err(1), read, apply), Ok(vec![]));
        assert_eq!(lift_rows(&[], 2, |_| Ok(()), read, |cells| Ok(cells.len())), Ok(vec![0, 0]));
        assert_eq!(lift_type(7, false), Some(7));
        assert_eq!(lift_type(7, true), None);
    }

    #[test]
    fn a_lift_stops_at_the_first_refusal_without_reading_later_rows() {
        let check = |row| if row == 1 { Err(1) } else { Ok(()) };
        let read = |operand: usize, row: usize| {
            assert!(row <= 1);
            if row == 1 && operand == 5 { Err(2) } else { Ok(operand + row) }
        };
        let apply = |cells: &[usize]| if cells[0] == 4 { Err(3) } else { Ok(cells[0]) };
        assert_eq!(lift_rows(&[3, 5], 3, check, read, apply), Err(1));
        assert_eq!(lift_rows(&[3, 5], 3, |_| Ok(()), read, apply), Err(2));
        assert_eq!(lift_rows(&[3, 6], 3, |_| Ok(()), read, apply), Err(3));
    }

    #[test]
    fn operand_positions_and_counts_stop_at_the_first_missing_value() {
        assert_eq!(argument(&[3, 5], 1), Some(&5));
        assert_eq!(argument(&[3, 5], 2), None);
        assert_eq!(argument(&[3], usize::MAX), None);
        assert_eq!(integer_count(0), Some(0));
        assert_eq!(integer_count(i32::MAX as usize), Some(i32::MAX));
        assert_eq!(integer_count(i32::MAX as usize + 1), None);
    }

    #[test]
    fn text_conversion_charges_the_minimum_and_refuses_a_wrapped_size() {
        assert_eq!(text_scratch(0), Some(8));
        assert_eq!(text_scratch(1), Some(8));
        assert_eq!(text_scratch(2), Some(12));
        let last = usize::MAX / 6;
        assert_eq!(text_scratch(last), Some(last * 6));
        assert_eq!(text_scratch(last + 1), None);
    }

    #[test]
    fn null_arrays_and_missing_constants_bypass_primitive_readers() {
        assert!(matches!(column_read(true, false), ColumnRead::Null));
        assert!(matches!(column_read(true, true), ColumnRead::Null));
        assert!(matches!(column_read(false, false), ColumnRead::Logical));
        assert!(matches!(column_read(false, true), ColumnRead::Downcast));
        assert_eq!(constant_cell(5, true, false), None);
        assert_eq!(constant_cell(5, false, true), None);
        assert_eq!(constant_cell(5, false, false), Some(5));
    }

    #[test]
    fn null_output_preserves_the_cardinality_and_cancellation_starts_at_zero() {
        assert_eq!(null_array_len(0, None), None);
        assert_eq!(null_array_len(0, Some(0)), Some(0));
        assert_eq!(null_array_len(7, Some(6)), None);
        assert_eq!(null_array_len(7, Some(7)), Some(7));
        assert!(poll_due(0));
        assert!(!poll_due(1023));
        assert!(poll_due(1024));
    }

    #[test]
    fn a_specialization_only_replaces_single_row_calls() {
        let pair = Example::column(1024, 3);
        assert!(matches!(pair.call(Request::One), Call::Scalar(3)));
        assert!(matches!(pair.call(Request::Column), Call::Batch(1024)));
        let structural = Example::Column { batch: 7, row: None };
        assert!(matches!(structural.call(Request::One), Call::Batch(7)));
        assert!(matches!(structural.call(Request::Column), Call::Batch(7)));
    }

    #[test]
    fn native_evaluation_implies_lowering_and_text_alone_is_total() {
        for (source, lowered, native, total) in [
            (Example::Row(1), false, false, false),
            (Example::Elementwise(2), true, false, false),
            (Example::Typed(3), true, false, false),
            (Example::column(4, 5), true, true, false),
            (Example::Text('a'), true, true, true),
        ] {
            assert_eq!(source.is_lowered(), lowered);
            assert_eq!(source.is_columnar(), native);
            assert_eq!(source.is_total(), total);
        }
    }
}
