//! Two tests that a rule writes anew: that of a mark as equalities, and that of a backfilled column over its stored cell.
//!
//! [`needle`] names the column that the comparison of a mark holds against the candidate. The mark is then true just where
//! the column equals some candidate (TESTS-BENEATH-1). [`beneath`] says which test of the stored cell each row passes whose
//! shown cell passes the test above (TESTS-BENEATH-2). The laws are in Verus area `tests_beneath`.

#![allow(unexpected_cfgs)]

use crate::binary_op::BinaryOp;
use rtdb_storage_encoding::logical::ScalarType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Moving a candidate out of a mark would turn one volatile evaluation into one per row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if volatile { None } else { sole },
))]
pub(crate) fn mark_column<T>(sole: Option<T>, volatile: bool) -> Option<T> {
    if volatile { None } else { sole }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Candidate<C, E> { Keep(C), Ask(E) }

/// Keep the original value in the mark, but ask the substituted comparison above it if it can fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if safe { Candidate::Keep(cell) } else { Candidate::Ask(compared) },
))]
pub(crate) fn candidate<C, E>(safe: bool, cell: C, compared: E) -> Candidate<C, E> {
    if safe { Candidate::Keep(cell) } else { Candidate::Ask(compared) }
}

/// Without a failing comparison there is no rewrite.
/// A split needs a residual mark exactly when some candidates remain in its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if above@.len() == 0 { None } else {
        Some((above, if kept@.len() == 0 { None } else { Some(kept) }))
    },
))]
pub(crate) fn split_candidates<T>(above: Vec<T>, kept: Vec<T>) -> Option<(Vec<T>, Option<Vec<T>>)> {
    if above.is_empty() { return None; }
    let mark = if kept.is_empty() { None } else { Some(kept) };
    Some((above, mark))
}

/// For a copied field, the output ID must be the needle and the input name must identify the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (output == requested && name@ == "_id"@),
))]
pub(crate) fn id_source(output: u32, requested: u32, name: &str) -> bool {
    output == requested && name == "_id"
}

/// The domains in which a point seek preserves the equality of a mark.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdDomain { Integer, String, Keyword, Uuid }

/// A point lookup needs one physical key for each column type with equal bytes.
/// A UUID always has sixteen bytes, even when the compared value came from binary or text.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ByteKey { String, Keyword, Uuid, Binary }

/// Integers have no byte key. A byte key needs no expansion only on its own scalar leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match key {
        None => true,
        Some(ByteKey::String) => leg == Some(&ScalarType::Utf8),
        Some(ByteKey::Keyword) => leg == Some(&ScalarType::Keyword),
        Some(ByteKey::Uuid) => leg == Some(&ScalarType::Uuid),
        Some(ByteKey::Binary) => leg == Some(&ScalarType::Binary),
    },
))]
pub(crate) fn single_key(key: Option<ByteKey>, leg: Option<&ScalarType>) -> bool {
    match key {
        None => true,
        Some(ByteKey::String) => matches!(leg, Some(ScalarType::Utf8)),
        Some(ByteKey::Keyword) => matches!(leg, Some(ScalarType::Keyword)),
        Some(ByteKey::Uuid) => matches!(leg, Some(ScalarType::Uuid)),
        Some(ByteKey::Binary) => matches!(leg, Some(ScalarType::Binary)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(ByteKey::String) <==> (*leg) is Utf8,
    out == Some(ByteKey::Keyword) <==> (*leg) is Keyword,
    out == Some(ByteKey::Uuid) <==> ((*leg) is Uuid && width == 16),
    out == Some(ByteKey::Binary) <==> (*leg) is Binary,
))]
pub(crate) fn byte_key(leg: &ScalarType, width: usize) -> Option<ByteKey> {
    match leg {
        ScalarType::Utf8 => Some(ByteKey::String),
        ScalarType::Keyword => Some(ByteKey::Keyword),
        ScalarType::Uuid if width == 16 => Some(ByteKey::Uuid),
        ScalarType::Binary => Some(ByteKey::Binary),
        _ => None,
    }
}

/// Signed integers share a domain across widths. Text, keywords and UUIDs never do.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(IdDomain::Integer) <==> ((*ty) is I8 || (*ty) is I16 || (*ty) is I32 || (*ty) is I64),
    out == Some(IdDomain::String) <==> (*ty) is Utf8,
    out == Some(IdDomain::Keyword) <==> (*ty) is Keyword,
    out == Some(IdDomain::Uuid) <==> (*ty) is Uuid,
))]
pub(crate) fn scalar_domain(ty: &ScalarType) -> Option<IdDomain> {
    match ty {
        ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 => Some(IdDomain::Integer),
        ScalarType::Utf8 => Some(IdDomain::String),
        ScalarType::Keyword => Some(IdDomain::Keyword),
        ScalarType::Uuid => Some(IdDomain::Uuid),
        _ => None,
    }
}

/// Only a constant from the column's own domain can supply a point equality.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if constant == Some(column) { Some(value) } else { None },
))]
pub(crate) fn point_operand<T>(column: IdDomain, constant: Option<IdDomain>, value: T) -> Option<T> {
    match (column, constant) {
        (IdDomain::Integer, Some(IdDomain::Integer))
        | (IdDomain::String, Some(IdDomain::String))
        | (IdDomain::Keyword, Some(IdDomain::Keyword))
        | (IdDomain::Uuid, Some(IdDomain::Uuid)) => Some(value),
        _ => None,
    }
}

/// A test of the stored cells beneath the projection that shows the backfill.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Beneath {
    /// The cell is absent and the backfill passes.
    Missing,
    /// The stored cell passes, or it is absent and the backfill passes.
    StoredOrMissing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `left = right` compares the column `asked` with `candidate`, whichever stands first.
pub open spec fn compares(left: Option<u32>, right: Option<u32>, asked: u32, candidate: u32) -> bool {
    ||| left == Some(asked) && right == Some(candidate)
    ||| left == Some(candidate) && right == Some(asked)
}

} // verus!

/// The column that an equality of two columns holds against `candidate`. An operand that is no column is `None`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(asked) ==> asked != candidate && compares(left, right, asked, candidate),
        out is Some <==> (left is Some && right is Some && left != right
            && (left == Some(candidate) || right == Some(candidate))),
))]
pub fn needle(left: Option<u32>, right: Option<u32>, candidate: u32) -> Option<u32> {
    let (Some(left), Some(right)) = (left, right) else { return None };
    if left != candidate && right == candidate {
        Some(left)
    } else if left == candidate && right != candidate {
        Some(right)
    } else {
        None
    }
}

/// The test beneath, where some version `stores` the column or none does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if stores { Beneath::StoredOrMissing } else { Beneath::Missing })))]
pub fn beneath(stores: bool) -> Beneath {
    if stores { Beneath::StoredOrMissing } else { Beneath::Missing }
}

/// Render the missing-cell conjunction, with a stored alternative only for a storable cell.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Probe {
    pub guard: BinaryOp,
    pub alternative: Option<BinaryOp>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.guard is And,
    out.alternative == if stores { Some(BinaryOp::Or) } else { None },
))]
pub(crate) fn guarded_probe(stores: bool) -> Probe {
    let alternative = match beneath(stores) {
        Beneath::StoredOrMissing => Some(BinaryOp::Or),
        Beneath::Missing => None,
    };
    Probe { guard: BinaryOp::And, alternative }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failing_candidate_supplies_the_comparison_and_never_its_raw_value() {
        assert_eq!(mark_column(Some(7), true), None);
        assert_eq!(mark_column(None::<u32>, false), None);
        assert_eq!(mark_column(Some(7), false), Some(7));
        assert!(matches!(candidate(true, 5, "test"), Candidate::Keep(5)));
        assert!(matches!(candidate(false, 5, "test"), Candidate::Ask("test")));
        assert_eq!(split_candidates(vec![], vec![4]), None);
        assert_eq!(split_candidates(vec![9], vec![]), Some((vec![9], None)));
        assert_eq!(split_candidates(vec![9, 3], vec![4]), Some((vec![9, 3], Some(vec![4]))));
    }

    #[test]
    fn an_id_copy_cannot_certify_a_different_output() {
        assert!(id_source(7, 7, "_id"));
        assert!(!id_source(8, 7, "_id"));
        assert!(!id_source(7, 7, "id"));
    }

    #[test]
    fn a_point_equality_preserves_the_operand_and_never_coerces_a_key() {
        let integer = scalar_domain(&ScalarType::I8).unwrap();
        assert_eq!(point_operand(integer, scalar_domain(&ScalarType::I64), 42), Some(42));
        assert_eq!(point_operand(integer, scalar_domain(&ScalarType::U64), 42), None);
        assert_eq!(point_operand(IdDomain::Keyword, scalar_domain(&ScalarType::Utf8), "a"), None);
        assert_eq!(point_operand(IdDomain::String, scalar_domain(&ScalarType::Uuid), "a"), None);
        assert_eq!(point_operand(IdDomain::Uuid, None, 42), None);
    }

    #[test]
    fn the_needle_is_the_column_beside_the_candidate() {
        assert_eq!((needle(Some(1), Some(9), 9), needle(Some(9), Some(1), 9)), (Some(1), Some(1)));
        for (left, right) in [(Some(9), Some(9)), (Some(1), Some(2)), (None, Some(9)), (Some(9), None)] {
            assert_eq!(needle(left, right, 9), None);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (column == Some(candidate)),
))]
pub(crate) fn candidate_slot_step(column: Option<u32>, candidate: u32) -> bool {
    matches!(column, Some(id) if id == candidate)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn candidate_substitution_leaves_other_columns_and_computed_nodes_alone() {
    assert!(candidate_slot_step(Some(1), 1));
    assert!(!candidate_slot_step(Some(2), 1));
    assert!(!candidate_slot_step(None, 1));
}
