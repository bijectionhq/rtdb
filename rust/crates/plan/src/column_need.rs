//! Which columns an operator asks of an input, and which outputs of a projection stay.
//!
//! [`asked`] says for each column of an input whether the operator needs it, so that it shows its reader the same: the
//! hypotheses of the laws `shows_*` of Lean `RTDB.Query.Columns`. A projection and an aggregate ask for what they read, a
//! selection and a join also for what their reader reads, and an operator that compares or counts whole rows for every
//! column (`a_distinct_needs_every_column`). [`stays`] keeps an output that is volatile, because it is computed as often as
//! the query says. `rules::columns` walks the plan with them. Which operator a node is and which columns its expressions
//! read is by reading. Verus area `column_need` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An operator by what it does with the columns of its inputs.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: column_need
pub enum Operator {
    /// It shows only what its expressions compute.
    Projection,
    /// It shows its keys and its aggregates.
    Group,
    /// It shows the rows of its input, some of them, in another order, repeated or with columns added.
    Passing,
    /// It shows the rows of two inputs.
    Join,
    Distinct,
    Set,
    /// It numbers the rows.
    Numbered,
    /// An apply or a mark.
    Applied,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The operator shows no column of its input as it is, only what it computes.
pub open spec fn computes(operator: Operator) -> bool { operator is Projection || operator is Group }

/// The operator compares or numbers whole rows, or hands them to a plan that is not walked.
pub open spec fn takes_whole_rows(operator: Operator) -> bool {
    operator is Distinct || operator is Set || operator is Numbered || operator is Applied
}

// lean-link: column_need = RTDB.Query.Columns.asks
pub open spec fn asked_spec(operator: Operator, required: bool, read: bool) -> bool {
    match operator {
        Operator::Projection => read,
        Operator::Group => read,
        Operator::Passing => required || read,
        Operator::Join => required || read,
        Operator::Distinct => true,
        Operator::Set => true,
        Operator::Numbered => true,
        Operator::Applied => true,
    }
}

} // verus!

/// Whether `operator` asks an input for a column that the input has. `required` says that the reader of the operator needs the
/// column, and `read` that the operator itself reads it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == asked_spec(operator, required, read),
        read ==> out,
        required && !computes(operator) ==> out,
        takes_whole_rows(operator) ==> out,
        out ==> read || (required && !computes(operator)) || takes_whole_rows(operator),
))]
pub fn asked(operator: Operator, required: bool, read: bool) -> bool {
    match operator {
        Operator::Projection | Operator::Group => read,
        Operator::Passing | Operator::Join => required || read,
        Operator::Distinct | Operator::Set | Operator::Numbered | Operator::Applied => true,
    }
}

/// Whether a projection keeps an output.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (required || volatile)))]
// lean-link: column_need = RTDB.Query.Columns.keepsOutput
pub fn stays(required: bool, volatile: bool) -> bool { required || volatile }

/// An ORDER BY reference names a projection output by identity, independent of its display name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if requested == declared { Some(source) } else { None },
))]
// lean-link: column_need = RTDB.Query.Columns.orderSource
pub(crate) fn order_source<T>(requested: u32, declared: u32, source: T) -> Option<T> {
    if declared == requested { Some(source) } else { None }
}

/// An otherwise unused join input still contributes its row multiplicities.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (operator is Join && requested == 0)))]
// lean-link: column_need = RTDB.Query.Columns.needsWitness
pub(crate) fn needs_witness(operator: Operator, requested: usize) -> bool {
    requested == 0 && matches!(operator, Operator::Join)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unused_join_side_retains_a_row_witness() {
        assert!(needs_witness(Operator::Join, 0));
        assert!(!needs_witness(Operator::Join, 1));
        assert!(!needs_witness(Operator::Projection, 0));
        assert!(stays(false, true));
        assert!(!stays(false, false));
    }

    #[test]
    fn an_operator_asks_for_what_it_reads_and_passes_on() {
        for (operator, needed) in [(Operator::Projection, [false, true]), (Operator::Passing, [true, true]), (Operator::Distinct, [true, true])] {
            assert_eq!([asked(operator, true, false), asked(operator, false, true)], needed);
        }
        assert!(!asked(Operator::Join, false, false) && asked(Operator::Set, false, false));
    }
}
