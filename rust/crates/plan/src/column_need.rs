//! Which columns an operator asks of an input, and which outputs of a projection stay.
//!
//! [`asked`] names for each operator what its input must show, so that the operator shows its reader the same: the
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

pub trait Columns: Sized {
    type Id;
    type Input;
}

#[cfg(verus_keep_ghost)]
verus! {

pub trait Held: Columns {
    spec fn has(&self, id: Self::Id) -> bool;

    /// Whether the input has the column.
    spec fn shows(input: Self::Input, id: Self::Id) -> bool;
}

/// Whether the input must show the column.
pub open spec fn needs<C: Held>(operator: Operator, required: C, read: C, input: C::Input, id: C::Id) -> bool {
    match operator {
        Operator::Projection | Operator::Group => read.has(id),
        Operator::Passing => required.has(id) || read.has(id),
        Operator::Join => C::shows(input, id) && (required.has(id) || read.has(id)),
        Operator::Distinct | Operator::Set | Operator::Numbered | Operator::Applied => C::shows(input, id),
    }
}

} // verus!

#[cfg(not(verus_keep_ghost))]
pub trait Held: Columns {}
#[cfg(not(verus_keep_ghost))]
impl<C: Columns> Held for C {}

/// A set of columns.
pub trait ColumnSets: Held {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|id: Self::Id| #[trigger] out.has(id) == self.has(id),
    ))]
    fn copied(&self) -> Self;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|id: Self::Id| #[trigger] out.has(id) == (self.has(id) || other.has(id)),
    ))]
    fn with(&self, other: &Self) -> Self;

    /// The columns that the input has, or its first one where it has none of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|id: Self::Id| self.has(id) && Self::shows(*input, id) ==> #[trigger] out.has(id),
    ))]
    fn of_side(&self, input: &Self::Input) -> Self;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|id: Self::Id| Self::shows(*input, id) ==> #[trigger] out.has(id),
    ))]
    fn every(input: &Self::Input) -> Self;
}

/// The columns that `operator` asks of `input`. It reads the columns `read`, and its own reader needs those of `required`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|id: C::Id| needs(operator, *required, *read, *input, id) ==> #[trigger] out.has(id),
))]
pub fn asked<C: ColumnSets>(operator: Operator, required: &C, read: &C, input: &C::Input) -> C {
    match operator {
        Operator::Projection | Operator::Group => read.copied(),
        Operator::Passing => required.with(read),
        Operator::Join => required.with(read).of_side(input),
        Operator::Distinct | Operator::Set | Operator::Numbered | Operator::Applied => C::every(input),
    }
}

/// Whether a projection keeps an output.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (required || volatile)))]
pub fn stays(required: bool, volatile: bool) -> bool { required || volatile }
