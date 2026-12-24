//! What a rule sees of a plan, and what it can build.
//!
//! [`Shape`] has a constructor for each operator that a rule of [`crate::rule_shapes`] takes apart or builds, with the
//! names of the constructors of Lean `RTDB.Query.Plan.Logical`. The contract of a rule says with them which plan it gives
//! for which query, as the Lean rule does. What a shape leaves out, such as the expressions of a projection, is the `rest`
//! of the operator, which stays what it was when an operator gets other inputs.
//!
//! [`Plans`] is what a rule may ask and make. That `rtdb_plan::Relation` keeps to it is by reading, and it is all that the
//! contracts of the rules trust.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::apply_push::ApplyKind;
use crate::join_push::JoinKind;
#[cfg(verus_keep_ghost)]
use crate::test_stages::Conditions;
use crate::test_stages::Written;

pub trait Parts: Sized {
    type Test: Written;
    type Failure;
}

#[cfg(not(verus_keep_ghost))]
pub trait Shaped: Parts {}
#[cfg(not(verus_keep_ghost))]
impl<P: Parts> Shaped for P {}

#[cfg(verus_keep_ghost)]
verus! {

/// A plan by its top operator.
pub ghost enum Shape<P: Parts> {
    Select { test: P::Test, input: P },
    Join { kind: JoinKind, on: Option<P::Test>, left: P, right: P },
    Apply { kind: ApplyKind, input: P, dependent: P },
    /// The input with the mark of its rows among those of `dependent`.
    Mark { input: P, dependent: P },
    Other,
}

impl<P: Parts> Shape<P> {
    /// The apply or the mark over other inputs.
    pub open spec fn over_both(self, input: P, dependent: P) -> Shape<P> {
        match self {
            Shape::Apply { kind, input: _, dependent: _ } => Shape::Apply { kind, input, dependent },
            Shape::Mark { input: _, dependent: _ } => Shape::Mark { input, dependent },
            _ => self,
        }
    }
}

pub trait Shaped: Parts {
    spec fn shape(&self) -> Shape<Self>;

    /// What the top operator holds besides its shape.
    spec fn rest(&self) -> int;

    /// The columns, in order.
    spec fn columns(&self) -> Seq<int>;

    /// Whether each reading of the plan gives the same rows.
    spec fn fixed(&self) -> bool;

    spec fn reads(test: Self::Test) -> Set<int>;

    /// Whether the test fails for no row (Lean `Failures.Never`).
    spec fn total(test: Self::Test) -> bool;

    /// Whether the test answers alike however often it is asked.
    spec fn steady(test: Self::Test) -> bool;

    /// The tests that a conjunction holds: a row passes it where it passes each.
    spec fn conjuncts(test: Self::Test) -> Seq<Self::Test>;

    /// Whether each pair of rows of `left` and `right` that `on` accepts passes the test.
    spec fn implied(test: Self::Test, on: Option<Self::Test>, left: Self, right: Self) -> bool;

    /// A conjunction reads what its two sides read.
    proof fn both_reads(first: Self::Test, next: Self::Test)
        ensures
            forall|column: int| #[trigger] Self::reads(<Self::Test as Conditions>::both(first, next)).contains(column)
                ==> Self::reads(first).contains(column) || Self::reads(next).contains(column);

    /// A selection stands over the columns that it reads.
    proof fn a_selection_binds(&self)
        ensures
            self.shape() matches Shape::Select { test, input } ==> all_bind(input, Self::conjuncts(test));
}

/// The plan has each column that `test` reads, so the test is one of its rows alone (`reads` of the Lean rules).
pub open spec fn binds<P: Shaped>(plan: P, test: P::Test) -> bool {
    forall|column: int| #[trigger] P::reads(test).contains(column) ==> plan.columns().contains(column)
}

pub open spec fn all_bind<P: Shaped>(plan: P, tests: Seq<P::Test>) -> bool {
    forall|at: int| 0 <= at < tests.len() ==> binds(plan, #[trigger] tests[at])
}

impl<'a, P: Parts> Shown<'a, P> {
    pub open spec fn says(self) -> Shape<P> {
        match self {
            Shown::Select { test, input } => Shape::Select { test: *test, input: *input },
            Shown::Join { kind, on, left, right } => Shape::Join { kind, on: *on, left: *left, right: *right },
            Shown::Apply { kind, input, dependent } => Shape::Apply { kind, input: *input, dependent: *dependent },
            Shown::Mark { input, dependent } => Shape::Mark { input: *input, dependent: *dependent },
            Shown::Other => Shape::Other,
        }
    }
}

} // verus!

/// A shape as the code reads it.
pub enum Shown<'a, P: Parts> {
    Select { test: &'a P::Test, input: &'a P },
    Join { kind: JoinKind, on: &'a Option<P::Test>, left: &'a P, right: &'a P },
    Apply { kind: ApplyKind, input: &'a P, dependent: &'a P },
    Mark { input: &'a P, dependent: &'a P },
    Other,
}

pub trait Selects: Shaped {
    /// The rows of the plan that pass `test`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            binds(self, test),
        ensures
            out matches Ok(plan) ==> plan.shape() == (Shape::Select { test, input: self }) && plan.columns() == self.columns(),
    ))]
    fn select(self, test: Self::Test) -> Result<Self, Self::Failure>;
}

pub trait Plans: Selects {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says() == self.shape()))]
    fn shown(&self) -> Shown<'_, Self>;

    /// The same plan for another place.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *self))]
    fn same(&self) -> Self;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *test))]
    fn same_test(test: &Self::Test) -> Self::Test;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> self.fixed()))]
    fn is_fixed(&self) -> bool;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> Self::total(*test)))]
    fn never_fails(test: &Self::Test) -> bool;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> Self::steady(*test)))]
    fn is_steady(test: &Self::Test) -> bool;

    /// Whether the test reads a column, and only columns of this plan.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> binds(*self, *test)))]
    fn alone_reads(&self, test: &Self::Test) -> bool;

    /// Whether the test compares a column with a constant.
    fn compares_constant(test: &Self::Test) -> bool;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == Self::conjuncts(*test)))]
    fn taken_apart(test: &Self::Test) -> Vec<Self::Test>;

    /// Tests that `on`, and with `inputs` what the inputs keep their rows by, says besides itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Ok(tests) ==>
                forall|at: int| 0 <= at < tests@.len() ==> Self::implied(#[trigger] tests@[at], *on, *left, *right),
    ))]
    fn further(on: &Option<Self::Test>, left: &Self, right: &Self, inputs: bool) -> Result<Vec<Self::Test>, Self::Failure>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(plan) ==> plan.shape() == (Shape::Join { kind, on, left, right }),
    ))]
    fn join(kind: JoinKind, on: Option<Self::Test>, left: Self, right: Self) -> Result<Self, Self::Failure>;

    /// The apply or the mark over other inputs with the same columns.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.shape() matches Shape::Apply { input: input0, dependent: dependent0, .. } ==>
                input.columns() == input0.columns() && dependent.columns() == dependent0.columns(),
            self.shape() matches Shape::Mark { input: input0, dependent: dependent0 } ==>
                input.columns() == input0.columns() && dependent.columns() == dependent0.columns(),
        ensures
            out matches Ok(plan) ==> plan.shape() == self.shape().over_both(input, dependent)
                && plan.rest() == self.rest() && plan.columns() == self.columns(),
    ))]
    fn over_both(&self, input: Self, dependent: Self) -> Result<Self, Self::Failure>;
}
