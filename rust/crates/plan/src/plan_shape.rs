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
    /// The keys of a sort.
    type Order;
    /// The number of rows that a page skips or takes.
    type Bound;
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
    Mark { input: P, dependent: P, on: Option<P::Test> },
    /// Each input row as another row, or with columns added. The expressions are its rest.
    Project { input: P },
    /// Each input row beside the elements of a list, and with `outer` once where there is none.
    Expand { outer: bool, input: P },
    Sort { order: P::Order, input: P },
    Slice { offset: Option<P::Bound>, fetch: Option<P::Bound>, input: P },
    /// A slice of the sorted rows. With `Shaped::no_order` it is one of the rows as they come.
    Page { order: P::Order, offset: Option<P::Bound>, fetch: Option<P::Bound>, input: P },
    /// The rows of the statement: `none` says that there is none, and `known` that no cell can fail.
    Rows { none: bool, known: bool },
    /// The rows of a table that pass the tests, asked one after another.
    Scan { tests: Seq<P::Test> },
    Other,
}

impl<P: Parts> Shape<P> {
    /// The operator over another input.
    pub open spec fn over(self, input: P) -> Shape<P> {
        match self {
            Shape::Project { input: _ } => Shape::Project { input },
            Shape::Expand { outer, input: _ } => Shape::Expand { outer, input },
            _ => self,
        }
    }

    pub open spec fn with_condition(self, new: Option<P::Test>) -> Shape<P> {
        match self {
            Shape::Join { kind, on: _, left, right } => Shape::Join { kind, on: new, left, right },
            Shape::Mark { input, dependent, on: _ } => Shape::Mark { input, dependent, on: new },
            _ => self,
        }
    }

    /// The apply or the mark over other inputs.
    pub open spec fn over_both(self, input: P, dependent: P) -> Shape<P> {
        match self {
            Shape::Apply { kind, input: _, dependent: _ } => Shape::Apply { kind, input, dependent },
            Shape::Mark { input: _, dependent: _, on } => Shape::Mark { input, dependent, on },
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

    proof fn then_reads(first: Self::Test, next: Self::Test)
        ensures
            forall|column: int| #[trigger] Self::reads(<Self::Test as Conditions>::then(first, next)).contains(column)
                ==> Self::reads(first).contains(column) || Self::reads(next).contains(column);

    proof fn a_selection_keeps_the_columns(&self)
        ensures
            self.shape() matches Shape::Select { test: _, input } ==> self.columns() == input.columns();

    /// A selection stands over the columns that it reads.
    proof fn a_selection_binds(&self)
        ensures
            self.shape() matches Shape::Select { test, input } ==>
                binds(input, test) && all_bind(input, Self::conjuncts(test));

    spec fn no_order() -> Self::Order;

    /// Whether each row passes the test (true), or none does (false).
    spec fn always(test: Self::Test, passes: bool) -> bool;

    /// Whether a row passes `test` just where it passes each of `total` and `partial`, and the test fails for it only where
    /// `partial` does.
    spec fn splits(test: Self::Test, total: Seq<Self::Test>, partial: Option<Self::Test>) -> bool;

    /// Whether each row that passes all of `from` passes the test.
    spec fn follows(test: Self::Test, from: Seq<Self::Test>) -> bool;

    /// Whether the projection gives a row for each input row and fails for none.
    spec fn copies(&self) -> bool;

    /// Whether `below` answers for each input row of the projection what `test` answers for its output row.
    spec fn read_through(&self, test: Self::Test, below: Self::Test) -> bool;

    /// Whether each input row whose output row passes `test` passes `weaker`.
    spec fn read_weaker(&self, test: Self::Test, weaker: Self::Test) -> bool;

    /// Whether each row of `new` is that of `outer` over that of `inner`, two projections of which the lower one gives the
    /// input of the upper one.
    spec fn composes(new: Self, outer: Self, inner: Self) -> bool;

    /// Whether this projection reads each volatile output of `lower`.
    spec fn keeps_draws(&self, lower: Self) -> bool;

    /// Whether `test` keeps a row of this mark just where the input row passes `member`.
    spec fn says_member(&self, test: Self::Test, member: Self::Test) -> bool;

    /// Whether the projection gives its input rows with a true mark in the column of `marked`.
    spec fn shows_true_mark(&self, marked: Self) -> bool;

    /// Whether the two conditions accept the same rows, and `new` fails only where `old` does.
    spec fn restated(new: Option<Self::Test>, old: Option<Self::Test>) -> bool;
}

impl<P: Shaped> Shape<P> {
    pub open spec fn input_columns(self) -> Seq<int> {
        match self {
            Shape::Project { input } => input.columns(),
            Shape::Expand { outer: _, input } => input.columns(),
            _ => Seq::empty(),
        }
    }
}

/// The plan has each column that `test` reads, so the test is one of its rows alone (`reads` of the Lean rules).
pub open spec fn binds<P: Shaped>(plan: P, test: P::Test) -> bool {
    forall|column: int| #[trigger] P::reads(test).contains(column) ==> plan.columns().contains(column)
}

/// The tests that can fail, in their order.
pub open spec fn can_fail<P: Shaped>(tests: Seq<P::Test>) -> Seq<P::Test> {
    tests.filter(|test: P::Test| !P::total(test))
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
            Shown::Mark { input, dependent, on } => Shape::Mark { input: *input, dependent: *dependent, on: *on },
            Shown::Project { input } => Shape::Project { input: *input },
            Shown::Expand { outer, input } => Shape::Expand { outer, input: *input },
            Shown::Sort { order, input } => Shape::Sort { order: *order, input: *input },
            Shown::Slice { offset, fetch, input } => Shape::Slice { offset: *offset, fetch: *fetch, input: *input },
            Shown::Page { order, offset, fetch, input } =>
                Shape::Page { order: *order, offset: *offset, fetch: *fetch, input: *input },
            Shown::Rows { none, known } => Shape::Rows { none, known },
            Shown::Scan { tests } => Shape::Scan { tests: tests@ },
            Shown::Other => Shape::Other,
        }
    }
}

} // verus!

/// A shape as the code reads it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Shown<'a, P: Parts> {
    Select { test: &'a P::Test, input: &'a P },
    Join { kind: JoinKind, on: &'a Option<P::Test>, left: &'a P, right: &'a P },
    Apply { kind: ApplyKind, input: &'a P, dependent: &'a P },
    Mark { input: &'a P, dependent: &'a P, on: &'a Option<P::Test> },
    Project { input: &'a P },
    Expand { outer: bool, input: &'a P },
    Sort { order: &'a P::Order, input: &'a P },
    Slice { offset: &'a Option<P::Bound>, fetch: &'a Option<P::Bound>, input: &'a P },
    Page { order: &'a P::Order, offset: &'a Option<P::Bound>, fetch: &'a Option<P::Bound>, input: &'a P },
    Rows { none: bool, known: bool },
    Scan { tests: &'a Vec<P::Test> },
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
            self.shape() matches Shape::Mark { input: input0, dependent: dependent0, .. } ==>
                input.columns() == input0.columns() && dependent.columns() == dependent0.columns(),
        ensures
            out matches Ok(plan) ==> plan.shape() == self.shape().over_both(input, dependent)
                && plan.rest() == self.rest() && plan.columns() == self.columns(),
    ))]
    fn over_both(&self, input: Self, dependent: Self) -> Result<Self, Self::Failure>;

    /// The projection or the expansion over another input with the same columns.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.shape() is Project || self.shape() is Expand,
            input.columns() == self.shape().input_columns(),
        ensures
            out matches Ok(plan) ==> plan.shape() == self.shape().over(input)
                && plan.rest() == self.rest() && plan.columns() == self.columns(),
    ))]
    fn over(&self, input: Self) -> Result<Self, Self::Failure>;

    /// The join or the mark under another condition.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.shape() is Join || self.shape() is Mark,
        ensures
            out matches Ok(plan) ==> plan.shape() == self.shape().with_condition(on)
                && plan.rest() == self.rest() && plan.columns() == self.columns(),
    ))]
    fn under(&self, on: Option<Self::Test>) -> Result<Self, Self::Failure>;

    /// The scan with other tests.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.shape() is Scan,
        ensures
            out matches Ok(plan) ==> plan.shape() == (Shape::Scan { tests: tests@ })
                && plan.rest() == self.rest() && plan.columns() == self.columns(),
    ))]
    fn with_tests(&self, tests: Vec<Self::Test>) -> Result<Self, Self::Failure>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(plan) ==> plan.shape() == (Shape::Page { order, offset, fetch, input }),
    ))]
    fn page(order: Self::Order, offset: Option<Self::Bound>, fetch: Option<Self::Bound>, input: Self) -> Result<Self, Self::Failure>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Ok(plan) ==> plan.shape() == (Shape::Slice { offset, fetch, input }) && plan.columns() == input.columns(),
    ))]
    fn slice(offset: Option<Self::Bound>, fetch: Option<Self::Bound>, input: Self) -> Result<Self, Self::Failure>;

    /// No row, with the columns of this plan.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.shape() == (Shape::<Self>::Rows { none: true, known: true }) && out.columns() == self.columns(),
    ))]
    fn no_rows(&self) -> Self;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *order))]
    fn same_order(order: &Self::Order) -> Self::Order;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *bound))]
    fn same_bound(bound: &Option<Self::Bound>) -> Option<Self::Bound>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Self::no_order()))]
    fn unordered() -> Self::Order;

    /// What a constant test answers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(passes) ==> Self::always(*test, passes)))]
    fn constant(test: &Self::Test) -> Option<bool>;

    /// The conjuncts that fail for no row, and the others as one test in its stages. `self` is what the test reads.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            binds(*self, *test),
        ensures
            Self::splits(*test, out.0@, out.1),
            all_bind(*self, out.0@),
            forall|at: int| 0 <= at < out.0@.len() ==> Self::total(#[trigger] out.0@[at]),
            out.1 matches Some(partial) ==> binds(*self, partial),
    ))]
    fn split(&self, test: &Self::Test) -> (Vec<Self::Test>, Option<Self::Test>);

    /// Further tests of a row that passes `from`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            all_bind(*self, out@),
            forall|at: int| 0 <= at < out@.len() ==> Self::follows(#[trigger] out@[at], from@),
    ))]
    fn consequences(&self, from: &Vec<Self::Test>) -> Vec<Self::Test>;

    /// The tests in another order, the cheapest first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out@.to_multiset() == tests@.to_multiset(),
            forall|at: int| 0 <= at < out@.len() ==> tests@.contains(#[trigger] out@[at]),
    ))]
    fn cheapest_first(tests: Vec<Self::Test>) -> Vec<Self::Test>;

    /// The tests of a scan with those that can fail behind the others, in the order that they had.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out@.to_multiset() == tests@.to_multiset(),
            can_fail::<Self>(out@) == can_fail::<Self>(tests@),
    ))]
    fn by_column(&self, tests: Vec<Self::Test>) -> Vec<Self::Test>;

    /// Whether the test reads one column.
    fn reads_one(test: &Self::Test) -> bool;

    /// Whether the two tests read the same columns.
    fn read_alike(test: &Self::Test, other: &Self::Test) -> bool;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> Self::conjuncts(*within).contains(*test)))]
    fn holds(within: &Self::Test, test: &Self::Test) -> bool;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> self.copies()))]
    fn is_copying(&self) -> bool;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(below) ==> self.read_through(*test, below)
                && (self.shape() matches Shape::Project { input } ==> binds(input, below)),
    ))]
    fn beneath(&self, test: &Self::Test) -> Option<Self::Test>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(weaker) ==> self.read_weaker(*test, weaker)
                && (self.shape() matches Shape::Project { input } ==> binds(input, weaker)),
    ))]
    fn weaker_beneath(&self, test: &Self::Test) -> Option<Self::Test>;

    /// The condition whose stages stand as conjuncts, where it has stages.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(new) ==> Self::restated(new, *on)))]
    fn by_conjuncts(on: &Option<Self::Test>) -> Option<Option<Self::Test>>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> self.keeps_draws(*lower)))]
    fn keeps_each_draw(&self, lower: &Self) -> bool;

    /// This projection and the one beneath it as one, where this one only picks distinct outputs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.shape() == (Shape::Project { input: *inner }),
            inner.shape() is Project,
        ensures
            out matches Ok(Some(plan)) ==> Self::composes(plan, *self, *inner) && plan.shape() == inner.shape(),
    ))]
    fn picked_from(&self, inner: &Self) -> Result<Option<Self>, Self::Failure>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(member) ==> self.says_member(*test, member)
                && (self.shape() matches Shape::Mark { input, .. } ==> binds(input, member)),
    ))]
    fn member_test(&self, test: &Self::Test) -> Option<Self::Test>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(plan) ==> plan.shape() == (Shape::Project { input: selected }) && plan.shows_true_mark(*self),
    ))]
    fn with_true_mark(&self, selected: Self) -> Result<Self, Self::Failure>;
}
