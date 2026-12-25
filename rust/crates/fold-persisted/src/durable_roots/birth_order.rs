//! In which order an attempt to bear a database writes, and what stands when it stops between two steps.
//!
//! Five things are written in five places: the place of the child in its fork family, its reference to a catalog that it
//! borrows, its admission by the database before it, its birth root, and the mark that it is born. An attempt can stop after
//! each, and another can begin where it stopped. The root is what a reader finds, so everything it needs stands before it. The
//! Verus area `birth_order` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a birth root asks of its attempt.
#[derive(Clone, Copy)]
pub(super) struct Attempt {
    /// It names a database before its own, whose manifest admits the birth.
    pub follows: bool,
    /// It reads a catalog of another database.
    pub borrows: bool,
}

/// One step. The first four write or read what the root needs, and the last two make the birth.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Step {
    /// Record the place in the fork family.
    Place,
    /// Record the reference to the borrowed catalog.
    Refer,
    /// Read again that something else still kept the catalog once the reference stood.
    Recheck,
    /// Have the manifest of the database before it admit the birth.
    Admit,
    /// Store the birth root.
    Store,
    /// Have the register of the child say that it is born, or that nothing refused it.
    Confirm,
}

/// Which steps are done.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Done {
    placed: bool,
    referred: bool,
    rechecked: bool,
    admitted: bool,
    stored: bool,
    confirmed: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Done {
    pub(super) closed spec fn has(self, step: Step) -> bool {
        match step {
            Step::Place => self.placed,
            Step::Refer => self.referred,
            Step::Recheck => self.rechecked,
            Step::Admit => self.admitted,
            Step::Store => self.stored,
            Step::Confirm => self.confirmed,
        }
    }

    /// How many steps are left.
    pub(super) closed spec fn left(self) -> int {
        (if self.placed { 0int } else { 1 }) + (if self.referred { 0int } else { 1 }) + (if self.rechecked { 0int } else { 1 })
            + (if self.admitted { 0int } else { 1 }) + (if self.stored { 0int } else { 1 }) + (if self.confirmed { 0int } else { 1 })
    }
}

impl Attempt {
    pub(super) open spec fn asks(self, step: Step) -> bool {
        match step {
            Step::Refer | Step::Recheck => self.borrows,
            Step::Admit => self.follows,
            _ => true,
        }
    }

    /// Whether `step` may be taken once `held` stands. An admission makes the reference count until the child is disposed of, and
    /// a stored root is read. So each follows all that it rests on, and the child is told as born only behind its root.
    pub(super) open spec fn allows(self, held: spec_fn(Step) -> bool, step: Step) -> bool {
        let founded = held(Step::Place) && (self.borrows ==> held(Step::Refer) && held(Step::Recheck));
        match step {
            Step::Place => true,
            Step::Refer => held(Step::Place),
            Step::Recheck => held(Step::Refer),
            Step::Admit => founded,
            Step::Store => founded && (self.follows ==> held(Step::Admit)),
            Step::Confirm => held(Step::Store),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Done {
    /// What an attempt knows when it begins. `settled` says that this birth root is stored already. An earlier attempt then read
    /// the source before it stored the root, and the root stays the one it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|step: Step| #[trigger] out.has(step) == (settled && (step is Recheck || step is Store)),
        0 <= out.left() <= 6,
    ))]
    pub(super) fn at_start(settled: bool) -> Self {
        Self { placed: false, referred: false, rechecked: settled, admitted: false, stored: settled, confirmed: false }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|other: Step| #[trigger] out.has(other) == (other == step || self.has(other)),
        out.left() == self.left() - if self.has(step) { 0int } else { 1int },
        0 <= out.left(),
    ))]
    pub(super) fn and(self, step: Step) -> Self {
        match step {
            Step::Place => Self { placed: true, ..self },
            Step::Refer => Self { referred: true, ..self },
            Step::Recheck => Self { rechecked: true, ..self },
            Step::Admit => Self { admitted: true, ..self },
            Step::Store => Self { stored: true, ..self },
            Step::Confirm => Self { confirmed: true, ..self },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Attempt {
    /// The step after `done`, or none once the child is born.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(step) => !done.has(step) && self.asks(step) && self.allows(|other: Step| done.has(other), step),
        None => forall|step: Step| self.asks(step) ==> #[trigger] done.has(step),
    }))]
    pub(super) fn next(self, done: Done) -> Option<Step> {
        if !done.placed { return Some(Step::Place); }
        if self.borrows && !done.referred { return Some(Step::Refer); }
        if self.borrows && !done.rechecked { return Some(Step::Recheck); }
        if self.follows && !done.admitted { return Some(Step::Admit); }
        if !done.stored { return Some(Step::Store); }
        if !done.confirmed { Some(Step::Confirm) } else { None }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn steps(attempt: Attempt, settled: bool) -> Vec<Step> {
        let mut done = Done::at_start(settled);
        std::iter::from_fn(|| attempt.next(done).inspect(|step| done = done.and(*step))).collect()
    }

    #[test]
    fn a_root_is_stored_behind_everything_it_rests_on() {
        use Step::*;
        let fork = Attempt { follows: true, borrows: true };
        assert_eq!(steps(fork, false), [Place, Refer, Recheck, Admit, Store, Confirm]);
        assert_eq!(steps(fork, true), [Place, Refer, Admit, Confirm], "a repeat makes sure of the rest");
        assert_eq!(steps(Attempt { follows: false, borrows: false }, false), [Place, Store, Confirm]);
        assert_eq!(steps(Attempt { follows: true, borrows: false }, false), [Place, Admit, Store, Confirm]);
    }
}
