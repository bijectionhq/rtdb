//! Which column sketches the fold of an erase rewrite needs, and in what order they are read, without the reads.
//!
//! An erase drops a table's sketches. The rewrite that absorbs it brings them back as the union of those that its outputs
//! carry. The writer reads them before it folds its own record, and every replay before it folds the same one, so both must
//! end with the same union: of every output, each once. A table that already records one of the outputs has folded them, and
//! the outputs may be collected since, so then nothing is read. `verification/verus/absorbed_sketches` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, fold_area))]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

pub enum Ask<U> {
    /// Does the table record one of the outputs?
    OnRecord,
    /// Join the sketches of this output into `so_far`.
    Join { output: usize, so_far: U },
}

pub enum Told<U> {
    OnRecord(bool),
    Joined(U),
}

pub enum End<U> {
    /// The table records an output, so it holds the sketches already.
    OnRecord,
    /// The union of the sketches of all outputs.
    Read(U),
}

/// An answer belongs to another request.
#[derive(Clone, Copy)]
pub struct Stray;

/// A read of the sketches of `outputs` files.
pub enum AbsorbRead<U> {
    /// Waits whether the table records an output. `empty` is the union of none.
    OnRecord { outputs: usize, empty: U },
    /// Waits for the union through `output`.
    Join { outputs: usize, output: usize },
}

type Step<U> = Next<Ask<U>, AbsorbRead<U>, Result<End<U>, Stray>>;

#[cfg(all(verus_keep_ghost, fold_area))]
verus! {

/// The table records an output of the rewrite. It has no definition, so whatever is proved holds for every catalog.
pub uninterp spec fn on_record() -> bool;

/// The union of the sketches of the first `outputs` files. It has no definition, so whatever is proved holds for every file.
pub uninterp spec fn union<U>(outputs: nat) -> U;

impl<U> Law<Ask<U>, Told<U>, Result<End<U>, Stray>> for AbsorbRead<U> {
    /// How many outputs the rewrite has.
    type Goal = nat;

    open spec fn goal(&self) -> nat {
        match self {
            AbsorbRead::OnRecord { outputs, .. } => *outputs as nat,
            AbsorbRead::Join { outputs, .. } => *outputs as nat,
        }
    }

    open spec fn awaits(&self, request: Ask<U>) -> bool {
        match (self, request) {
            (AbsorbRead::OnRecord { empty, .. }, Ask::OnRecord) => *empty == union::<U>(0),
            (AbsorbRead::Join { outputs, output }, Ask::Join { output: asked, so_far }) =>
                !on_record() && asked == *output && *output < *outputs && so_far == union::<U>(*output as nat),
            _ => false,
        }
    }

    open spec fn answers(request: Ask<U>, answer: Told<U>) -> bool {
        match (request, answer) {
            (Ask::OnRecord, Told::OnRecord(recorded)) => recorded == on_record(),
            (Ask::Join { output, so_far }, Told::Joined(joined)) =>
                so_far == union::<U>(output as nat) ==> joined == union::<U>((output + 1) as nat),
            _ => false,
        }
    }

    open spec fn meets(goal: nat, end: Result<End<U>, Stray>) -> bool {
        match end {
            Ok(End::OnRecord) => on_record(),
            Ok(End::Read(read)) => !on_record() && read == union::<U>(goal),
            Err(_) => false,
        }
    }

    open spec fn left(&self) -> (nat, nat) {
        match self {
            AbsorbRead::OnRecord { outputs, .. } => ((*outputs + 1) as nat, 0),
            AbsorbRead::Join { outputs, output } => (if *output < *outputs { (*outputs - *output) as nat } else { 0 }, 0),
        }
    }
}

}

/// Starts the read for a rewrite with `outputs` files. `empty` is the union of none.
#[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out =>
    ensures
        empty == union::<U>(0) ==> leads::<Ask<U>, Told<U>, Result<End<U>, Stray>, AbsorbRead<U>>(out, outputs as nat),
))]
pub fn begin<U>(outputs: usize, empty: U) -> Step<U> {
    Next::Ask(Ask::OnRecord, AbsorbRead::OnRecord { outputs, empty })
}

#[cfg(not(verus_keep_ghost))]
impl<U> Law<Ask<U>, Told<U>, Result<End<U>, Stray>> for AbsorbRead<U> {}

#[cfg(all(verus_keep_ghost, not(fold_area)))]
#[verifier::external]
mod external_law {
    use super::{AbsorbRead, Ask, End, Law, Stray, Told};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<U> Law<Ask<U>, Told<U>, Result<End<U>, Stray>> for AbsorbRead<U> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Ask<U>) -> bool { false }
            open spec fn answers(_request: Ask<U>, _answer: Told<U>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<End<U>, Stray>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, fold_area), verus_verify)]
impl<U> Plan<Ask<U>, Told<U>, Result<End<U>, Stray>> for AbsorbRead<U> {
    fn step(self, answer: Told<U>) -> Step<U> {
        match (self, answer) {
            (AbsorbRead::OnRecord { outputs, empty }, Told::OnRecord(recorded)) => {
                if recorded { return Next::Done(Ok(End::OnRecord)); }
                if outputs == 0 { return Next::Done(Ok(End::Read(empty))); }
                Next::Ask(Ask::Join { output: 0, so_far: empty }, AbsorbRead::Join { outputs, output: 0 })
            }
            (AbsorbRead::Join { outputs, output }, Told::Joined(joined)) => {
                if output >= outputs || outputs - output == 1 { return Next::Done(Ok(End::Read(joined))); }
                Next::Ask(Ask::Join { output: output + 1, so_far: joined }, AbsorbRead::Join { outputs, output: output + 1 })
            }
            _ => Next::Done(Err(Stray)),
        }
    }
}
