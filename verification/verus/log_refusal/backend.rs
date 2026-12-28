//! The closed sets that Logkeeper answers with, as `contract/src/refusal.rs` declares them. They are data without a contract.
//! The build of `rust/crates/log` in place uses the originals.

use vstd::prelude::*;

verus! {

#[derive(Clone, Copy)]
pub struct Position(pub u64);

#[derive(Clone, Copy)]
pub struct HeadVersion(pub u64);

#[derive(Clone, Copy)]
pub enum Refusal {
    Transient,
    Precondition(Precondition),
    Unauthorized,
    PermanentlyUnavailable(Unavailable),
    IntegrityFault,
}

#[derive(Clone, Copy)]
pub enum Precondition {
    Fenced,
    Conflict { current: HeadVersion },
    OutOfOrder { next: Position },
    PastEnd { end: Position },
    EndMismatch { actual: Position },
    TooLarge { max: usize },
    StillNeeded { through: Position },
    NotFound,
    AlreadyExists,
    Invalid,
    Unsupported,
}

#[derive(Clone, Copy)]
pub enum Unavailable {
    Retired { floor: Position },
    Ended,
}

#[derive(Clone, Copy)]
pub enum WriteError {
    Refused(Refusal),
    Unknown,
}

}
