//! The codes of gRPC and their numbers, shared by both transports.
//!
//! `verification/verus/w38_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The codes of gRPC. Their order gives each its number, from zero.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Code {
    Ok,
    Cancelled,
    Unknown,
    InvalidArgument,
    DeadlineExceeded,
    NotFound,
    AlreadyExists,
    PermissionDenied,
    ResourceExhausted,
    FailedPrecondition,
    Aborted,
    OutOfRange,
    Unimplemented,
    Internal,
    Unavailable,
    DataLoss,
    Unauthenticated,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The number that gRPC gives a code.
pub open spec fn number_of(code: Code) -> int {
    match code {
        Code::Ok => 0,
        Code::Cancelled => 1,
        Code::Unknown => 2,
        Code::InvalidArgument => 3,
        Code::DeadlineExceeded => 4,
        Code::NotFound => 5,
        Code::AlreadyExists => 6,
        Code::PermissionDenied => 7,
        Code::ResourceExhausted => 8,
        Code::FailedPrecondition => 9,
        Code::Aborted => 10,
        Code::OutOfRange => 11,
        Code::Unimplemented => 12,
        Code::Internal => 13,
        Code::Unavailable => 14,
        Code::DataLoss => 15,
        Code::Unauthenticated => 16,
    }
}

/// `code` is the one that `number` names, or `Unknown` where none has that number.
pub open spec fn names(number: int, code: Code) -> bool {
    if 0 <= number <= 16 { number_of(code) == number } else { code is Unknown }
}

}

/// The code of `number`, or `Unknown` for a number that no code has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures names(number as int, out)))]
pub(super) const fn code_of(number: i32) -> Code {
    match number {
        0 => Code::Ok,
        1 => Code::Cancelled,
        3 => Code::InvalidArgument,
        4 => Code::DeadlineExceeded,
        5 => Code::NotFound,
        6 => Code::AlreadyExists,
        7 => Code::PermissionDenied,
        8 => Code::ResourceExhausted,
        9 => Code::FailedPrecondition,
        10 => Code::Aborted,
        11 => Code::OutOfRange,
        12 => Code::Unimplemented,
        13 => Code::Internal,
        14 => Code::Unavailable,
        15 => Code::DataLoss,
        16 => Code::Unauthenticated,
        _ => Code::Unknown,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Code {
    /// The transport uses the same numbering as the shared decoder, including Unknown.
    #[cfg_attr(not(feature = "grpc"), allow(dead_code))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == number_of(self)))]
    pub(crate) const fn number_step(self) -> i32 {
        match self {
            Self::Ok => 0,
            Self::Cancelled => 1,
            Self::Unknown => 2,
            Self::InvalidArgument => 3,
            Self::DeadlineExceeded => 4,
            Self::NotFound => 5,
            Self::AlreadyExists => 6,
            Self::PermissionDenied => 7,
            Self::ResourceExhausted => 8,
            Self::FailedPrecondition => 9,
            Self::Aborted => 10,
            Self::OutOfRange => 11,
            Self::Unimplemented => 12,
            Self::Internal => 13,
            Self::Unavailable => 14,
            Self::DataLoss => 15,
            Self::Unauthenticated => 16,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Code, code_of};

    #[test]
    fn each_code_has_the_number_that_names_it() {
        for number in 0..=16 {
            assert_eq!(code_of(number) as i32, number);
            assert_eq!(code_of(number).number_step(), number);
        }
        assert_eq!((code_of(-1), code_of(17)), (Code::Unknown, Code::Unknown));
    }
}
