//! Pure decision steps for head-look birth and end reporting.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::told_end::{EndKind, EndRead, read_end};

/// Category of a birth lookup result.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BirthKind {
    Signed,
    Unsigned,
    NeverBorn,
    Unreadable,
}

/// Exit code for a birth lookup. Zero stands only for a signed birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> kind is Signed,
    out == 10 <==> kind is Unsigned,
    out == 11 <==> kind is NeverBorn,
    out == 13 <==> kind is Unreadable,
    out != 1,
))]
pub(crate) fn birth_exit_code(kind: BirthKind) -> u8 {
    match kind {
        BirthKind::Signed => 0,
        BirthKind::Unsigned => 10,
        BirthKind::NeverBorn => 11,
        BirthKind::Unreadable => 13,
    }
}

/// What a settled standing says of its end. Only a lost database names a successor, and a standing without an end is silent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 is Silent <==> end is None,
    end matches Some((kind, successor)) ==> {
        &&& out.0 is Dropped <==> kind == (EndKind::Terminal { named: false })
        &&& out.0 is Lost <==> kind == (EndKind::Lost { succeeded: true })
        &&& out.0 is Unexplained <==> kind == (EndKind::Lost { succeeded: false })
        &&& out.1 == (if kind is Lost { successor } else { None })
    },
    end is None ==> out.1 is None,
))]
pub(crate) fn recorded_end<S>(end: Option<(EndKind, Option<S>)>) -> (EndRead, Option<S>) {
    match end {
        Some((kind, successor)) => {
            let named = match kind {
                EndKind::Lost { .. } => successor,
                EndKind::Terminal { .. } | EndKind::Split => None,
            };
            (read_end(kind), named)
        }
        None => (EndRead::Silent, None),
    }
}
