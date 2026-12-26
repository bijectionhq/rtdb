//! Which cut a read takes its definitions at, and what a stored definition says of the tables before it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cut of the head for a read over the suffix behind its root, else the read's own. `untimed` stands for an own cut
/// without a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if past_root { head } else { match own { Some(cut) => cut, None => untimed } },
))]
pub(super) fn read_cut<T>(past_root: bool, head: T, own: Option<T>, untimed: T) -> T {
    if past_root {
        return head;
    }
    match own {
        Some(cut) => cut,
        None => untimed,
    }
}

/// The version that wrote a definition: the one stamped on its row, else the one that its event names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match stamped { Some(version) => version, None => named },
))]
pub(super) fn written_at(stamped: Option<u64>, named: u64) -> u64 {
    match stamped {
        Some(version) => version,
        None => named,
    }
}

/// The generation of a table whose newest reached line has this one, zero where no table of the name was dropped before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match line { Some(generation) => generation, None => 0 },
))]
pub(super) fn generation_after(line: Option<u64>) -> u64 {
    match line {
        Some(generation) => generation,
        None => 0,
    }
}

/// Whether a column has another type now. `same` compares its two types, and is absent where the table has no such column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(false)))]
pub(super) fn retypes(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => false,
    }
}
