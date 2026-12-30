//! Rights required before a transaction opens and once its row effects are known.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_value::error::Key;
use rtdb_trust::rights::{RightSet, WritePath, WriteUse};
#[cfg(verus_keep_ghost)]
use rtdb_trust::rights::Right;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|held: RightSet| #[trigger] held.covers(out) <==> {
        &&& held.holds(Right::Write)
        &&& erases ==> held.holds(Right::Erase)
        &&& reads ==> held.holds(Right::Read)
    },
))]
pub(super) fn row_rights(erases: bool, writes: bool, reads: bool) -> RightSet {
    RightSet::of_write(WritePath::Session, WriteUse { erases, writes, reads })
}

/// Opening permits reads and writes, with erasure checked at the statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|held: RightSet| #[trigger] held.covers(out) <==>
        (held.holds(Right::Write) && held.holds(Right::Read)),
))]
pub(crate) fn open_session_rights() -> RightSet {
    RightSet::of_write(WritePath::Session, WriteUse::unknown())
}

/// Native transactions with no write effects still require permission to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.mask() != 0,
    forall|held: RightSet| #[trigger] held.covers(out) <==> {
        &&& erases ==> held.holds(Right::Erase)
        &&& writes ==> held.holds(Right::Write)
        &&& (reads || (!erases && !writes)) ==> held.holds(Right::Read)
    },
))]
pub(super) fn native_rights(erases: bool, writes: bool, reads: bool) -> RightSet {
    RightSet::of_write(WritePath::Native, WriteUse {
        erases, writes, reads,
    })
}

/// A refusal before a native send or status lookup cannot settle any earlier send.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match admission {
        Ok(value) => out == Ok(value),
        Err(reason) => out == Err((reason, Key::Uncompared)),
    },
))]
pub(super) fn before_lookup<T, E>(admission: Result<T, E>) -> Result<T, (E, Key)> {
    match admission {
        Ok(value) => Ok(value),
        Err(reason) => Err((reason, Key::Uncompared)),
    }
}
