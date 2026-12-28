//! Whether an admitted read is the one that a token names. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::coord::Cut;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: token_of_statement = RTDB.Query.ExplicitSession.snapshotDatabase
pub(super) open spec fn same_database_spec(observed: [u8; 16], expected: [u8; 16]) -> bool {
    observed == expected
}

// lean-link: token_of_statement = RTDB.Query.ExplicitSession.snapshotMatches
pub(super) open spec fn is_named_spec(
    admitted: Option<([u8; 16], u64, [u8; 32])>, database: [u8; 16], position: u64, history: [u8; 32],
) -> bool {
    admitted == Some((database, position, history))
}
}

/// Authentication uses the expected database, and the payload must name it too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == same_database_spec(observed, expected),
    out <==> observed == expected,
))]
pub(super) fn same_database(observed: [u8; 16], expected: [u8; 16]) -> bool {
    let same = observed == expected;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(observed =~= expected); } }
    same
}

/// Whether `admitted`, a read by its cut and the history that holds it, is the read at `cut` in `history`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (admitted == Some((cut, history))),
    out == is_named_spec(
        match admitted {
            Some((held, holder)) => Some((held.database.0, held.version.0, holder)),
            None => None,
        },
        cut.database.0, cut.version.0, history,
    ),
))]
pub(super) fn is_named(admitted: Option<(Cut, [u8; 32])>, cut: Cut, history: [u8; 32]) -> bool {
    match admitted {
        Some((held, holder)) => {
            let same = holder == history;
            #[cfg(verus_keep_ghost)]
            proof! { if same { assert(holder =~= history); } }
            same && held.is_at(cut.database_id(), cut.position())
        }
        None => false,
    }
}
