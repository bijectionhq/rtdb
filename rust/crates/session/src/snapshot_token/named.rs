//! Whether an admitted read is the one that a token names. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::coord::Cut;

/// Whether `admitted`, a read by its cut and the history that holds it, is the read at `cut` in `history`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (admitted == Some((cut, history)))))]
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
