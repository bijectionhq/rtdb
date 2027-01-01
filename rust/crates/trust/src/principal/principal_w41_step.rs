//! What a configured policy is charged for.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/trust` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The sum, or the greatest number where it does not fit.
pub(crate) open spec fn charge(bytes: int, held: int, fixed: int) -> int {
    if bytes + held + fixed <= usize::MAX { bytes + held + fixed } else { usize::MAX as int }
}

}

/// The charge of `bytes` and one more entry, which holds `held` bytes beside its `fixed` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == charge(bytes as int, held as int, fixed as int)))]
pub(crate) fn charged(bytes: usize, held: usize, fixed: usize) -> usize {
    let room = usize::MAX - bytes;
    if held > room || fixed > room - held { usize::MAX } else { bytes + held + fixed }
}

/// A named table holds its schema and table buffers plus a fixed 96-byte entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == charge(bytes as int, schema as int + table as int, 96),
))]
pub(super) fn charge_table(bytes: usize, schema: usize, table: usize) -> usize {
    charged(charged(bytes, schema, 0), table, 96)
}

/// Each database override retains its name, its grant and a fixed 64-byte entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == charge(bytes as int, name as int + grant as int, 64),
))]
pub(super) fn charge_override(bytes: usize, name: usize, grant: usize) -> usize {
    charged(charged(bytes, name, 64), grant, 0)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_charge_stops_at_the_greatest_number() {
        assert_eq!(charge_override(1, 2, 3), 70);
        assert_eq!(charge_override(1, 2, usize::MAX), usize::MAX);
        assert_eq!(charge_table(1, 2, 3), 102);
        assert_eq!(charge_table(1, usize::MAX, 1), usize::MAX);
        assert_eq!(charged(1, 2, 32), 35);
        assert_eq!(charged(usize::MAX - 34, 2, 32), usize::MAX);
        assert_eq!(charged(usize::MAX - 33, 2, 32), usize::MAX);
        assert_eq!(charged(2, usize::MAX, usize::MAX), usize::MAX);
    }
}
