#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn allows(
        same_pool: bool, signed_pool: bool, exact_birth: bool, covered: bool, granted: u16, required: u16,
    ) -> bool {
        same_pool && signed_pool && exact_birth && covered && required != 0 && granted & required == required
    }

    pub open spec fn covers(
        same_use: bool, accepted: (u64, u64), observed: (u64, u64),
    ) -> bool {
        same_use && accepted.0 <= observed.0 && accepted.1 <= observed.1
    }

    /// Whether a fixed identifier carries at least one nonzero byte.
    pub open spec fn nonzero(bytes: Seq<u8>) -> bool {
        exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allows(same_pool, signed_pool, exact_birth, covered, granted, required),
))]
pub(crate) fn authorize(
    same_pool: bool, signed_pool: bool, exact_birth: bool, covered: bool, granted: u16, required: u16,
) -> bool {
    same_pool && signed_pool && exact_birth && covered && required != 0 && granted & required == required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(same_use, accepted, observed),
))]
pub(crate) fn advance(same_use: bool, accepted: (u64, u64), observed: (u64, u64)) -> bool {
    same_use && observed.0 >= accepted.0 && observed.1 >= accepted.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current == issued && now < expires_at),
))]
pub(crate) fn root_live(current: u64, issued: u64, now: i64, expires_at: i64) -> bool {
    current == issued && expires_at > now
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (writes && exact_actor && recorded == observed),
))]
pub(crate) fn write_admission(writes: bool, exact_actor: bool, recorded: u64, observed: u64) -> bool {
    writes && exact_actor && recorded == observed
}

/// Whether `bytes` contains at least one nonzero byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nonzero(bytes@)))]
pub(crate) fn is_nonzero(bytes: &[u8]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] bytes@[k] == 0,
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[i as int] != 0); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether a database authorization that asks for Export satisfies the copy-export access and whole-label requirements.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!needs_export || (admits_copy_export && all_labels)),
))]
pub(crate) fn export_admitted(needs_export: bool, admits_copy_export: bool, all_labels: bool) -> bool {
    !needs_export || (admits_copy_export && all_labels)
}

/// Whether a copy-export permit binds the required rights, unrestricted reader scope, and matching member key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (needed_bits == expected_bits && unrestricted && key_matches),
))]
pub(crate) fn copy_actor_bound(
    needed_bits: u16, expected_bits: u16, unrestricted: bool, key_matches: bool,
) -> bool {
    needed_bits == expected_bits && unrestricted && key_matches
}

/// Whether a family member page is admitted: nonzero member id and strictly before chain expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (nonzero(member@) && now < expires_at),
))]
pub(crate) fn member_page_admitted(member: &[u8; 16], now: i64, expires_at: i64) -> bool {
    is_nonzero(member) && expires_at > now
}

pub(crate) enum DirectoryFacts {
    Feed { same_pool: bool, ranges: usize, readable: bool },
    Deadlines { same_pool: bool, unrestricted: bool, read: bool, births_readable: bool },
    Route { pool_allowed: bool, key_len: usize, readable: bool },
    Journal { cell_wide: bool, readable: bool },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_cell && match facts {
        DirectoryFacts::Feed { same_pool, ranges, readable } => same_pool && ranges > 0 && readable,
        DirectoryFacts::Deadlines { same_pool, unrestricted, read, births_readable } =>
            same_pool && unrestricted && read && births_readable,
        DirectoryFacts::Route { pool_allowed, key_len, readable } => pool_allowed && key_len > 0 && readable,
        DirectoryFacts::Journal { cell_wide, readable } => cell_wide && readable,
    }),
))]
pub(crate) fn directory_admitted(same_cell: bool, facts: DirectoryFacts) -> bool {
    if !same_cell { return false; }
    match facts {
        DirectoryFacts::Feed { same_pool, ranges, readable } => same_pool && ranges != 0 && readable,
        DirectoryFacts::Deadlines { same_pool, unrestricted, read, births_readable } =>
            same_pool && unrestricted && read && births_readable,
        DirectoryFacts::Route { pool_allowed, key_len, readable } => pool_allowed && key_len != 0 && readable,
        DirectoryFacts::Journal { cell_wide, readable } => cell_wide && readable,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (key_len > 0 && readable)))]
pub(crate) fn deadline_birth_admitted(key_len: usize, readable: bool) -> bool {
    readable && key_len != 0
}

#[cfg(test)]
mod tests {
    use super::{DirectoryFacts, deadline_birth_admitted, directory_admitted};

    #[test]
    fn directory_pages_require_their_own_scope_in_the_same_cell() {
        let deadlines = |reads, every_birth| DirectoryFacts::Deadlines {
            same_pool: true, unrestricted: true, read: reads, births_readable: every_birth,
        };
        assert!(directory_admitted(true, deadlines(true, true)));
        assert!(!directory_admitted(false, deadlines(true, true)));
        assert!(!directory_admitted(true, deadlines(false, true)));
        assert!(!directory_admitted(true, deadlines(true, deadline_birth_admitted(0, true))));
        assert!(!directory_admitted(true, deadlines(true, deadline_birth_admitted(1, false))));
        assert!(!directory_admitted(true, DirectoryFacts::Feed { same_pool: true, ranges: 0, readable: true }));
        assert!(!directory_admitted(true, DirectoryFacts::Route { pool_allowed: true, key_len: 0, readable: true }));
        assert!(!directory_admitted(true, DirectoryFacts::Journal { cell_wide: false, readable: true }));
    }
}
