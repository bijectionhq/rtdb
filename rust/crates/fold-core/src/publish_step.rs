#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn tail_is_adjacent(flushed: nat, lower: nat, upper: nat, at: nat) -> bool {
        lower == flushed && lower < upper && upper < at
    }

    pub open spec fn erase_is_between(base: nat, erase: nat, at: nat) -> bool {
        base < erase && erase < at
    }

    pub open spec fn erase_covers_input(admitted: nat, erase: nat, witness: Option<nat>) -> bool {
        erase <= admitted || witness == Some(erase)
    }

    /// Every argument is a version: the catalog folds each event at its record's version under the stream map, so
    /// `applying == erase` holds exactly when the erase's catalog event folds at its own transaction record.
    pub open spec fn erase_position_matches(catalog: nat, applying: nat, erase: nat) -> bool {
        catalog <= applying && applying == erase
    }

    /// The split-stream form (engine audit A40), for a catalog folding at log positions: the catalog's folded
    /// position and the applying record are log positions, and `erase_lsn` is the erase's record, `stream.lsn(erase)`.
    pub open spec fn erase_position_matches_split(catalog_folded: nat, applying: nat, erase_lsn: nat) -> bool {
        catalog_folded <= applying && applying == erase_lsn
    }

    pub open spec fn lower_set_can_close(bound: nat, floor: nat, flushed: nat) -> bool {
        bound <= floor && bound <= flushed
    }

    pub open spec fn life_contains(open: nat, close: Option<nat>, cut: nat) -> bool {
        open <= cut && match close {
            Some(at) => cut < at,
            None => true,
        }
    }

    pub open spec fn held_input(live: bool, covers_base: bool) -> bool {
        live && covers_base
    }

    pub open spec fn revocation_selects_input(admitted: nat, revoked: nat, may_hold: bool) -> bool {
        may_hold && admitted < revoked
    }

    pub open spec fn revocation_covers_input(base: nat, revoked: nat, output_lists_group: bool) -> bool {
        revoked <= base && !output_lists_group
    }

    pub open spec fn output_proves_exclusion(listed: bool, may_hold: bool, plan_filtered: bool) -> bool {
        !may_hold && (listed || plan_filtered)
    }

    pub open spec fn carry_revocation(base: nat, revoked: nat, filter_full: bool, plan_filtered: bool) -> bool {
        revoked <= base && filter_full && !plan_filtered
    }

    pub open spec fn exclusion_follows_plan(excluded: bool, plan_filtered: bool) -> bool {
        !excluded || plan_filtered
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tail_is_adjacent(flushed as nat, lower as nat, upper as nat, at as nat),
))]
pub fn attaches_tail(flushed: u64, lower: u64, upper: u64, at: u64) -> bool {
    lower == flushed && lower < upper && upper < at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (erase_is_between(base as nat, erase as nat, at as nat)
        && (absorbed is None || absorbed->Some_0 < erase)),
))]
pub fn erase_since_plan(base: u64, erase: u64, at: u64, absorbed: Option<u64>) -> bool {
    base < erase
        && erase < at
        && match absorbed {
            Some(covered) => covered < erase,
            None => true,
        }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == erase_covers_input(admitted as nat, erase as nat, match witness {
        Some(covered) => Some(covered as nat),
        None => None,
    }),
))]
pub fn erase_witness_covers_input(admitted: u64, erase: u64, witness: Option<u64>) -> bool {
    erase <= admitted || witness == Some(erase)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == erase_position_matches(catalog as nat, applying as nat, erase as nat),
))]
pub fn accepts_erase_position(catalog: u64, applying: u64, erase: u64) -> bool {
    catalog <= applying && applying == erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lower_set_can_close(bound as nat, floor as nat, flushed as nat),
))]
pub fn can_close_below(bound: u64, floor: u64, flushed: u64) -> bool {
    bound <= floor && bound <= flushed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == life_contains(open as nat, match close { Some(at) => Some(at as nat), None => None }, cut as nat),
))]
pub fn covers_cut(open: u64, close: Option<u64>, cut: u64) -> bool {
    open <= cut
        && match close {
            Some(closed) => cut < closed,
            None => true,
        }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == held_input(live, covers_base),
))]
pub fn input_available(live: bool, covers_base: bool) -> bool {
    live && covers_base
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == revocation_selects_input(admitted as nat, revoked as nat, may_hold),
))]
pub fn revocation_taints_input(admitted: u64, revoked: u64, may_hold: bool) -> bool {
    may_hold && admitted < revoked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == revocation_covers_input(base as nat, revoked as nat, output_lists_group),
))]
pub fn revocation_witness_covers_input(base: u64, revoked: u64, output_lists_group: bool) -> bool {
    revoked <= base && !output_lists_group
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == output_proves_exclusion(listed, may_hold, plan_filtered),
))]
pub fn output_excludes_revoked_group(listed: bool, may_hold: bool, plan_filtered: bool) -> bool {
    !may_hold && (listed || plan_filtered)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == carry_revocation(base as nat, revoked as nat, filter_full, plan_filtered),
))]
pub fn revocation_carried(base: u64, revoked: u64, filter_full: bool, plan_filtered: bool) -> bool {
    revoked <= base && filter_full && !plan_filtered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exclusion_follows_plan(excluded, plan_filtered),
))]
pub fn exclusion_backed_by_plan(excluded: bool, plan_filtered: bool) -> bool {
    !excluded || plan_filtered
}
