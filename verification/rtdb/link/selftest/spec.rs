pub open spec fn before(a: nat, b: nat) -> bool {
    a < b
}

pub open spec fn at_or_before(a: nat, b: nat) -> bool {
    before(a, b) || a == b
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (used < limit),
))]
pub(crate) fn has_room(used: usize, limit: usize) -> bool {
    used < limit
}
