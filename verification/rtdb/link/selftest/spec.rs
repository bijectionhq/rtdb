// lean-link: precedence
pub open spec fn before(a: nat, b: nat) -> bool {
    a < b
}

// lean-link: precedence = RTDB.Link.Reference.atOrBefore
pub open spec fn at_or_before(a: nat, b: nat) -> bool {
    before(a, b) || a == b
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (used < limit),
))]
// lean-link: precedence = RTDB.Link.Reference.hasRoom
pub(crate) fn has_room(used: usize, limit: usize) -> bool {
    used < limit
}
