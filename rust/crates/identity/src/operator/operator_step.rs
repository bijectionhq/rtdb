//! Which names an operator can have, and which peers may speak over an operator connection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `h2`.
pub(super) open spec fn names_h2(protocol: Seq<u8>) -> bool { protocol =~= seq![104u8, 50u8] }

/// `node`.
pub(super) open spec fn names_node(name: Seq<u8>) -> bool { name =~= seq![110u8, 111u8, 100u8, 101u8] }

/// `worker`.
pub(super) open spec fn names_worker(name: Seq<u8>) -> bool { name =~= seq![119u8, 111u8, 114u8, 107u8, 101u8, 114u8] }

/// `follower`.
pub(super) open spec fn names_follower(name: Seq<u8>) -> bool {
    name =~= seq![102u8, 111u8, 108u8, 108u8, 111u8, 119u8, 101u8, 114u8]
}

/// `analytical`.
pub(super) open spec fn names_analytical(name: Seq<u8>) -> bool {
    name =~= seq![97u8, 110u8, 97u8, 108u8, 121u8, 116u8, 105u8, 99u8, 97u8, 108u8]
}

/// The name of what a process of the cell can be.
pub(super) open spec fn names_process(name: Seq<u8>) -> bool {
    names_node(name) || names_worker(name) || names_follower(name) || names_analytical(name)
}

}

/// Whether the handshake settled on HTTP/2.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (protocol matches Some(protocol) && names_h2(protocol@))))]
pub(super) fn speaks_h2(protocol: Option<&[u8]>) -> bool {
    match protocol {
        Some(name) => name.len() == 2 && name[0] == 104 && name[1] == 50,
        None => false,
    }
}

/// Whether a verified peer is the Control endpoint that an operator dials.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_scope && (protocol matches Some(protocol) && names_h2(protocol@)),
))]
pub(super) fn is_control_endpoint(same_scope: bool, protocol: Option<&[u8]>) -> bool {
    same_scope && speaks_h2(protocol)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_node(name@)))]
pub(super) fn is_node(name: &[u8]) -> bool {
    name.len() == 4 && name[0] == 110 && name[1] == 111 && name[2] == 100 && name[3] == 101
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_worker(name@)))]
pub(super) fn is_worker(name: &[u8]) -> bool {
    name.len() == 6 && name[0] == 119 && name[1] == 111 && name[2] == 114 && name[3] == 107 && name[4] == 101 && name[5] == 114
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_follower(name@)))]
pub(super) fn is_follower(name: &[u8]) -> bool {
    name.len() == 8 && name[0] == 102 && name[1] == 111 && name[2] == 108 && name[3] == 108
        && name[4] == 111 && name[5] == 119 && name[6] == 101 && name[7] == 114
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_analytical(name@)))]
pub(super) fn is_analytical(name: &[u8]) -> bool {
    name.len() == 10 && name[0] == 97 && name[1] == 110 && name[2] == 97 && name[3] == 108 && name[4] == 121
        && name[5] == 116 && name[6] == 105 && name[7] == 99 && name[8] == 97 && name[9] == 108
}

/// Whether a name says what a process is, so no operator can have it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_process(name@)))]
pub(super) fn is_process(name: &[u8]) -> bool {
    is_node(name) || is_worker(name) || is_follower(name) || is_analytical(name)
}

/// Whether an operator can have a name. `well_formed` says that its letters are allowed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> well_formed && !names_process(name@)))]
pub(super) fn may_name_operator(well_formed: bool, name: &[u8]) -> bool {
    well_formed && !is_process(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bytes_are_those_of_the_reserved_names() {
        for name in ["node", "worker", "follower", "analytical"] {
            assert!(is_process(name.as_bytes()) && !may_name_operator(true, name.as_bytes()));
        }
        assert!(may_name_operator(true, b"alice") && may_name_operator(true, b"nodes") && !may_name_operator(false, b"alice"));
        assert!(speaks_h2(Some(b"h2")) && !speaks_h2(Some(b"h3")) && !speaks_h2(None));
    }
}
