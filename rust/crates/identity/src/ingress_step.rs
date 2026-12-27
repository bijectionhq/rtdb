//! Trust anchor collection and binding of a verified issuer to its cell.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AnchorFault {
    Pem,
    Roots,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn can_build(count: int) -> bool { count > 0 }

pub(super) open spec fn explanation(fault: AnchorFault) -> Seq<char> {
    match fault {
        AnchorFault::Pem => "Invalid ingress client trust anchor PEM"@,
        AnchorFault::Roots => "Invalid ingress client trust anchors"@,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match item {
        Ok(root) => out == Ok::<T, AnchorFault>(root),
        Err(_) => out == Err::<T, AnchorFault>(AnchorFault::Pem),
    },
))]
pub(super) fn decoded<T, E>(item: Result<T, E>) -> Result<T, AnchorFault> {
    match item {
        Ok(root) => Ok(root),
        Err(_) => Err(AnchorFault::Pem),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == roots@.push(root),
))]
pub(super) fn append_root<T>(roots: Vec<T>, root: T) -> Vec<T> {
    let mut list = roots;
    list.push(root);
    list
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match item {
        Ok(root) => match out { Ok(list) => list@ == roots@.push(root), Err(_) => false },
        Err(_) => out == Err::<Vec<T>, AnchorFault>(AnchorFault::Pem),
    },
))]
pub(super) fn collect_root<T, E>(roots: Vec<T>, item: Result<T, E>) -> Result<Vec<T>, AnchorFault> {
    match decoded(item) {
        Ok(root) => Ok(append_root(roots, root)),
        Err(fault) => Err(fault),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (can_build(count as int)),
))]
pub(super) fn has_anchors(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures if can_build(roots@.len() as int) { out == Ok::<&[T], AnchorFault>(roots) }
        else { out == Err::<&[T], AnchorFault>(AnchorFault::Roots) },
))]
pub(super) fn anchor_set<T>(roots: &[T]) -> Result<&[T], AnchorFault> {
    if has_anchors(roots.len()) { Ok(roots) } else { Err(AnchorFault::Roots) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match built {
        Ok(verifier) => out == Ok::<T, AnchorFault>(verifier),
        Err(_) => out == Err::<T, AnchorFault>(AnchorFault::Roots),
    },
))]
pub(super) fn issuer<T, E>(built: Result<T, E>) -> Result<T, AnchorFault> {
    match built {
        Ok(verifier) => Ok(verifier),
        Err(_) => Err(AnchorFault::Roots),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match issuer {
        Ok(verifier) => out == Ok::<(C, V), AnchorFault>((cell, verifier)),
        Err(fault) => out == Err::<(C, V), AnchorFault>(fault),
    },
))]
pub(super) fn bind_cell<C, V>(cell: C, issuer: Result<V, AnchorFault>) -> Result<(C, V), AnchorFault> {
    match issuer {
        Ok(verifier) => Ok((cell, verifier)),
        Err(reason) => Err(reason),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == explanation(fault),
))]
pub(super) fn anchor_message(fault: AnchorFault) -> &'static str {
    match fault {
        AnchorFault::Pem => "Invalid ingress client trust anchor PEM",
        AnchorFault::Roots => "Invalid ingress client trust anchors",
    }
}
