//! Which published branch of a parent counts as its child when the parent ends.
//!
//! `verification/verus/w34_c02_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` holds what `found` holds where `admits`, and nothing else.
pub open spec fn kept<T>(found: Option<T>, admits: bool, out: Option<T>) -> bool {
    out == if admits { found } else { None::<T> }
}

}

/// Whether a child is served to anyone. `hidden` is `None` for a child without a binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (hidden == Some(false))))]
pub(super) fn is_visible(hidden: Option<bool>) -> bool {
    match hidden {
        Some(hidden) => !hidden,
        None => false,
    }
}

/// The pool of a route, where the route is `named` for the child itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    route matches Some(held) ==> kept(Some(held.1), held.0, out),
    route is None ==> out is None,
))]
pub(super) fn routed<T>(route: Option<(bool, T)>) -> Option<T> {
    match route {
        Some((named, pool)) => if named { Some(pool) } else { None },
        None => None,
    }
}

/// Whether a head can still serve in the pool that the route names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !ended && same_pool))]
pub(super) fn may_serve(ended: bool, same_pool: bool) -> bool {
    !ended && same_pool
}

/// The branch point, where the signed birth states the parent and the child that were asked for. `asked` is that pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    branch matches Some(held) ==> kept(Some(held.1), (held.0, child) == asked, out),
    branch is None ==> out is None,
))]
pub(super) fn branch_between<T>(branch: Option<(u128, T)>, child: u128, asked: (u128, u128)) -> Option<T> {
    match branch {
        Some((parent, point)) => if parent == asked.0 && child == asked.1 { Some(point) } else { None },
        None => None,
    }
}

/// Whether a head that the route names is a published branch. An unbound birth is not published yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!ended && same_pool && !unbound),
))]
pub(super) fn is_published(ended: bool, same_pool: bool, unbound: bool) -> bool {
    may_serve(ended, same_pool) && !unbound
}
