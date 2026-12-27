//! Transaction prechecks, time zone routing and parameter status allocation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which statement declares the characteristics of a transaction.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Declared { Begin, SetTransaction }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn begins(declared: Declared) -> bool { declared is Begin }

pub(super) open spec fn tag<T>(declared: Declared, begin: T, set: T) -> T {
    match declared { Declared::Begin => begin, Declared::SetTransaction => set }
}

pub(super) open spec fn timezone(name: Seq<u8>) -> bool {
    8 == name.len()
        && name[0] == b't' && name[1] == b'i' && name[2] == b'm' && name[3] == b'e'
        && name[4] == b'z' && name[5] == b'o' && name[6] == b'n' && name[7] == b'e'
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> begins(declared),
))]
pub(super) fn check_begin(declared: Declared) -> bool {
    match declared { Declared::Begin => true, Declared::SetTransaction => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tag(declared, begin, set),
))]
pub(super) fn transaction_tag<T>(declared: Declared, begin: T, set: T) -> T {
    if check_begin(declared) { begin } else { set }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> timezone(name@),
))]
pub(super) fn zone_name(name: &[u8]) -> bool {
    name.len() == 8
        && name[0] == b't' && name[1] == b'i' && name[2] == b'm' && name[3] == b'e'
        && name[4] == b'z' && name[5] == b'o' && name[6] == b'n' && name[7] == b'e'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (direct || match parameter { Some(name) => timezone(name@), None => false }),
))]
pub(super) fn sets_zone(direct: bool, parameter: Option<&[u8]>) -> bool {
    direct || match parameter { Some(name) => zone_name(name), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 4 * bytes <= usize::MAX,
))]
pub(super) fn charge_fits(bytes: usize) -> bool {
    bytes <= usize::MAX / 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if 4 * bytes <= usize::MAX { Some((4 * bytes) as usize) } else { None },
))]
pub(super) fn name_charge(bytes: usize) -> Option<usize> {
    if charge_fits(bytes) { Some(bytes * 4) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match value { Some(text) => Some((name, text)), None => None }),
))]
pub(super) fn parameter_status<K, V>(name: K, value: Option<V>) -> Option<(K, V)> {
    match value { Some(text) => Some((name, text)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match zone { Some(text) => Ok(text), None => Err(()) }),
))]
pub(super) fn require_zone<T>(zone: Option<T>) -> Result<T, ()> {
    match zone { Some(text) => Ok(text), None => Err(()) }
}

/// Catalog-free expressions must not open a read on the session database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if required { Some(database) } else { None },
))]
pub(super) fn inspection_target<D>(required: bool, database: D) -> Option<D> {
    if required { Some(database) } else { None }
}

#[cfg(test)]
#[test]
fn catalog_free_controls_skip_inspection() {
    assert_eq!(inspection_target(false, "db"), None);
    assert_eq!(inspection_target(true, "db"), Some("db"));
}
