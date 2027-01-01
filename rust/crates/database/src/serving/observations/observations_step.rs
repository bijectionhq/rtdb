//! What an exported transition observation may rest on: its pages, its cut, its birth and its floor.
//!
//! `verification/verus/w34_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn exports(unrestricted: bool, birth: Option<usize>) -> bool {
    unrestricted && birth is Some && birth->Some_0 > 0
}

pub open spec fn stamped(at: u64, asked: u64, same_database: bool) -> bool {
    at == asked && same_database
}

pub open spec fn floor(own: u64, in_force: u64) -> u64 {
    if own < in_force { in_force } else { own }
}

pub open spec fn named_by(incarnation: Seq<u8>, writer: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < 16 ==> #[trigger] incarnation[i] == writer[i]
}

}

/// Whether one more page may be read after `taken` others. An observation reads at most 1024.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> taken < 1024))]
pub(crate) fn page_is_free(taken: usize) -> bool {
    taken < 1024
}

/// A page answers its one query at the cut that was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_cut && answers == 1)))]
pub(crate) fn answers_once(same_cut: bool, answers: usize) -> bool {
    same_cut && answers == 1
}

/// Rows are exported only where the place column alone decides who sees them. `by_place` is absent for a table without a
/// visibility column, and says of another one whether it is the place column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (by_place == Some(true) && !derived)))]
pub(crate) fn shows_places(by_place: Option<bool>, derived: bool) -> bool {
    match by_place {
        Some(by_place) => by_place && !derived,
        None => false,
    }
}

/// A stamp is of the position that was asked for, in the database that the frontier names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stamped(at, asked, same_database)))]
pub(crate) fn stamps(at: u64, asked: u64, same_database: bool) -> bool {
    at == asked && same_database
}

/// Whether a reader may export transitions. `birth` is the length of the key that binds the birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == exports(unrestricted, birth)))]
pub(crate) fn may_export(unrestricted: bool, birth: Option<usize>) -> bool {
    match birth {
        Some(key) => unrestricted && key > 0,
        None => false,
    }
}

/// The floor of a frontier: that of the captured head, or the one in force where that is higher.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == floor(own, in_force),
        out >= own,
        out >= in_force,
))]
pub(crate) fn frontier_floor(own: u64, in_force: u64) -> u64 {
    if own < in_force { in_force } else { own }
}

/// The incarnation that a writer's digest names: its first 16 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures named_by(out@, writer@)))]
pub(crate) fn incarnation_of(writer: &[u8; 32]) -> [u8; 16] {
    let mut id = [0u8; 16];
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= 16,
            forall|i: int| 0 <= i < next ==> #[trigger] id@[i] == writer@[i],
        decreases 16 - next,
    ))]
    while next < 16 {
        id[next] = writer[next];
        next += 1;
    }
    id
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_incarnation_is_the_first_half_of_its_writer() {
        let writer: [u8; 32] = std::array::from_fn(|i| i as u8);
        assert_eq!(incarnation_of(&writer)[..], writer[..16]);
    }

    #[test]
    fn only_an_unrestricted_reader_of_a_bound_birth_exports() {
        assert!(may_export(true, Some(1)));
        assert!(!may_export(true, Some(0)));
        assert!(!may_export(true, None));
        assert!(!may_export(false, Some(1)));
    }

    #[test]
    fn the_last_free_page_is_the_1024th() {
        assert!(page_is_free(1023));
        assert!(!page_is_free(1024));
    }

    #[test]
    fn a_table_without_a_place_column_shows_nothing() {
        assert!(shows_places(Some(true), false));
        assert!(!shows_places(Some(true), true));
        assert!(!shows_places(Some(false), false));
        assert!(!shows_places(None, false));
    }
}

/// A missing page keeps the whole scan pending, even after later successful probes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> (pending || probe is Err),
    out.1 <==> (probe matches Ok(closed) && closed),
))]
pub(super) fn closure_step<E>(pending: bool, probe: Result<bool, E>) -> (bool, bool) {
    match probe {
        Ok(closed) => (pending, closed),
        Err(_) => (true, false),
    }
}

#[cfg(test)]
#[test]
fn later_pages_do_not_clear_an_unknown_closure() {
    let (pending, include) = closure_step(false, Err(()));
    assert!(pending && !include);
    assert_eq!(closure_step::<()>(pending, Ok(true)), (true, true));
    assert_eq!(closure_step::<()>(false, Ok(false)), (false, false));
}
