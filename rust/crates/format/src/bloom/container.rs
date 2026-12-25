//! One container of a serialized bitmap, as a list, as bits or as runs: which low values it holds.
//!
//! A list and the runs are only made where they ascend, which is what their bisection rests on. So every container answers
//! for exactly the values in its bytes. `verification/verus/bloom_container` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::low_values::{Lows, is_marked};
#[cfg(verus_keep_ghost)]
use super::low_values::{climbs, listed, marked};
use super::place_walk::Container;
#[cfg(verus_keep_ghost)]
use super::place_walk::Holding;
use super::run_step::Runs;
#[cfg(verus_keep_ghost)]
use super::run_step::{apart, covered, total};

pub struct Stored<'a> { kind: Kind<'a> }

enum Kind<'a> {
    List(Lows<'a>),
    Bits(&'a [u8; 8192]),
    Runs(Runs<'a>),
}

#[cfg(verus_keep_ghost)]
verus! {

impl<'a> Stored<'a> {
    #[verifier::type_invariant]
    closed spec fn sound(self) -> bool {
        match self.kind {
            Kind::List(values) => climbs(values.all()),
            Kind::Bits(_) => true,
            Kind::Runs(runs) => apart(runs.all()),
        }
    }
}

impl Holding for Stored<'_> {
    closed spec fn has(&self, low: u16) -> bool {
        match self.kind {
            Kind::List(values) => listed(values.all(), low as int),
            Kind::Bits(bits) => marked(bits@, low),
            Kind::Runs(runs) => covered(runs.all(), low as int),
        }
    }
}

}

/// `None` where a value does not exceed the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> climbs(values@),
    out matches Some(held) ==> forall|low: u16| #[trigger] held.has(low) == listed(values@, low as int),
))]
pub fn of_list<'a>(values: &'a [[u8; 2]]) -> Option<Stored<'a>> {
    match Lows::admit(values) {
        Some(values) => Some(Stored { kind: Kind::List(values) }),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|low: u16| #[trigger] out.has(low) == marked(bits@, low),
))]
pub fn of_bits<'a>(bits: &'a [u8; 8192]) -> Stored<'a> { Stored { kind: Kind::Bits(bits) } }

/// `None` where the runs do not ascend apart or do not hold `cardinality` values.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> apart(runs@) && total(runs@) == cardinality,
    out matches Some(held) ==> forall|low: u16| #[trigger] held.has(low) == covered(runs@, low as int),
))]
pub fn of_runs<'a>(runs: &'a [[u8; 4]], cardinality: usize) -> Option<Stored<'a>> {
    match Runs::admit(runs, cardinality) {
        Some(runs) => Some(Stored { kind: Kind::Runs(runs) }),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == container.has(low)))]
fn holds(container: &Stored<'_>, low: u16) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { use_type_invariant(container); }
    match &container.kind {
        Kind::List(values) => values.holds(low),
        Kind::Bits(bits) => is_marked(bits, low),
        Kind::Runs(runs) => runs.holds(low),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Container for Stored<'_> {
    fn contains(&self, low: u16) -> bool { holds(self, low) }
}
