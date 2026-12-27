//! Composition laws for the production decisions.

use crate::{profile_step, movement_step, env_step, derived_lane_step, literal_step};
use vstd::prelude::*;

verus! {

proof fn providing_a_port_removes_the_observation(cap: profile_step::Capability, text: &str)
    ensures
        profile_step::disclosed(profile_step::Report::Observed(cap, text)) == Some(text),
        profile_step::disclosed(profile_step::Report::Opaque(cap)) == None,
{
}

proof fn both_guards_use_the_same_route<P>(source: P, destination: P)
    ensures movement_step::incoming(destination, source) == movement_step::outgoing(source, destination),
{
}

proof fn two_adoptions_advance_twice(source: u64, middle: u64, last: u64)
    requires
        movement_step::versions(source) == Some((source, middle)),
        movement_step::versions(middle) == Some((middle, last)),
    ensures last as int == source + 2,
{
}

proof fn replacing_a_public_path_keeps_the_asker<T>(user: Option<T>, schema: T, path: Seq<T>)
    ensures env_step::repath(env_step::lookup(user, seq![schema]), path) == env_step::lookup(user, path),
{
}

proof fn obsolete_owners_need_new_history(format: u32, ordinal: u32)
    ensures
        derived_lane_step::missing(derived_lane_step::current(Some(format), format, false, ordinal, ordinal)),
        !derived_lane_step::publish(Some(false)),
{
}

proof fn more_input_never_reduces_scratch(data: u64, before: u64, after: u64)
    requires before <= after,
    ensures derived_lane_step::scratch(data, before) <= derived_lane_step::scratch(data, after),
{
}

proof fn exact_width_has_no_padding(bits: u16)
    ensures literal_step::padding(literal_step::bytes_for(bits), literal_step::bytes_for(bits)) == Some(0),
{
}

proof fn padding_fills_the_width(bits: u16, used: usize, extra: usize)
    requires literal_step::padding(literal_step::bytes_for(bits), used) == Some(extra),
    ensures used + extra == literal_step::bytes_for(bits),
{
}

proof fn a_separator_cannot_repeat(start: usize, offset: usize)
    ensures !literal_step::separator(true, start, offset),
{
}

}
