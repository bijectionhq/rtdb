//! Composition of the production decisions for definition searches, admission rounds, range postings and local listeners.

use crate::{definition_search_step as search, listener_step as listener, positions_step as positions, registry_step as registry,
    store_admission_step as admission};
use vstd::prelude::*;

verus! {

proof fn an_unread_catalog_is_not_an_absent_definition<D, E>(error: E)
    ensures
        search::opening::<D, E>(Err(error)) == Err::<D, registry::Reply<E>>(registry::Reply::Failed(error)),
        registry::result_of(registry::Reply::Failed(error)) != Ok::<Option<u32>, E>(None),
{
}

proof fn the_only_partition_answers_like_the_first_of_many<F: Fn(usize) -> Option<u32>>(lookup: F, n: u32)
    requires call_ensures(lookup, (0usize,), Some(n)),
    ensures
        registry::plan(1) == registry::Search::Only,
        search::answers(lookup, 1, Some(n)),
{
    let out = Some(n);
    assert(out->Some_0 == n);
    assert(crate::definition_step::first(lookup, 1usize, 0usize, out->Some_0));
}

proof fn no_partition_names_no_definition<F: Fn(usize) -> Option<u32>>(lookup: F)
    ensures
        registry::plan(0) == registry::Search::Empty,
        search::answers(lookup, 0, None),
{
}

proof fn a_new_generation_never_starts_past_itself(held: u64, expected: u64)
    requires held <= expected, expected < u64::MAX,
    ensures
        admission::born((expected + 1) as u64, Some(held)).floor < expected + 1,
        admission::born((expected + 1) as u64, Some(held)).closes_after_micros is None,
{
}

proof fn spent_attempts_never_read_as_an_absent_record<R>()
    ensures admission::told::<R>(admission::Ending::Exhausted) != admission::told::<R>(admission::Ending::Stands(None)),
{
}

proof fn removing_a_posting_undoes_adding_it(count: usize)
    requires count < usize::MAX,
    ensures positions::left(positions::added(count)) == if count == 0 { None } else { Some(count) },
{
}

proof fn each_level_widens_by_one_digit_up_to_every_place(level: u32)
    requires level < 8,
    ensures
        positions::width((level + 1) as u32) == positions::width(level) + 4,
        positions::width(0) == 0,
        positions::width(8) == 32,
{
}

proof fn an_empty_prefix_keeps_the_newest_receipt<P>(one: Option<P>, other: Option<P>, newest: Option<P>)
    ensures
        positions::latest(None, newest) == newest,
        positions::latest(one, positions::latest(other, newest)) == positions::latest(positions::latest(one, other), newest),
{
}

proof fn a_bound_listener_names_only_loopback<T>(pgwire: Option<(T, bool)>, grpc: Option<(T, bool)>)
    requires listener::judged(pgwire, grpc) is Loopback,
    ensures
        pgwire is Some || grpc is Some,
        pgwire is Some ==> pgwire->Some_0.1,
        grpc is Some ==> grpc->Some_0.1,
{
}

proof fn a_refusal_names_the_pgwire_address_first<T>(address: T, grpc: Option<(T, bool)>)
    ensures
        listener::judged(Some((address, false)), grpc) == listener::Judged::Foreign(address),
        listener::judged::<T>(None, None) is Unnamed,
{
}

}
