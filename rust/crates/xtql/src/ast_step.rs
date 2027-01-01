//! The rules of XTQL query syntax that need no text: arities, placeholders, option choices and binding forms.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The places that a placeholder can name.
pub open spec fn is_place(place: usize) -> bool {
    1 <= place && place <= 1024
}

/// The parameters needed once `place` was met.
pub open spec fn needs(found: usize, place: usize) -> usize {
    if found >= place { found } else { place }
}

}

/// The place that a placeholder of an anonymous query function names.
#[derive(Clone, Copy)]
pub(crate) enum Slot {
    At(usize),
    /// `%` before something that is no number.
    NotPositional,
    /// A number that no parameter can have.
    Outside,
}

/// What an option with two words says.
#[derive(Clone, Copy)]
pub(crate) enum Choice {
    Unstated,
    First,
    Second,
    Unknown,
}

/// Which names a list of bindings makes.
#[derive(Clone, Copy)]
pub(crate) enum BindingSpec {
    Output,
    Column,
    Variable,
}

/// The greatest place of a placeholder.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_PLACEHOLDER: usize = 1024;

/// The place of a placeholder. A bare `%` names the first, and `stated` is the number after `%`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bare ==> out == Slot::At(1),
        !bare && stated is None ==> out is NotPositional,
        !bare ==> (stated matches Some(place) ==>
            if is_place(place) { out == Slot::At(place) } else { out is Outside }),
        out matches Slot::At(place) ==> is_place(place),
))]
pub(crate) fn slot(bare: bool, stated: Option<usize>) -> Slot {
    if bare {
        return Slot::At(1);
    }
    match stated {
        Some(place) => if place >= 1 && place <= MAX_PLACEHOLDER { Slot::At(place) } else { Slot::Outside },
        None => Slot::NotPositional,
    }
}

/// The parameters of an anonymous query function that holds a placeholder at `place`, where `found` were needed before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == needs(found, place),
))]
pub(crate) fn needed(found: usize, place: usize) -> usize {
    if place > found { place } else { found }
}

/// Whether a symbol is a placeholder, which only the body of an anonymous query function has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> anonymous && percent,
))]
pub(crate) fn placeholder(anonymous: bool, percent: bool) -> bool {
    anonymous && percent
}

/// Whether names are distinct, by how many stay without their repeats.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unique == stated,
))]
pub(crate) fn distinct(unique: usize, stated: usize) -> bool {
    unique == stated
}

/// Whether a form that may be left out can stand. `given` says whether it is nil and whether it has the form asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> given == Some((false, false)),
))]
pub(crate) fn optional_stands(given: Option<(bool, bool)>) -> bool {
    match given {
        Some((nil, formed)) => nil || formed,
        None => true,
    }
}

/// Whether `from` has more than a table and its options.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> arguments > 2,
))]
pub(crate) fn excess_options(arguments: usize) -> bool {
    arguments > 2
}

/// What an option with two words says. An absent one says nothing, whatever else holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unstated <==> absent,
        out is First <==> !absent && first,
        out is Second <==> !absent && !first && second,
))]
pub(crate) fn choice(absent: bool, first: bool, second: bool) -> Choice {
    if absent {
        Choice::Unstated
    } else if first {
        Choice::First
    } else if second {
        Choice::Second
    } else {
        Choice::Unknown
    }
}

/// Whether an order descends, by its choice between `asc` and `desc`. `None` where the choice is neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> direction is Second,
        out is None <==> direction is Unknown,
))]
pub(crate) fn descends(direction: Choice) -> Option<bool> {
    match direction {
        Choice::Unstated | Choice::First => Some(false),
        Choice::Second => Some(true),
        Choice::Unknown => None,
    }
}

/// Where an order puts nulls, by its choice between `first` and `last`. The inner `None` leaves it to the direction, and the
/// outer one says that the choice is neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> nulls is Unknown,
        out matches Some(stated) ==> (stated is None <==> nulls is Unstated),
        out matches Some(Some(first)) ==> (first <==> nulls is First),
))]
pub(crate) fn nulls_first(nulls: Choice) -> Option<Option<bool>> {
    match nulls {
        Choice::Unstated => Some(None),
        Choice::First => Some(Some(true)),
        Choice::Second => Some(Some(false)),
        Choice::Unknown => None,
    }
}

/// Whether a bare symbol binds the column of its own name. A binding of variables names both sides.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> spec is Variable,
))]
pub(crate) fn takes_symbol(spec: BindingSpec) -> bool {
    match spec {
        BindingSpec::Output | BindingSpec::Column => true,
        BindingSpec::Variable => false,
    }
}

/// Whether `unnest` has one argument, a map of one entry. `entries` is `None` where the first argument is no map.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> arguments == 1 && entries == Some(1usize),
))]
pub(crate) fn single_binding(arguments: usize, entries: Option<usize>) -> bool {
    match entries {
        Some(count) => arguments == 1 && count == 1,
        None => false,
    }
}

/// Whether the leading character of a map key can be taken off as one UTF-16 code unit. `units` is `None` for an empty key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> units == Some(1usize),
))]
pub(crate) fn leading_unit(units: Option<usize>) -> bool {
    match units {
        Some(count) => count == 1,
        None => false,
    }
}

pub(crate) enum Source { From, Rel, Unify, UnionAll }

pub(crate) enum QueryOp { Quote, Function, Pipeline, Source(Source) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if quote { Some(QueryOp::Quote) }
        else if function { Some(QueryOp::Function) }
        else if pipeline { Some(QueryOp::Pipeline) }
        else if from { Some(QueryOp::Source(Source::From)) }
        else if rel { Some(QueryOp::Source(Source::Rel)) }
        else if unify { Some(QueryOp::Source(Source::Unify)) }
        else if union { Some(QueryOp::Source(Source::UnionAll)) }
        else { None }),
))]
pub(crate) fn query_op(quote: bool, function: bool, pipeline: bool, from: bool, rel: bool, unify: bool, union: bool) -> Option<QueryOp> {
    if quote { Some(QueryOp::Quote) }
    else if function { Some(QueryOp::Function) }
    else if pipeline { Some(QueryOp::Pipeline) }
    else if from { Some(QueryOp::Source(Source::From)) }
    else if rel { Some(QueryOp::Source(Source::Rel)) }
    else if unify { Some(QueryOp::Source(Source::Unify)) }
    else if union { Some(QueryOp::Source(Source::UnionAll)) }
    else { None }
}

pub(crate) enum Conversion { Text, Cast, Session, Interval }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if text { Some(Conversion::Text) }
        else if cast { Some(Conversion::Cast) }
        else if session { Some(Conversion::Session) }
        else if interval { Some(Conversion::Interval) }
        else { None }),
))]
pub(crate) fn conversion(text: bool, cast: bool, session: bool, interval: bool) -> Option<Conversion> {
    if text { Some(Conversion::Text) }
    else if cast { Some(Conversion::Cast) }
    else if session { Some(Conversion::Session) }
    else if interval { Some(Conversion::Interval) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if order { Some(Window::Order) }
        else if limit { Some(Window::Limit) }
        else if offset { Some(Window::Offset) }
        else { None }),
))]
pub(crate) fn row_window(order: bool, limit: bool, offset: bool) -> Option<Window> {
    if order { Some(Window::Order) }
    else if limit { Some(Window::Limit) }
    else if offset { Some(Window::Offset) }
    else { None }
}

pub(crate) enum Window { Order, Limit, Offset }
