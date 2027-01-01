//! Which engine settings the table of hosted fields takes, and what is left to check inside them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The shape of a setting, with what it holds.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Shape<M, S, T> {
    Null,
    Scalar,
    Mapping(M),
    Sequence(S),
    Tagged(T),
}

/// What the table says of a setting. `Nothing` is an entry that takes no value.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Rule<F, I, G> {
    Scalar,
    Fields(F),
    Items(I),
    Tags(G),
    Nothing,
}

/// The answer for one setting. The last three keep the values together with the entries that they are checked against.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Check<M, S, T, F, I, G> {
    Accept,
    Refuse,
    Fields(M, F),
    Items(S, I),
    Tag(T, G),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn judged<M, S, T, F, I, G>(value: Shape<M, S, T>, rule: Rule<F, I, G>) -> Check<M, S, T, F, I, G> {
    match (value, rule) {
        (Shape::Tagged(tagged), Rule::Tags(tags)) => Check::Tag(tagged, tags),
        (_, Rule::Tags(_)) => Check::Refuse,
        (Shape::Null, _) => Check::Accept,
        (Shape::Scalar, Rule::Scalar) => Check::Accept,
        (Shape::Mapping(values), Rule::Fields(fields)) => Check::Fields(values, fields),
        (Shape::Sequence(values), Rule::Items(item)) => Check::Items(values, item),
        _ => Check::Refuse,
    }
}
}

/// A setting whose tag selects its fields must have one: an empty value has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judged(value, Rule::<F, I, G>::Tags(tags)),
))]
pub(crate) fn by_tag<M, S, T, F, I, G>(value: Shape<M, S, T>, tags: G) -> Check<M, S, T, F, I, G> {
    match value {
        Shape::Tagged(tagged) => Check::Tag(tagged, tags),
        Shape::Null | Shape::Scalar | Shape::Mapping(_) | Shape::Sequence(_) => Check::Refuse,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judged(value, Rule::<F, I, G>::Scalar),
))]
pub(crate) fn as_scalar<M, S, T, F, I, G>(value: Shape<M, S, T>) -> Check<M, S, T, F, I, G> {
    match value {
        Shape::Null | Shape::Scalar => Check::Accept,
        Shape::Mapping(_) | Shape::Sequence(_) | Shape::Tagged(_) => Check::Refuse,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judged(value, Rule::<F, I, G>::Fields(fields)),
))]
pub(crate) fn as_mapping<M, S, T, F, I, G>(value: Shape<M, S, T>, fields: F) -> Check<M, S, T, F, I, G> {
    match value {
        Shape::Null => Check::Accept,
        Shape::Mapping(values) => Check::Fields(values, fields),
        Shape::Scalar | Shape::Sequence(_) | Shape::Tagged(_) => Check::Refuse,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judged(value, Rule::<F, I, G>::Items(item)),
))]
pub(crate) fn as_sequence<M, S, T, F, I, G>(value: Shape<M, S, T>, item: I) -> Check<M, S, T, F, I, G> {
    match value {
        Shape::Null => Check::Accept,
        Shape::Sequence(values) => Check::Items(values, item),
        Shape::Scalar | Shape::Mapping(_) | Shape::Tagged(_) => Check::Refuse,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judged(value, Rule::<F, I, G>::Nothing),
))]
pub(crate) fn as_absent<M, S, T, F, I, G>(value: Shape<M, S, T>) -> Check<M, S, T, F, I, G> {
    match value {
        Shape::Null => Check::Accept,
        Shape::Scalar | Shape::Mapping(_) | Shape::Sequence(_) | Shape::Tagged(_) => Check::Refuse,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judged(value, rule),
))]
pub(crate) fn check<M, S, T, F, I, G>(value: Shape<M, S, T>, rule: Rule<F, I, G>) -> Check<M, S, T, F, I, G> {
    match rule {
        Rule::Tags(tags) => by_tag(value, tags),
        Rule::Scalar => as_scalar(value),
        Rule::Fields(fields) => as_mapping(value, fields),
        Rule::Items(item) => as_sequence(value, item),
        Rule::Nothing => as_absent(value),
    }
}

/// The entry for a field: its own, else the one for any name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    own is Some ==> out == own,
    own is None ==> out == any,
))]
pub(crate) fn entry<T>(own: Option<T>, any: Option<T>) -> Option<T> {
    match own {
        Some(own) => Some(own),
        None => any,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures tags matches Some(t) ==> out == Rule::Tags(t),
        tags is None && scalar ==> out is Scalar,
        tags is None && !scalar && (fields matches Some(f)) ==> out == Rule::Fields(fields->0),
        tags is None && !scalar && fields is None && item is Some ==> out == Rule::Items(item->0),
        out is Nothing <==> tags is None && !scalar && fields is None && item is None,
))]
pub(crate) fn table_rule<F, I, G>(tags: Option<G>, scalar: bool, fields: Option<F>, item: Option<I>) -> Rule<F, I, G> {
    if let Some(t) = tags { return Rule::Tags(t); }
    if scalar { return Rule::Scalar; }
    if let Some(f) = fields { return Rule::Fields(f); }
    match item { Some(i) => Rule::Items(i), None => Rule::Nothing }
}
