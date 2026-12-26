//! Which wrapper a tagged diagnostic value has, and how the plain projection and the type text show it.
//!
//! `verification/verus/w29_c20_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The wrappers that the projection knows.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Wrapper {
    Keyword,
    Symbol,
    Set,
    VectorType,
    Map,
}

/// A wrapped value with its representation: a text `T`, any value `V`, or a list `L`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Wrapped<T, V, L> {
    Keyword(T),
    Symbol(T),
    Set(V),
    VectorType(V),
    Map(L),
}

/// What the plain projection writes for a value.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Shown<T, V, L> {
    Text(T),
    /// The value inside the wrapper, one level deeper.
    Inner(V),
    Type(V),
    Entries(L),
    /// The value itself. Its wrapper is unknown, damaged, or none.
    Itself,
}

/// What stands in the text of a type.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TypeToken<T, L> {
    Text(T),
    Integer(i64),
    Boolean(bool),
    Items(L),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The wrapper whose representation has the right shape. A set and a type are judged further when they are read.
pub(crate) open spec fn held<T, V, L>(wrapper: Wrapper, text: Option<T>, list: Option<L>, value: V) -> Option<Wrapped<T, V, L>> {
    match wrapper {
        Wrapper::Keyword => if text is Some { Some(Wrapped::Keyword(text->0)) } else { None },
        Wrapper::Symbol => if text is Some { Some(Wrapped::Symbol(text->0)) } else { None },
        Wrapper::Map => if list is Some { Some(Wrapped::Map(list->0)) } else { None },
        Wrapper::Set => Some(Wrapped::Set(value)),
        Wrapper::VectorType => Some(Wrapped::VectorType(value)),
    }
}

/// The text of a keyword or a symbol. No other wrapper is a name.
pub(crate) open spec fn name<T, V, L>(wrapped: Option<Wrapped<T, V, L>>) -> Option<T> {
    match wrapped {
        Some(Wrapped::Keyword(text)) => Some(text),
        Some(Wrapped::Symbol(text)) => Some(text),
        _ => None,
    }
}

}

/// The wrapper that a tag names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> set || vector_type,
        set ==> out == Some(Wrapper::Set),
        !set && vector_type ==> out == Some(Wrapper::VectorType),
))]
pub(crate) fn tagged_as(set: bool, vector_type: bool) -> Option<Wrapper> {
    if set { Some(Wrapper::Set) } else if vector_type { Some(Wrapper::VectorType) } else { None }
}

/// The wrapper that a type marker names. Only the marker of a tagged value looks at the tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        keyword ==> out == Some(Wrapper::Keyword),
        !keyword && symbol ==> out == Some(Wrapper::Symbol),
        !keyword && !symbol && map ==> out == Some(Wrapper::Map),
        !keyword && !symbol && !map ==> out == tag,
))]
pub(crate) fn wrapper_of(keyword: bool, symbol: bool, map: bool, tag: Option<Wrapper>) -> Option<Wrapper> {
    if keyword {
        Some(Wrapper::Keyword)
    } else if symbol {
        Some(Wrapper::Symbol)
    } else if map {
        Some(Wrapper::Map)
    } else {
        tag
    }
}

/// A wrapper with its representation, or nothing where the representation has the wrong shape.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == held(wrapper, text, list, value),
))]
pub(crate) fn wrapped_as<T, V, L>(wrapper: Wrapper, text: Option<T>, list: Option<L>, value: V) -> Option<Wrapped<T, V, L>> {
    match (wrapper, text, list) {
        (Wrapper::Keyword, Some(text), _) => Some(Wrapped::Keyword(text)),
        (Wrapper::Symbol, Some(text), _) => Some(Wrapped::Symbol(text)),
        (Wrapper::Map, _, Some(list)) => Some(Wrapped::Map(list)),
        (Wrapper::Set, _, _) => Some(Wrapped::Set(value)),
        (Wrapper::VectorType, _, _) => Some(Wrapped::VectorType(value)),
        (Wrapper::Keyword, None, _) | (Wrapper::Symbol, None, _) | (Wrapper::Map, _, None) => None,
    }
}

/// The text of a map key: the name that it wraps, else its own text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if name(wrapped) is Some { name(wrapped) } else { text },
))]
pub(crate) fn key_text<T, V, L>(wrapped: Option<Wrapped<T, V, L>>, text: Option<T>) -> Option<T> {
    match wrapped {
        Some(Wrapped::Keyword(name)) => Some(name),
        Some(Wrapped::Symbol(name)) => Some(name),
        Some(Wrapped::Set(_)) | Some(Wrapped::VectorType(_)) | Some(Wrapped::Map(_)) | None => text,
    }
}

/// What the projection writes. A name loses its marker, and a value without a sound wrapper stays as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Itself <==> wrapped is None,
        name(wrapped) matches Some(text) ==> out == Shown::<T, V, L>::Text(text),
        wrapped matches Some(Wrapped::Set(value)) ==> out == Shown::<T, V, L>::Inner(value),
        wrapped matches Some(Wrapped::VectorType(form)) ==> out == Shown::<T, V, L>::Type(form),
        wrapped matches Some(Wrapped::Map(entries)) ==> out == Shown::<T, V, L>::Entries(entries),
))]
pub(crate) fn shown<T, V, L>(wrapped: Option<Wrapped<T, V, L>>) -> Shown<T, V, L> {
    match wrapped {
        Some(Wrapped::Keyword(text)) => Shown::Text(text),
        Some(Wrapped::Symbol(text)) => Shown::Text(text),
        Some(Wrapped::Set(value)) => Shown::Inner(value),
        Some(Wrapped::VectorType(form)) => Shown::Type(form),
        Some(Wrapped::Map(entries)) => Shown::Entries(entries),
        None => Shown::Itself,
    }
}

/// What a type says at a value without a wrapper. A number that is no whole one of 64 bits, a null and an object say nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> text is None && integer is None && boolean is None && items is None,
        text matches Some(text) ==> out == Some(TypeToken::<T, L>::Text(text)),
        text is None && integer is Some ==> out == Some(TypeToken::<T, L>::Integer(integer->0)),
        text is None && integer is None && boolean is Some ==> out == Some(TypeToken::<T, L>::Boolean(boolean->0)),
        text is None && integer is None && boolean is None && items is Some ==> out == Some(TypeToken::<T, L>::Items(items->0)),
))]
pub(crate) fn type_token<T, L>(text: Option<T>, integer: Option<i64>, boolean: Option<bool>, items: Option<L>) -> Option<TypeToken<T, L>> {
    match (text, integer, boolean, items) {
        (Some(text), _, _, _) => Some(TypeToken::Text(text)),
        (None, Some(integer), _, _) => Some(TypeToken::Integer(integer)),
        (None, None, Some(boolean), _) => Some(TypeToken::Boolean(boolean)),
        (None, None, None, Some(items)) => Some(TypeToken::Items(items)),
        (None, None, None, None) => None,
    }
}
