//! What a statement setting says once its value is read: nothing, a value, or that the statement is refused.
//!
//! `verification/verus/w35_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is the clock of a setting that was read as `read`, and whether the statement pins it.
pub(super) open spec fn pins<T>(read: Option<T>, fallback: T, out: (T, bool)) -> bool {
    &&& out.1 <==> read is Some
    &&& out.0 == match read { Some(instant) => instant, None => fallback }
}

/// `out` is the token that a value asks for: no token for a null, its text for a text, and a refusal for every other value.
pub(super) open spec fn asks<T>(null: bool, text: Option<T>, out: Option<Option<T>>) -> bool {
    &&& null ==> out == Some(None::<T>)
    &&& !null ==> (out is Some <==> text is Some)
    &&& !null && text is Some ==> out == Some(text)
}

}

/// Whether a time setting says anything. `literal_null` tells whether a literal is null, and is none for any other form.
/// A null that a parameter brings is said, and is judged when it is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> literal_null == Some(true)))]
pub(super) fn is_stated(literal_null: Option<bool>) -> bool {
    match literal_null {
        Some(null) => !null,
        None => true,
    }
}

/// The clock of a statement, and whether the statement pins it. A setting that reads as null observes the fallback.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures pins(read, fallback, out)))]
pub(super) fn clock_pin<T>(read: Option<T>, fallback: T) -> (T, bool) {
    match read {
        Some(instant) => (instant, true),
        None => (fallback, false),
    }
}

/// The token that a value asks for. No answer refuses the statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures asks(null, text, out)))]
pub(super) fn token_request<T>(null: bool, text: Option<T>) -> Option<Option<T>> {
    match (null, text) {
        (true, _) => Some(None),
        (false, Some(text)) => Some(Some(text)),
        (false, None) => None,
    }
}
