//! Which entries of the process environment a process reads.
//!
//! `verification/verus/w28_c18_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The text of a name or a value, where it is UTF-8.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match read { Ok(text) => Some(text), Err(_) => None }))]
pub(crate) fn text<T, E>(read: Result<T, E>) -> Option<T> {
    match read {
        Ok(text) => Some(text),
        Err(_) => None,
    }
}

/// The entry whose name and value are both text. One that is not hides the other as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match (name, value) {
    (Ok(name), Ok(value)) => Some((name, value)),
    _ => None,
}))]
pub(crate) fn entry<T, E>(name: Result<T, E>, value: Result<T, E>) -> Option<(T, T)> {
    match (text(name), text(value)) {
        (Some(name), Some(value)) => Some((name, value)),
        (Some(_), None) | (None, Some(_)) | (None, None) => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_entry_needs_its_name_and_its_value() {
        assert_eq!(entry::<_, ()>(Ok("name"), Ok("value")), Some(("name", "value")));
        assert_eq!(entry(Ok("name"), Err(())), None);
        assert_eq!(entry(Err(()), Ok("value")), None);
    }
}
