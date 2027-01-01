//! Conditional witness version advancement and canonical item admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn successor(expected: Option<u64>) -> Option<u64> {
    match expected {
        None => Some(1),
        Some(n) => if n == u64::MAX { None } else { Some((n + 1) as u64) },
    }
}

pub(crate) open spec fn decimal(byte: u8) -> bool {
    48 <= byte <= 57
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == successor(None),
))]
pub(crate) fn initial() -> Option<u64> {
    Some(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires version < u64::MAX,
    ensures out == version + 1,
))]
pub(crate) fn increment(version: u64) -> u64 {
    version + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == successor(expected),
))]
pub(crate) fn next(expected: Option<u64>) -> Option<u64> {
    match expected {
        None => initial(),
        Some(version) => {
            if version == u64::MAX { None } else { Some(increment(version)) }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (attributes == 3 && same_key),
))]
pub(crate) fn shape(attributes: usize, same_key: bool) -> bool {
    attributes == 3 && same_key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> decimal(byte),
))]
pub(crate) fn digit(byte: u8) -> bool {
    byte >= 48 && byte <= 57
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match first { None => false, Some(b) => 49 <= b <= 57 },
))]
pub(crate) fn leading(first: Option<u8>) -> bool {
    match first {
        Some(byte) => digit(byte) && byte != 48,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (digits && (match first { Some(b) => 49 <= b <= 57, None => false })),
))]
pub(crate) fn version_syntax(first: Option<u8>, digits: bool) -> bool {
    leading(first) && digits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field { Some(value) => Ok(value), None => Err(()) },
))]
pub(crate) fn binary<T>(field: Option<T>) -> Result<T, ()> {
    match field {
        Some(value) => Ok(value),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded { Ok(value) => Some(value), Err(_) => None },
))]
pub(crate) fn decoded_field<T, E>(decoded: Result<T, E>) -> Option<T> {
    match decoded {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reply {
        Ok(_) => Ok(true),
        Err((conditional, error)) => if conditional { Ok(false) } else { Err(error) },
    },
))]
pub(crate) fn write_outcome<T, E>(reply: Result<T, (bool, E)>) -> Result<bool, E> {
    match reply {
        Ok(_) => Ok(true),
        Err((true, _)) => Ok(false),
        Err((false, error)) => Err(error),
    }
}
