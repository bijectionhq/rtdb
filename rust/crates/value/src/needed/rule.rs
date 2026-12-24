//! The one place that refuses a field of a message or of a stored record for what it lacks.
//!
//! A field that matters has presence, so that zero is said and never assumed.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::record_field::fixed;

/// What is wrong with a field.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Lack {
    /// The sender left it out.
    Missing,
    /// It has not as many bytes as it needs.
    Length,
    /// It names another thing than the request that carries it.
    Another,
    /// It is zero where no zero stands for anything.
    Zero,
}

/// A field that no reader may guess at.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Refused {
    pub field: &'static str,
    pub lack: Lack,
}

/// The value that the sender gave, zero as well. A field that was left out is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    told matches Some(value) ==> out == Ok::<T, Refused>(value),
    told is None ==> out == Err::<T, Refused>(Refused { field, lack: Lack::Missing }),
))]
pub fn present<T>(field: &'static str, told: Option<T>) -> Result<T, Refused> {
    match told {
        Some(value) => Ok(value),
        None => Err(Refused { field, lack: Lack::Missing }),
    }
}

/// Exactly `N` bytes. An empty field is one that was left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> bytes@.len() == N,
    out matches Ok(value) ==> value@ == bytes@,
    out matches Err(refused) ==> refused.field == field && (refused.lack is Missing <==> bytes@.len() == 0),
))]
pub fn exact<const N: usize>(field: &'static str, bytes: &[u8]) -> Result<[u8; N], Refused> {
    match fixed(bytes) {
        Some(value) => Ok(value),
        None => Err(Refused { field, lack: if bytes.is_empty() { Lack::Missing } else { Lack::Length } }),
    }
}
