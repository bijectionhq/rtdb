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
    /// It is a list with another number of entries than its sender counted.
    Count,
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

/// What a sender says beside a list whose loss would leave a duty undone or give a right: how many entries it has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == list@.len()))]
pub fn counted<T>(list: &[T]) -> u64 { list.len() as u64 }

/// The list that its sender counted, an empty one as well. prost reads a list that was lost as an empty one, so a list
/// without its count is refused, and so is one with another number of entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> count is Some && count->0 == list@.len(),
    out matches Ok(whole) ==> whole == list,
    out matches Err(refused) ==> refused.field == field && refused.lack == (if count is None { Lack::Missing } else { Lack::Count }),
))]
pub fn whole<T>(field: &'static str, count: Option<u64>, list: Vec<T>) -> Result<Vec<T>, Refused> {
    match count {
        None => Err(Refused { field, lack: Lack::Missing }),
        Some(count) if count == list.len() as u64 => Ok(list),
        Some(_) => Err(Refused { field, lack: Lack::Count }),
    }
}

/// Whether a caller's request holds as many entries as the caller states. Zero stands for none, so a caller without any
/// states nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> stated == held,
    out matches Err(refused) ==> refused == (Refused { field, lack: Lack::Count }),
))]
pub fn agrees(field: &'static str, stated: u64, held: u64) -> Result<(), Refused> {
    if stated == held { Ok(()) } else { Err(Refused { field, lack: Lack::Count }) }
}

/// What a refusal says after the name of its field. No two lacks have the same words.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    lack is Missing <==> out@ == "is missing"@,
    lack is Length <==> out@ == "has a wrong length"@,
    lack is Another <==> out@ == "names another one than the request"@,
    lack is Zero <==> out@ == "is zero"@,
    lack is Count <==> out@ == "has another number of entries than its sender counted"@,
))]
pub fn words(lack: Lack) -> &'static str {
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_strlit("is missing");
        reveal_strlit("has a wrong length");
        reveal_strlit("names another one than the request");
        reveal_strlit("is zero");
        reveal_strlit("has another number of entries than its sender counted");
    }
    match lack {
        Lack::Missing => "is missing",
        Lack::Length => "has a wrong length",
        Lack::Another => "names another one than the request",
        Lack::Zero => "is zero",
        Lack::Count => "has another number of entries than its sender counted",
    }
}
