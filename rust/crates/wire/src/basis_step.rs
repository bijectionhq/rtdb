//! Time bounds and protobuf integer and length calculations for basis tokens.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The seconds of Java's `Instant`.
pub open spec fn held(seconds: int) -> bool {
    -31_557_014_167_219_200 <= seconds <= 31_556_889_864_403_199
}

}

/// Whether a time basis holds an instant of this second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held(seconds as int)))]
pub(super) fn is_supported(seconds: i64) -> bool {
    -31_557_014_167_219_200 <= seconds && seconds <= 31_556_889_864_403_199
}

/// The nanoseconds within a second, as the wire holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nanos < 1_000_000_000,
    ensures out == nanos,
))]
pub(super) fn written_nanos(nanos: u32) -> i32 {
    nanos as i32
}

/// The nanoseconds that the wire holds, or none where they are below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(read) ==> read == nanos,
    out is None <==> nanos < 0,
))]
pub(super) fn read_nanos(nanos: i32) -> Option<u32> {
    if nanos >= 0 { Some(nanos as u32) } else { None }
}

/// Protobuf int64 uses the full two's-complement word for a negative identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    id >= 0 ==> out as int == id as int,
    id < 0 ==> out as int == id as int + 0x1_0000_0000_0000_0000,
))]
pub(super) fn id_word(id: i64) -> u64 {
    if id < 0 { (id as i128 + 0x1_0000_0000_0000_0000) as u64 } else { id as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == bytes as int))]
pub(super) fn length_word(bytes: usize) -> u64 {
    bytes as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires packed as int + width as int <= usize::MAX,
    ensures out as int == packed as int + width as int,
))]
pub(super) fn append_width(packed: usize, width: usize) -> usize {
    packed + width
}

/// A length-delimited field includes both the key and the payload length prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key as int + prefix as int + payload as int <= usize::MAX,
    ensures out as int == payload as int + prefix as int + key as int,
))]
pub(super) fn framed_len(key: usize, prefix: usize, payload: usize) -> usize {
    key + prefix + payload
}
