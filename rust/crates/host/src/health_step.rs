//! What a health listener starts with, admits and answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The statuses that HTTP can carry.
pub(super) open spec fn carried(status: u16) -> bool { 100 <= status <= 999 }

}

/// The bytes that `connections` probes may hold at a time. A product past `usize::MAX` stays there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        connections * each <= usize::MAX ==> out == connections * each,
        connections * each > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn budget_bytes(connections: usize, each: usize) -> usize {
    match connections.checked_mul(each) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

/// Any free port of the loopback address, so that no other host reaches a listener that was given no address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@[0] == 127, out.0@[1] == 0, out.0@[2] == 0, out.0@[3] == 1, out.1 == 0,
))]
pub(super) fn default_address() -> ([u8; 4], u16) {
    ([127, 0, 0, 1], 0)
}

/// The connections, and the seconds for a header and for a drain, of a listener that was given none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 64, out.1 == 30, out.2 == 5))]
pub(super) fn default_limits() -> (usize, u64, u64) {
    (64, 30, 5)
}

/// A listener needs room for a connection and time to read its header.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (connections > 0 && !no_header_time)))]
pub(super) fn admits_config(connections: usize, no_header_time: bool) -> bool {
    connections > 0 && !no_header_time
}

/// The part of a connection's reservation that its read buffer may take.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reserved / 4, out <= reserved))]
pub(super) fn read_buffer_bytes(reserved: usize) -> usize {
    reserved / 4
}

/// How many headers a read buffer is meant for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == buffer / 256, out <= buffer))]
pub(super) fn header_count(buffer: usize) -> usize {
    buffer / 256
}

/// The status of a probe that is no read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures reads ==> out is None, !reads ==> out == Some(405u16)))]
pub(super) fn method_refusal(reads: bool) -> Option<u16> {
    if reads { None } else { Some(405) }
}

/// The status as it is sent. One that HTTP cannot carry becomes an error of the server.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures carried(out), carried(status) ==> out == status, !carried(status) ==> out == 500,
))]
pub(super) fn sent_status(status: u16) -> u16 {
    if 100 <= status && status <= 999 { status } else { 500 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reservation_covers_its_buffer_and_a_budget_never_wraps() {
        assert_eq!((read_buffer_bytes(64 * 1024), header_count(16 * 1024)), (16 * 1024, 64));
        assert_eq!((budget_bytes(64, 1024), budget_bytes(usize::MAX, 2)), (64 * 1024, usize::MAX));
        assert!(admits_config(1, false) && !admits_config(0, false) && !admits_config(1, true));
    }

    #[test]
    fn only_a_status_that_http_carries_is_sent_as_it_is() {
        assert_eq!((sent_status(99), sent_status(100), sent_status(999), sent_status(1000)), (500, 100, 999, 500));
        assert_eq!((method_refusal(true), method_refusal(false)), (None, Some(405)));
    }
}
