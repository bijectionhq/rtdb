//! The wire spelling of an AWS account number, including any leading zeroes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn account(bytes: Seq<u8>) -> bool {
    bytes.len() == 12 && (forall|i: int| 0 <= i < bytes.len() ==> 48 <= #[trigger] bytes[i] <= 57)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> account(bytes@)))]
pub(super) fn is_account_number(bytes: &[u8]) -> bool {
    if bytes.len() != 12 {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() == 12,
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> 48 <= #[trigger] bytes@[i] <= 57,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        let byte = bytes[at];
        if byte < b'0' || byte > b'9' {
            return false;
        }
        at += 1;
    }
    true
}
