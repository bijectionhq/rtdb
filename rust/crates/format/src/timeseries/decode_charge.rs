//! The memory that decoding a time series block takes, known from its declared lengths before any column is decompressed.
//!
//! The decompressed payloads and the decoded columns are counted together, so a reader reserves this many bytes first and
//! a refusal comes from its own budget. A sum past `u64` stays at `u64::MAX`, which no budget grants.
//! `verification/verus/decode_charge` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub struct DecodeCharge {
    bytes: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn saturated(total: nat) -> u64 { if total <= u64::MAX { total as u64 } else { u64::MAX } }

/// One bit for each row, in whole words.
pub open spec fn mask_bytes(rows: nat) -> nat { (rows + 63) / 64 * 8 }

/// A column's name, its validity, its decoded cells, and its payload once more where that is decompressed first.
pub open spec fn column_bytes(name: nat, rows: nat, raw: nat, masked: bool, packed: bool) -> nat {
    name + (if masked { mask_bytes(rows) } else { 0 }) + (rows + 1) * 8 + raw + (if packed { raw } else { 0 })
}

impl DecodeCharge {
    /// This charge was computed for exactly `total` bytes.
    pub closed spec fn stands_for(self, total: nat) -> bool { self.bytes == saturated(total) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecodeCharge {
    /// The timestamps of `rows` rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands_for(rows as nat * 8)))]
    pub fn of(rows: u32) -> DecodeCharge { DecodeCharge { bytes: rows as u64 * 8 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|total: nat| #[trigger] self.stands_for(total) ==> out.stands_for(total + more as nat),
    ))]
    pub fn plus(self, more: u64) -> DecodeCharge { DecodeCharge { bytes: self.bytes.saturating_add(more) } }

    /// One column of `raw` payload bytes before compression.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|total: nat| #[trigger] self.stands_for(total)
            ==> out.stands_for(total + column_bytes(name as nat, rows as nat, raw as nat, masked, packed)),
    ))]
    pub fn column(self, name: u16, rows: u32, raw: u32, masked: bool, packed: bool) -> DecodeCharge {
        let mask = if masked { (rows as u64 + 63) / 64 * 8 } else { 0 };
        let scratch = if packed { raw as u64 } else { 0 };
        self.plus(name as u64 + mask + (rows as u64 + 1) * 8 + raw as u64 + scratch)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|total: nat| #[trigger] self.stands_for(total) ==> out == saturated(total),
    ))]
    pub fn bytes(self) -> u64 { self.bytes }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::DecodeCharge;

    #[test]
    fn a_charge_counts_every_buffer_and_saturates() {
        assert_eq!(DecodeCharge::of(65).bytes(), 520);
        assert_eq!(DecodeCharge::of(0).column(5, 65, 100, true, true).bytes(), 5 + 16 + 66 * 8 + 100 + 100);
        assert_eq!(DecodeCharge::of(0).column(5, 65, 100, false, false).bytes(), 5 + 66 * 8 + 100);
        assert_eq!(DecodeCharge::of(1).plus(u64::MAX).column(1, 1, 1, false, false).bytes(), u64::MAX);
    }
}
