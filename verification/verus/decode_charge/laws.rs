// What a reader that reserves the charge before it decodes relies on.

use crate::decode_charge::{column_bytes, mask_bytes, saturated, DecodeCharge};
use vstd::prelude::*;

verus! {

/// Numbers take eight bytes a row, cells four a row and their data, and flags one bit a row. Each fits, and so does the
/// decompressed payload beside it.
pub proof fn a_decoded_column_is_covered(name: nat, rows: nat, raw: nat, data: nat, masked: bool, packed: bool)
    requires data <= raw,
    ensures ({
        let beside = name + (if masked { mask_bytes(rows) } else { 0 }) + (if packed { raw } else { 0 });
        let charged = column_bytes(name, rows, raw, masked, packed);
        &&& charged >= beside + rows * 8
        &&& charged >= beside + (rows + 1) * 4 + data
        &&& charged >= beside + mask_bytes(rows)
    }),
{
}

/// A budget that grants the charge has room for every column in it.
fn a_charge_covers_each_of_its_columns(rows: u32, first: u32, second: u32) -> (out: u64)
    ensures out == saturated(rows as nat * 8 + column_bytes(1, rows as nat, first as nat, false, true)
        + column_bytes(1, rows as nat, second as nat, true, false)),
{
    let block = DecodeCharge::of(rows);
    assert(block.stands_for(rows as nat * 8));
    let one = block.column(1, rows, first, false, true);
    assert(one.stands_for(rows as nat * 8 + column_bytes(1, rows as nat, first as nat, false, true)));
    one.column(1, rows, second, true, false).bytes()
}

}
