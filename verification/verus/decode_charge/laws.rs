// What a reader that reserves the charge before it decodes relies on.

use crate::decode_charge::{column_bytes, saturated, DecodeCharge};
use vstd::prelude::*;

verus! {

/// One bit for each row, in whole words.
pub open spec fn bit_bytes(rows: nat) -> nat { (rows + 63) / 64 * 8 }

/// Numbers take eight bytes a row, cells four a row and their data, and flags one bit a row. Each fits, and so does the
/// decompressed payload beside it.
pub proof fn a_decoded_column_is_covered(name: nat, rows: nat, raw: nat, data: nat, packed: bool)
    requires data <= raw,
    ensures ({
        let beside = name + (if packed { raw } else { 0 });
        let charged = column_bytes(name, rows, raw, packed);
        &&& charged >= beside + rows * 8
        &&& charged >= beside + (rows + 1) * 4 + data
        &&& charged >= beside + bit_bytes(rows)
    }),
{
}

/// A budget that grants the charge has room for every column in it.
fn a_charge_covers_each_of_its_columns(rows: u32, first: u32, second: u32) -> (out: u64)
    ensures out == saturated(rows as nat * 8 + column_bytes(1, rows as nat, first as nat, true)
        + column_bytes(1, rows as nat, second as nat, false)),
{
    let block = DecodeCharge::of(rows);
    assert(block.stands_for(rows as nat * 8));
    let one = block.column(1, rows, first, true);
    assert(one.stands_for(rows as nat * 8 + column_bytes(1, rows as nat, first as nat, true)));
    one.column(1, rows, second, false).bytes()
}

}
