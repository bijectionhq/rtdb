#[path = "../../../rust/crates/index/src/branches/store/replayed_row.rs"]
mod replayed_row;

use replayed_row::{Row, same_row};
use vstd::prelude::*;

verus! {

fn recovered_receipt_keeps_exact_bytes_and_slot() {
    let key = [0u8, 25u8, 0u8];
    let receipt = [3u8, 0u8, 25u8, 0u8];
    let incarnation = [1u8; 16];
    let present = same_row(
        Row { key: &key, value: Some(&receipt), incarnation, written: 22, system_time: 41 },
        Some(Row { key: &key, value: Some(&receipt), incarnation, written: 22, system_time: 41 }),
    );
    let same_value_different_position = same_row(
        Row { key: &key, value: Some(&receipt), incarnation, written: 22, system_time: 41 },
        Some(Row { key: &key, value: Some(&receipt), incarnation, written: 23, system_time: 41 }),
    );
    assert(present && !same_value_different_position);
}

}

fn main() {}
