//! What a receipt exposes at a cut. Redaction drops the evidence body
//! but cannot make an occupied retry key appear vacant.

#![allow(unexpected_cfgs)]

use rtdb_format::event::Operation;
use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReceiptVersion<T> {
    Body { cells: T, position: u64, system_time: Timestamp },
    /// A family erase closed a unit the receipt depends on. Retention
    /// still runs from the original recording time.
    Redacted { position: u64, system_time: Timestamp },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (op is Put || op is Redacted),
        op matches Operation::Put(cells) ==> out == Some(ReceiptVersion::Body { cells, position, system_time }),
        op is Redacted ==> out == Some(ReceiptVersion::Redacted { position, system_time }),
))]
pub(crate) fn selected_receipt<Body, Units>(
    op: &Operation<Body, Units>, position: u64, system_time: Timestamp,
) -> Option<ReceiptVersion<&Body>> {
    match op {
        Operation::Put(cells) => Some(ReceiptVersion::Body { cells, position, system_time }),
        Operation::Redacted => Some(ReceiptVersion::Redacted { position, system_time }),
        Operation::Delete(_) | Operation::Erase => None,
    }
}
