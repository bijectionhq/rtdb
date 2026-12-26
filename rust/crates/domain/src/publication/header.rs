//! Fields that precede each part name in a staged manifest.

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Scope {
    Home([u8; 1]),
    Cell([u8; 1], [u8; 8], [u8; 8]),
}

/// A cell supplies both inclusive endpoints, even when they coincide.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.1@ == big_endian::bytes(length as u64),
        big_endian::value(out.1@) == length,
        match out.0 {
            Scope::Home(tag) => tag@[0] == 254 && endpoints is None,
            Scope::Cell(tag, start, last) => {
                &&& tag@[0] == 255
                &&& endpoints == Some((big_endian::value(start@), big_endian::value(last@)))
                &&& endpoints matches Some((a, b)) ==> start@ == big_endian::bytes(a) && last@ == big_endian::bytes(b)
            },
        },
))]
pub(super) fn frame(endpoints: Option<(u64, u64)>, length: usize) -> (Scope, [u8; 8]) {
    let scope = match endpoints {
        None => Scope::Home([0xfe]),
        Some((start, last)) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                big_endian::value_bytes(start);
                big_endian::value_bytes(last);
            }
            Scope::Cell([0xff], big_endian::encode(start), big_endian::encode(last))
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! { big_endian::value_bytes(length as u64); }
    (scope, big_endian::encode(length as u64))
}
