//! The two digits contributed by each byte of a database identifier.

use crate::installation_step::ascii;
use vstd::prelude::*;

verus! {

proof fn a_digit_is_lowercase_hex(n: int)
    requires 0 <= n < 16,
    ensures 48 <= ascii(n) <= 57 || 97 <= ascii(n) <= 102,
{
}

proof fn the_two_digits_identify_the_byte(a: u8, b: u8)
    requires
        ascii(a as int / 16) == ascii(b as int / 16),
        ascii(a as int % 16) == ascii(b as int % 16),
    ensures a == b,
{
}

}
