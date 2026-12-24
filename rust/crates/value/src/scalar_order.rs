//! The order within each scalar family of the sort and predicate order.
//!
//! `OrderKey::walk` orders two keys of one family through these decisions: integers of every width, references,
//! days and the nanosecond lengths of time by their value (`integers`), booleans with false first (`bools`), and
//! pairs such as an instant's seconds and nanoseconds lexicographically (`then`). Text, keywords, binary values and
//! UUIDs order by their bytes through the verified byte order (`crate::lex::compare`, whose contract
//! `crate::lex_native::compare` carries for the vectorized comparison).
//!
//! Binary64 has one total order (spec `read.allium`, `sql.allium`), the key relation (`floats`): the order of the order
//! words (`crate::float_bits::key`), negative zero before positive zero and every NaN one greatest value. Typed
//! predicates, keys, groups, orders and extrema use it. SQL uses it over numeric values
//! (`crate::float_bits::numeric`), where the zeros tie. Wherever SQL orders two values strictly, the key relation orders
//! them the same way, and a key tie is a SQL tie (`numeric_coarsens_key`). Lean `Relational.keyRelation`, `sqlRelation` and
//! `numeric_coarsens_key` state the same over an abstract binary64, and `RTDB.Query.Binary64` instantiates them on the
//! bits: `keyRelation_decode` is `floats`, `sqlRelation_decode` is `floats` over numeric values, and `numeric_adjacent`
//! discharges the law's premise (link area `float_bits`).
//!
//! An integer meets a binary64 value exactly (`int_float`): a NaN is above every integer, the infinities beyond every
//! integer, and a finite value compares by its exact value, `float_bits::scaled_of` over `2^1074`, so an integer is
//! never rounded through binary64 (above `2^53`, `2^53 + 1` would round to the double `2^53` and tie with it). Every
//! mixed integer and double comparison (`OrderKey`, series buckets, the reduction order) decides through it. Lean
//! `RTDB.Query.Binary64.intFloat` states the same over the decoded bits (`intFloat_decode`, `intFloat_eq_iff`,
//! `exact_above_2_53`), and link area `scalar_order` proves the spec equal to it.
//!
//! Lean `RTDB.Query.Relational` states these orders (`byValue`, `boolOrder`, `Ordering.then`) and proves each
//! reflexive and antisymmetric (`byValue_refl`, `byValue_swap`, `then_refl`, `then_swap`, and for bytes
//! `contracted_refl`, `contracted_swap` from the byte order's contract). Those are the premises under which SQL
//! equality is the order's for that family (`compared_eq_refl`, `compared_eq_symm`). Verus area `scalar_order`
//! proves the code against the specs, and link area `scalar_order` proves the specs equal to the Lean orders.

#![allow(unexpected_cfgs)]

use crate::float_bits;
use crate::truth::Order;
#[cfg(verus_keep_ghost)]
pub use crate::float_bits::scale_pow2;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_multiples_basic, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::power2::pow2;
#[cfg(verus_keep_ghost)]
use vstd::bits::{lemma_u128_shl_is_mul, lemma_u64_shl_is_mul, lemma_u64_shr_is_div};

/// The one number a hash reads for a binary64 value ([`numeral`]).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Numeral {
    Integer(i64),
    /// The numeric form of a value that no `i64` equals: one zero and one NaN.
    Double(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

// Unqualified, so the link emitter reads `int_float_order` (link area `float_bits`).
use crate::float_bits::{magnitude_of, not_number, scale, scaled_of};

// lean-link: scalar_order = RTDB.Query.Relational.byValue
// lean-link: float_bits
pub open spec fn int_order(left: int, right: int) -> Order {
    if left < right {
        Order::Less
    } else if right < left {
        Order::Greater
    } else {
        Order::Equal
    }
}

// lean-link: scalar_order = RTDB.Query.Relational.boolOrder
pub open spec fn bool_order(left: bool, right: bool) -> Order {
    int_order(if left { 1 } else { 0 }, if right { 1 } else { 0 })
}

// lean-link: scalar_order = Ordering.then
pub open spec fn then_order(first: Order, second: Order) -> Order {
    match first {
        Order::Equal => second,
        _ => first,
    }
}

/// The key relation of two binary64 values: the order of their order words.
pub open spec fn key_order(left: u64, right: u64) -> Order {
    int_order(float_bits::key_of(left) as int, float_bits::key_of(right) as int)
}

/// The order of an integer and a binary64 value, exact at every magnitude: a NaN above every integer, an infinity
/// beyond every integer, and a finite value by its exact value (`n * 2^1074` against `float_bits::scaled_of`).
/// Lean `RTDB.Query.Binary64.intFloat`.
// lean-link: float_bits = RTDB.Query.Binary64.intFloat
pub open spec fn int_float_order(n: int, bits: u64) -> Order {
    if not_number(bits) {
        Order::Less
    } else if magnitude_of(bits) == 9218868437227405312 {
        if bits < 9223372036854775808 { Order::Less } else { Order::Greater }
    } else {
        int_order(n * scale(1074), scaled_of(bits))
    }
}

/// The order seen from the other side.
pub open spec fn reverse_order(order: Order) -> Order {
    match order {
        Order::Less => Order::Greater,
        Order::Equal => Order::Equal,
        Order::Greater => Order::Less,
    }
}

pub proof fn scale_positive(k: nat)
    ensures
        float_bits::scale(k) >= 1,
    decreases k,
{
    if k > 0 {
        scale_positive((k - 1) as nat);
    }
}

pub proof fn scale_adds(a: nat, b: nat)
    ensures
        float_bits::scale(a + b) == float_bits::scale(a) * float_bits::scale(b),
    decreases a,
{
    if a > 0 {
        scale_adds((a - 1) as nat, b);
        let (rest, other) = (float_bits::scale((a - 1) as nat), float_bits::scale(b));
        assert(((a - 1) as nat) + b == ((a + b - 1) as nat));
        assert(float_bits::scale(a + b) == 2 * float_bits::scale((a + b - 1) as nat));
        assert(float_bits::scale(a) == 2 * rest);
        assert(2 * (rest * other) == (2 * rest) * other) by (nonlinear_arith);
    } else {
        assert(a + b == b);
        assert(float_bits::scale(0) == 1);
        assert(1nat * float_bits::scale(b) == float_bits::scale(b)) by (nonlinear_arith);
    }
}

pub proof fn scale_grows(a: nat, b: nat)
    requires
        a <= b,
    ensures
        float_bits::scale(a) <= float_bits::scale(b),
{
    scale_adds(a, (b - a) as nat);
    scale_positive(a);
    scale_positive((b - a) as nat);
    assert(a + ((b - a) as nat) == b);
    let (low, factor) = (float_bits::scale(a), float_bits::scale((b - a) as nat));
    assert(low <= low * factor) by (nonlinear_arith)
        requires
            low >= 1,
            factor >= 1,
    ;
}

/// Multiplying both sides by one positive factor changes no order.
pub proof fn order_scaled(a: int, b: int, c: int)
    requires
        c > 0,
    ensures
        int_order(a * c, b * c) == int_order(a, b),
{
    assert(a < b ==> a * c < b * c) by (nonlinear_arith)
        requires
            c > 0,
    ;
    assert(b < a ==> b * c < a * c) by (nonlinear_arith)
        requires
            c > 0,
    ;
}

/// Negating both sides reverses the order.
pub proof fn order_negated(a: int, b: int)
    ensures
        int_order(-a, -b) == reverse_order(int_order(a, b)),
{
}

/// The law relating SQL's order to the key relation: a strict SQL decision is the key relation's, and two values that
/// tie as keys tie in SQL.
pub proof fn numeric_coarsens_key(left: u64, right: u64)
    ensures
        key_order(float_bits::numeric_of(left), float_bits::numeric_of(right)) != Order::Equal
            ==> key_order(left, right) == key_order(float_bits::numeric_of(left), float_bits::numeric_of(right)),
        key_order(left, right) == Order::Equal
            ==> key_order(float_bits::numeric_of(left), float_bits::numeric_of(right)) == Order::Equal,
{
    float_bits::numeric_key(left);
    float_bits::numeric_key(right);
}

}

/// The order of two integers by value. Every integer family widens to `i128` without loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == int_order(left as int, right as int),
))]
pub fn integers(left: i128, right: i128) -> Order {
    if left < right {
        Order::Less
    } else if left > right {
        Order::Greater
    } else {
        Order::Equal
    }
}

/// The order of two booleans: false before true.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bool_order(left, right),
))]
pub fn bools(left: bool, right: bool) -> Order {
    if !left && right {
        Order::Less
    } else if left && !right {
        Order::Greater
    } else {
        Order::Equal
    }
}

/// A lexicographic pair: the first order unless it ties, then the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == then_order(first, second),
))]
pub fn then(first: Order, second: Order) -> Order {
    match first {
        Order::Equal => second,
        Order::Less => Order::Less,
        Order::Greater => Order::Greater,
    }
}

/// The key relation of two binary64 values, given as bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == key_order(left, right),
))]
pub fn floats(left: u64, right: u64) -> Order {
    integers(float_bits::key(left) as i128, float_bits::key(right) as i128)
}

/// The order seen from the other side: `Less` and `Greater` exchange.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reverse_order(order),
))]
pub fn reversed(order: Order) -> Order {
    match order {
        Order::Less => Order::Greater,
        Order::Equal => Order::Equal,
        Order::Greater => Order::Less,
    }
}

/// The order of an integer and a binary64 value given as bits, exact at every magnitude. A NaN is above every
/// integer and an infinity beyond every integer. A finite value is `±significand * 2^(place - 1074)`; the integer is
/// compared with that exact value and never rounded through binary64, so `2^53 + 1` is above the double `2^53`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == int_float_order(integer as int, bits),
))]
pub fn int_float(integer: i128, bits: u64) -> Order {
    #[cfg(verus_keep_ghost)]
    proof! { float_bits::arithmetic(bits); };
    if float_bits::is_nan(bits) {
        return Order::Less;
    }
    let negative = bits >= 0x8000_0000_0000_0000;
    let magnitude = if negative { bits - 0x8000_0000_0000_0000 } else { bits };
    #[cfg(verus_keep_ghost)]
    proof! { assert(magnitude as nat == float_bits::magnitude_of(bits)); };
    if magnitude == 0x7ff0_0000_0000_0000 {
        return if negative { Order::Greater } else { Order::Less };
    }
    let field = magnitude / 0x0010_0000_0000_0000;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_fundamental_div_mod(magnitude as int, 0x0010_0000_0000_0000);
        lemma_mod_pos_bound(magnitude as int, 0x0010_0000_0000_0000);
        assert(field * 0x0010_0000_0000_0000 <= magnitude < field * 0x0010_0000_0000_0000 + 0x0010_0000_0000_0000);
        assert(magnitude < 0x7ff0_0000_0000_0000);
        assert(field <= 2046);
    };
    let fraction = magnitude - field * 0x0010_0000_0000_0000;
    let significand = if field == 0 { fraction } else { fraction + 0x0010_0000_0000_0000 };
    let place = if field == 0 { 0 } else { field - 1 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(field as nat == float_bits::field_of(bits));
        assert(fraction as nat == float_bits::fraction_of(bits));
        assert(significand as nat == float_bits::significand_of(bits));
        assert(place as nat == float_bits::place_of(bits));
        scale_positive(1074);
        scale_positive(place as nat);
    };
    if significand == 0 {
        // A zero of either sign: the integer's sign decides.
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(float_bits::significand_of(bits) == 0);
            assert(0nat * float_bits::scale(float_bits::place_of(bits)) == 0) by (nonlinear_arith);
            assert(float_bits::scaled_of(bits) == 0);
            order_scaled(integer as int, 0, float_bits::scale(1074) as int);
        };
        return integers(integer, 0);
    }
    let below = integer < 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (whole, part) = (float_bits::scale(1074) as int, float_bits::scale(place as nat) as int);
        assert(significand as int * part > 0) by (nonlinear_arith)
            requires
                significand > 0,
                part >= 1,
        ;
        assert(below ==> integer as int * whole < 0) by (nonlinear_arith)
            requires
                below == (integer < 0),
                whole >= 1,
        ;
        assert(!below ==> integer as int * whole >= 0) by (nonlinear_arith)
            requires
                below == (integer < 0),
                whole >= 1,
        ;
    };
    if below != negative {
        // Opposite signs, and the value is not zero.
        return if below { Order::Less } else { Order::Greater };
    }
    let size: u128 = if below { (-(integer + 1)) as u128 + 1 } else { integer as u128 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(size as int == if below { -(integer as int) } else { integer as int });
    };
    let order = magnitudes(size, significand, place);
    #[cfg(verus_keep_ghost)]
    proof! {
        let whole = float_bits::scale(1074) as int;
        let scaled_size = size as int * whole;
        let exact = significand as int * float_bits::scale(place as nat) as int;
        if negative {
            assert(integer as int * whole == -scaled_size) by (nonlinear_arith)
                requires
                    integer as int == -(size as int),
                    scaled_size == size as int * whole,
            ;
            assert(float_bits::scaled_of(bits) == -exact);
            order_negated(scaled_size, exact);
        } else {
            assert(integer as int * whole == scaled_size);
            assert(float_bits::scaled_of(bits) == exact);
        }
    };
    if negative { reversed(order) } else { order }
}

/// The order of two sizes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == int_order(left as int, right as int),
))]
fn sizes(left: u128, right: u128) -> Order {
    if left < right {
        Order::Less
    } else if left > right {
        Order::Greater
    } else {
        Order::Equal
    }
}

/// The order of `size * 2^1074` and `significand * 2^place`: an integer's size against a finite nonzero value's.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        0 < significand < 9007199254740992,
        place <= 2045,
        place > 0 ==> significand >= 4503599627370496,
        size <= 170141183460469231731687303715884105728,
    ensures
        out == int_order(
            size as int * float_bits::scale(1074),
            significand as int * float_bits::scale(place as nat),
        ),
))]
fn magnitudes(size: u128, significand: u64, place: u64) -> Order {
    if place >= 1074 {
        // The value is the integer `significand * 2^shift`.
        let shift = place - 1074;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (whole, factor) = (float_bits::scale(1074) as int, float_bits::scale(shift as nat) as int);
            scale_adds(1074, shift as nat);
            assert(1074 + (shift as nat) == place as nat);
            scale_positive(1074);
            let value = significand as int * factor;
            assert(significand as int * float_bits::scale(place as nat) == value * whole) by (nonlinear_arith)
                requires
                    float_bits::scale(place as nat) == whole * factor,
                    value == significand as int * factor,
            ;
            order_scaled(size as int, value, whole);
        };
        if shift > 75 {
            // A normal significand is at least 2^52 and 2^shift at least 2^76: the value is at least 2^128, above
            // every size.
            #[cfg(verus_keep_ghost)]
            proof! {
                let factor = float_bits::scale(shift as nat) as int;
                scale_grows(76, shift as nat);
                assert(float_bits::scale(76) == 75557863725914323419136) by (compute_only);
                assert(significand as int * factor >= 340282366920938463463374607431768211456) by (nonlinear_arith)
                    requires
                        significand >= 4503599627370496,
                        factor >= 75557863725914323419136,
                ;
            };
            return Order::Less;
        }
        let wide = significand as u128;
        let by = shift as u128;
        #[cfg(verus_keep_ghost)]
        proof! {
            let factor = float_bits::scale(shift as nat) as int;
            scale_grows(shift as nat, 75);
            assert(float_bits::scale(75) == 37778931862957161709568) by (compute_only);
            float_bits::scale_pow2(shift as nat);
            assert(wide as int * factor <= u128::MAX) by (nonlinear_arith)
                requires
                    wide < 9007199254740992,
                    0 <= factor <= 37778931862957161709568,
            ;
            lemma_u128_shl_is_mul(wide, by);
        };
        let value = wide << by;
        sizes(size, value)
    } else {
        // The value is `significand / 2^shift`.
        let shift = 1074 - place;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (part, factor) = (float_bits::scale(place as nat) as int, float_bits::scale(shift as nat) as int);
            scale_adds(place as nat, shift as nat);
            assert((place as nat) + (shift as nat) == 1074);
            scale_positive(place as nat);
            let lifted = size as int * factor;
            assert(size as int * float_bits::scale(1074) == lifted * part) by (nonlinear_arith)
                requires
                    float_bits::scale(1074) == part * factor,
                    lifted == size as int * factor,
            ;
            order_scaled(lifted, significand as int, part);
        };
        if shift >= 53 {
            // significand < 2^53 <= 2^shift: the value lies strictly between zero and one.
            #[cfg(verus_keep_ghost)]
            proof! {
                let factor = float_bits::scale(shift as nat) as int;
                scale_grows(53, shift as nat);
                assert(float_bits::scale(53) == 9007199254740992) by (compute_only);
                assert(size == 0 ==> size as int * factor == 0);
                assert(size >= 1 ==> size as int * factor >= factor) by (nonlinear_arith)
                    requires
                        factor >= 0,
                ;
            };
            return if size == 0 { Order::Less } else { Order::Greater };
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            float_bits::scale_pow2(shift as nat);
            lemma_u64_shr_is_div(significand, shift);
        };
        let whole = significand >> shift;
        #[cfg(verus_keep_ghost)]
        proof! {
            let factor = float_bits::scale(shift as nat) as int;
            scale_positive(shift as nat);
            lemma_fundamental_div_mod(significand as int, factor);
            lemma_mod_pos_bound(significand as int, factor);
            assert(whole as int == significand as int / factor);
            assert(whole as int * factor <= significand as int) by (nonlinear_arith)
                requires
                    significand as int == factor * (significand as int / factor) + significand as int % factor,
                    significand as int % factor >= 0,
                    whole as int == significand as int / factor,
            ;
            lemma_u64_shl_is_mul(whole, shift);
        };
        let rest = significand - (whole << shift);
        #[cfg(verus_keep_ghost)]
        proof! {
            let factor = float_bits::scale(shift as nat) as int;
            let lifted = size as int * factor;
            assert(rest as int == significand as int % factor) by (nonlinear_arith)
                requires
                    significand as int == factor * (significand as int / factor) + significand as int % factor,
                    whole as int == significand as int / factor,
                    rest as int == significand as int - whole as int * factor,
            ;
            assert(significand as int == whole as int * factor + rest as int) by (nonlinear_arith)
                requires
                    rest as int == significand as int - whole as int * factor,
            ;
            assert((size as int) < whole as int ==> lifted < significand as int) by (nonlinear_arith)
                requires
                    lifted == size as int * factor,
                    significand as int == whole as int * factor + rest as int,
                    rest >= 0,
                    factor >= 1,
            ;
            assert((size as int) > whole as int ==> lifted > significand as int) by (nonlinear_arith)
                requires
                    lifted == size as int * factor,
                    significand as int == whole as int * factor + rest as int,
                    (rest as int) < factor,
                    factor >= 1,
            ;
            assert(size as int == whole as int ==> lifted == whole as int * factor);
        };
        if size < whole as u128 {
            Order::Less
        } else if size > whole as u128 {
            Order::Greater
        } else if rest == 0 {
            Order::Equal
        } else {
            Order::Less
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Every integer that a finite value equals is the value's size (`significand * 2^place`) over `2^1074`, negated for a
/// sign-set value.
pub proof fn equal_integer(n: int, bits: u64)
    requires
        !not_number(bits),
        magnitude_of(bits) != 9218868437227405312,
        int_float_order(n, bits) == Order::Equal,
    ensures
        (if bits < 9223372036854775808 { n } else { -n }) * scale(1074)
            == float_bits::significand_of(bits) * scale(float_bits::place_of(bits)),
{
    let exact = float_bits::significand_of(bits) * scale(float_bits::place_of(bits));
    let whole = scale(1074);
    assert(n * whole == scaled_of(bits));
    if bits >= 9223372036854775808 {
        assert(scaled_of(bits) == -exact);
        assert((-n) * whole == -(n * whole)) by (nonlinear_arith);
    }
}

/// What a binary64 value hashes as: the integer that `=` finds it equal to, or its own numeric form.
pub open spec fn is_numeral(bits: u64, out: Numeral) -> bool {
    let value = float_bits::numeric_of(bits);
    match out {
        Numeral::Integer(n) => int_float_order(n as int, value) == Order::Equal,
        Numeral::Double(word) => word == value
            && forall|n: i64| #[trigger] int_float_order(n as int, value) != Order::Equal,
    }
}

/// A binary64 value equals at most one integer.
pub proof fn one_integer(n: int, m: int, bits: u64)
    requires
        int_float_order(n, bits) == Order::Equal,
        int_float_order(m, bits) == Order::Equal,
    ensures
        n == m,
{
    scale_positive(1074);
    cancelled(n, m, scale(1074) as int);
}

/// Two values that `=` puts together have one numeral, so a hash of the numeral never separates them.
pub proof fn one_numeral(left: u64, right: u64, a: Numeral, b: Numeral)
    requires
        is_numeral(left, a),
        is_numeral(right, b),
        key_order(float_bits::numeric_of(left), float_bits::numeric_of(right)) == Order::Equal,
    ensures
        a == b,
{
    float_bits::numeric_classes(left, right);
    if let (Numeral::Integer(n), Numeral::Integer(m)) = (a, b) {
        one_integer(n as int, m as int, float_bits::numeric_of(left));
    }
}

/// The numeral of a value that equals an integer is that integer.
pub proof fn numeral_of_integer(n: i64, bits: u64, out: Numeral)
    requires
        is_numeral(bits, out),
        int_float_order(n as int, float_bits::numeric_of(bits)) == Order::Equal,
    ensures
        out == Numeral::Integer(n),
{
    if let Numeral::Integer(m) = out { one_integer(n as int, m as int, float_bits::numeric_of(bits)); }
}

/// Two multiples of one positive factor are equal only with equal cofactors.
pub proof fn cancelled(a: int, b: int, c: int)
    requires
        c > 0,
        a * c == b * c,
    ensures
        a == b,
{
    order_scaled(a, b, c);
}

}

/// The integer a binary64 value is, when it is one that `i64` holds: a finite value whose exact value
/// (`float_bits::scaled_of`) is `n * 2^1074`, either zero being `0`. Whenever `int_float(n, bits)` is `Equal`,
/// `integral(bits)` is `Some(n)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(n) => int_float_order(n as int, bits) == Order::Equal,
            None => forall|n: i64| #[trigger] int_float_order(n as int, bits) != Order::Equal,
        },
))]
pub fn integral(bits: u64) -> Option<i64> {
    #[cfg(verus_keep_ghost)]
    proof! { float_bits::arithmetic(bits); };
    if float_bits::is_nan(bits) {
        return None;
    }
    let negative = bits >= 0x8000_0000_0000_0000;
    let magnitude = if negative { bits - 0x8000_0000_0000_0000 } else { bits };
    #[cfg(verus_keep_ghost)]
    proof! { assert(magnitude as nat == float_bits::magnitude_of(bits)); };
    if magnitude == 0x7ff0_0000_0000_0000 {
        return None;
    }
    let field = magnitude / 0x0010_0000_0000_0000;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_fundamental_div_mod(magnitude as int, 0x0010_0000_0000_0000);
        lemma_mod_pos_bound(magnitude as int, 0x0010_0000_0000_0000);
        assert(field * 0x0010_0000_0000_0000 <= magnitude < field * 0x0010_0000_0000_0000 + 0x0010_0000_0000_0000);
        assert(magnitude < 0x7ff0_0000_0000_0000);
        assert(field <= 2046);
    };
    let fraction = magnitude - field * 0x0010_0000_0000_0000;
    let significand = if field == 0 { fraction } else { fraction + 0x0010_0000_0000_0000 };
    let place = if field == 0 { 0 } else { field - 1 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(field as nat == float_bits::field_of(bits));
        assert(fraction as nat == float_bits::fraction_of(bits));
        assert(significand as nat == float_bits::significand_of(bits));
        assert(place as nat == float_bits::place_of(bits));
        scale_positive(1074);
        scale_positive(place as nat);
    };
    if significand == 0 {
        // A zero of either sign is the integer zero.
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(significand as int * scale(place as nat) == 0) by (nonlinear_arith) requires significand == 0;
            assert(scaled_of(bits) == 0);
            assert(0int * scale(1074) == 0);
        };
        return Some(0);
    }
    let size: u128 = if place >= 1074 {
        // The value is the integer `significand * 2^shift`.
        let shift = place - 1074;
        #[cfg(verus_keep_ghost)]
        proof! {
            scale_adds(1074, shift as nat);
            assert(1074 + (shift as nat) == place as nat);
            scale_positive(shift as nat);
        };
        if shift > 11 {
            // A normal significand is at least 2^52, so the value is at least 2^64: beyond every `i64`.
            #[cfg(verus_keep_ghost)]
            proof! {
                let (whole, factor) = (scale(1074) as int, scale(shift as nat) as int);
                let value = significand as int * factor;
                assert(significand as int * scale(place as nat) == value * whole) by (nonlinear_arith)
                    requires scale(place as nat) == whole * factor, value == significand as int * factor;
                scale_grows(12, shift as nat);
                assert(scale(12) == 4096) by (compute_only);
                assert(value >= 18446744073709551616) by (nonlinear_arith)
                    requires significand >= 4503599627370496, factor >= 4096, value == significand as int * factor;
                assert forall|n: i64| #[trigger] int_float_order(n as int, bits) != Order::Equal by {
                    if int_float_order(n as int, bits) == Order::Equal {
                        equal_integer(n as int, bits);
                        let m = if bits < 9223372036854775808 { n as int } else { -(n as int) };
                        cancelled(m, value, whole);
                    }
                }
            };
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            float_bits::scale_pow2(shift as nat);
            scale_grows(shift as nat, 11);
            assert(scale(11) == 2048) by (compute_only);
            lemma_u128_shl_is_mul(1, shift as u128);
        };
        let factor: u128 = 1u128 << (shift as u128);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (whole, power) = (scale(1074) as int, scale(shift as nat) as int);
            assert(factor as int == power);
            assert(significand as int * power <= 18446744073709551616) by (nonlinear_arith)
                requires significand < 9007199254740992, power <= 2048;
            assert(significand as int * scale(place as nat) == (significand as int * power) * whole) by (nonlinear_arith)
                requires scale(place as nat) == whole * power;
        };
        significand as u128 * factor
    } else {
        // The value is `significand / 2^shift`.
        let shift = 1074 - place;
        #[cfg(verus_keep_ghost)]
        proof! {
            scale_adds(place as nat, shift as nat);
            assert((place as nat) + (shift as nat) == 1074);
            scale_positive(shift as nat);
        };
        if shift >= 53 {
            // significand < 2^53 <= 2^shift: the value lies strictly between zero and one.
            #[cfg(verus_keep_ghost)]
            proof! {
                let (part, power) = (scale(place as nat) as int, scale(shift as nat) as int);
                scale_grows(53, shift as nat);
                assert(scale(53) == 9007199254740992) by (compute_only);
                assert forall|n: i64| #[trigger] int_float_order(n as int, bits) != Order::Equal by {
                    if int_float_order(n as int, bits) == Order::Equal {
                        equal_integer(n as int, bits);
                        let m = if bits < 9223372036854775808 { n as int } else { -(n as int) };
                        assert((m * power) * part == significand as int * part) by (nonlinear_arith)
                            requires m * scale(1074) == significand as int * part, scale(1074) == part * power;
                        cancelled(m * power, significand as int, part);
                        assert(false) by (nonlinear_arith)
                            requires m * power == significand as int, 0 < significand < power;
                    }
                }
            };
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            float_bits::scale_pow2(shift as nat);
            scale_grows(shift as nat, 52);
            assert(scale(52) == 4503599627370496) by (compute_only);
            lemma_u64_shl_is_mul(1, shift);
        };
        let factor: u64 = 1u64 << shift;
        let whole = significand / factor;
        let rest = significand % factor;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (part, power) = (scale(place as nat) as int, scale(shift as nat) as int);
            assert(factor as int == power);
            lemma_fundamental_div_mod(significand as int, factor as int);
            lemma_mod_pos_bound(significand as int, factor as int);
        };
        if rest != 0 {
            // The value is not an integer: every integer times 2^shift leaves no remainder.
            #[cfg(verus_keep_ghost)]
            proof! {
                let (part, power) = (scale(place as nat) as int, scale(shift as nat) as int);
                assert forall|n: i64| #[trigger] int_float_order(n as int, bits) != Order::Equal by {
                    if int_float_order(n as int, bits) == Order::Equal {
                        equal_integer(n as int, bits);
                        let m = if bits < 9223372036854775808 { n as int } else { -(n as int) };
                        assert((m * power) * part == significand as int * part) by (nonlinear_arith)
                            requires m * scale(1074) == significand as int * part, scale(1074) == part * power;
                        cancelled(m * power, significand as int, part);
                        lemma_mod_multiples_basic(m, power);
                    }
                }
            };
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let (whole_scale, part, power) = (scale(1074) as int, scale(place as nat) as int, scale(shift as nat) as int);
            assert(significand as int == power * (whole as int));
            assert(significand as int * part == (whole as int) * whole_scale) by (nonlinear_arith)
                requires significand as int == power * (whole as int), whole_scale == part * power;
        };
        whole as u128
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        // From here on, `size * 2^1074` is the value's size.
        assert(size as int * scale(1074) == significand as int * scale(place as nat));
    };
    if size > 0x8000_0000_0000_0000 || (size == 0x8000_0000_0000_0000 && !negative) {
        // Beyond `i64`: only -2^63 has the size 2^63.
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: i64| #[trigger] int_float_order(n as int, bits) != Order::Equal by {
                if int_float_order(n as int, bits) == Order::Equal {
                    equal_integer(n as int, bits);
                    let m = if bits < 9223372036854775808 { n as int } else { -(n as int) };
                    cancelled(m, size as int, scale(1074) as int);
                }
            }
        };
        return None;
    }
    let n: i64 = if negative { (0 - size as i128) as i64 } else { size as i64 };
    #[cfg(verus_keep_ghost)]
    proof! {
        let whole = scale(1074) as int;
        let exact = significand as int * scale(place as nat);
        if negative {
            assert(n as int == -(size as int));
            assert(n as int * whole == -(size as int * whole)) by (nonlinear_arith)
                requires n as int == -(size as int);
            assert(scaled_of(bits) == -exact);
        } else {
            assert(n as int == size as int);
            assert(scaled_of(bits) == exact);
        }
    };
    Some(n)
}

/// What a hash reads for a binary64 value. `=` across integers and doubles, which `int_float` and `floats` decide over
/// numeric values, never splits a hash bucket: a double that equals an integer reads as that integer
/// (`numeral_of_integer`), and two equal doubles read alike (`one_numeral`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_numeral(bits, out)))]
pub fn numeral(bits: u64) -> Numeral {
    let value = float_bits::numeric(bits);
    match integral(value) {
        Some(integer) => Numeral::Integer(integer),
        None => Numeral::Double(value),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    /// Control for the exact mixed order: `2^53 + 1` rounds to the double `2^53`, so a comparison through f64 ties
    /// them; `int_float` does not.
    #[test]
    fn an_integer_above_2_53_is_never_rounded() {
        let power = 1_i128 << 53;
        let double = ((1_u64 << 53) as f64).to_bits();
        assert_eq!((power + 1) as f64, power as f64);
        assert_eq!(int_float(power + 1, double), Order::Greater);
        assert_eq!(int_float(power, double), Order::Equal);
        assert_eq!(int_float(power - 1, double), Order::Less);
        assert_eq!(int_float(i128::from(i64::MAX), (i64::MAX as f64).to_bits()), Order::Less);
        assert_eq!(int_float(i128::MIN, (-(2.0_f64.powi(127))).to_bits()), Order::Equal);
        assert_eq!(int_float(i128::MAX, 2.0_f64.powi(127).to_bits()), Order::Less);
    }

    #[test]
    fn integral_is_the_integer_a_double_equals() {
        for double in [0.0, -0.0, 1.0, -1.0, 3.0, -2.5, 0.5, 5e-324, 1e300, f64::NAN, f64::INFINITY, 9007199254740992.0,
            9223372036854775807.0, -9223372036854775808.0, 4503599627370497.0, 1e18, -1e18] {
            let bits = f64::to_bits(double);
            match integral(bits) {
                Some(n) => assert_eq!(int_float(i128::from(n), bits), Order::Equal, "{double}"),
                None => assert!(double.is_nan() || double.is_infinite() || double.fract() != 0.0
                    || double >= 9223372036854775808.0 || double < -9223372036854775808.0, "{double}"),
            }
        }
        assert_eq!(integral(f64::to_bits(-9223372036854775808.0)), Some(i64::MIN));
        assert_eq!(integral(f64::to_bits(9223372036854775807.0)), None);
        assert_eq!(integral(f64::to_bits(-0.0)), Some(0));
        assert_eq!(integral(f64::to_bits(4503599627370497.0)), Some(4503599627370497));
    }

    #[test]
    fn equal_doubles_have_one_numeral() {
        let read = |double: f64| numeral(double.to_bits());
        assert_eq!(read(-0.0), Numeral::Integer(0));
        assert_eq!(read(0.0), Numeral::Integer(0));
        assert_eq!(read(-3.0), Numeral::Integer(-3));
        assert_eq!(read(2.5), Numeral::Double(2.5_f64.to_bits()));
        assert_eq!(read(-f64::NAN), read(f64::from_bits(0x7ff0_0000_0000_0001)));
        assert_ne!(read(f64::NAN), read(f64::INFINITY));
        assert_eq!(read(9223372036854775808.0), Numeral::Double(9223372036854775808.0_f64.to_bits()));
    }

    #[test]
    fn int_float_agrees_with_exact_comparison() {
        let doubles = [0.0, -0.0, 0.5, -0.5, 1.0, -1.0, 1.5, -2.5, 3.0, f64::MIN_POSITIVE, 5e-324, -5e-324, 1e300, -1e300,
            9007199254740993.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN];
        let ints = [i128::MIN, -3, -2, -1, 0, 1, 2, 3, 1 << 60, i128::MAX];
        for double in doubles {
            for int in ints {
                let expected = if double.is_nan() {
                    Ordering::Less
                } else if double.is_infinite() {
                    if double > 0.0 { Ordering::Less } else { Ordering::Greater }
                } else if double.abs() < 1e30 && (int as f64).abs() < 1e15 {
                    (int as f64).partial_cmp(&double).unwrap()
                } else {
                    continue;
                };
                assert_eq!(Ordering::from(int_float(int, double.to_bits())), expected, "{int} against {double}");
            }
        }
    }

    #[test]
    fn the_decisions_agree_with_the_standard_order() {
        for (left, right) in [(i128::MIN, 0), (-1, -1), (7, -7), (i128::MAX, i128::MAX - 1)] {
            assert_eq!(Ordering::from(integers(left, right)), left.cmp(&right));
        }
        for left in [false, true] {
            for right in [false, true] {
                assert_eq!(Ordering::from(bools(left, right)), left.cmp(&right));
            }
        }
        for first in [Ordering::Less, Ordering::Equal, Ordering::Greater] {
            for second in [Ordering::Less, Ordering::Equal, Ordering::Greater] {
                assert_eq!(Ordering::from(then(first.into(), second.into())), first.then(second));
            }
        }
    }
}
