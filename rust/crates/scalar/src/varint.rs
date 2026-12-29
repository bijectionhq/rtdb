//! Canonical base-128 integers with signed ZigZag conversion. A number consumes at most
//! ten bytes and leaves every later byte for the next field. The `_u128` functions are the same
//! code at 128 bits (at most nineteen bytes): `widened` proves a 64-bit number is written the same
//! either way, and their reader refuses a padded form exactly as the 64-bit one does.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Issue {
    Truncated,
    Overflow,
    NonMinimal,
}

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: canonical_number = RTDB.Recovery.CanonicalPages.varintBytes
    pub open spec fn bytes(n: u64) -> Seq<u8>
        decreases n,
    {
        if n < 128 { seq![n as u8] }
        else { seq![(128 + n % 128) as u8] + bytes(n / 128) }
    }

    #[verifier::opaque]
    pub open spec fn parse(input: Seq<u8>, limit: u64) -> Result<(u64, Seq<u8>), Issue>
        decreases limit,
    {
        if input.len() == 0 { Err(Issue::Truncated) }
        else if input[0] < 128 {
            if input[0] > limit { Err(Issue::Overflow) }
            else { Ok((input[0] as u64, input.skip(1))) }
        } else if limit < 128 { Err(Issue::Overflow) }
        else {
            match parse(input.skip(1), limit / 128) {
                Err(why) => Err(why),
                Ok((high, rest)) => {
                    let n = 128 * high + (input[0] - 128);
                    if high == 0 { Err(Issue::NonMinimal) }
                    else if n > limit { Err(Issue::Overflow) }
                    else { Ok((n as u64, rest)) }
                },
            }
        }
    }

    #[verifier::opaque]
    pub open spec fn capacity(width: u8) -> int
        decreases width,
    {
        if width == 0 { 1 } else { 128 * capacity((width - 1) as u8) }
    }

    /// The encoding fits in k bytes iff n is below 128^k.
    pub proof fn fits(n: u64, k: u8)
        requires k > 0,
        ensures
            bytes(n).len() > 0,
            (bytes(n).len() <= k) == (n < capacity(k)),
        decreases k,
    {
        reveal(capacity);
        let prev = (k - 1) as u8;
        assert(capacity(k) == 128 * capacity(prev));
        if k == 1 {
            assert(capacity(prev) == 1);
            if n >= 128 { reveal_with_fuel(bytes, 2); }
        } else {
            fits(n / 128, prev);
        }
    }

    pub proof fn width(n: u64)
        ensures 1 <= bytes(n).len() <= 10,
    {
        reveal(capacity);
        assert(capacity(10) == 1180591620717411303424int) by (compute_only);
        fits(n, 10);
    }

    // lean-link: batch_length = RTDB.Writer.BatchLength.reach
    pub open spec fn reach(power: u64, n: u64) -> int {
        if power <= n { 1 } else { 0 }
    }

    /// The length of [`bytes`] without its recursion: one byte, and one more for each power of 128 that `n` reaches.
    // lean-link: batch_length = RTDB.Writer.BatchLength.width
    pub open spec fn length(n: u64) -> int {
        1 + reach(128, n) + reach(16384, n) + reach(2097152, n)
            + reach(268435456, n) + reach(34359738368, n) + reach(4398046511104, n)
            + reach(562949953421312, n) + reach(72057594037927936, n) + reach(9223372036854775808, n)
    }

    /// The length of a length-delimited field that holds `n` bytes under a one-byte key.
    // lean-link: batch_length = RTDB.Writer.BatchLength.field
    pub open spec fn delimited(n: u64) -> int {
        1 + length(n) + n
    }

    pub proof fn measured(n: u64)
        ensures bytes(n).len() == length(n),
    {
        reveal(capacity);
        assert(capacity(1) == 128int) by (compute_only);
        assert(capacity(2) == 16384int) by (compute_only);
        assert(capacity(3) == 2097152int) by (compute_only);
        assert(capacity(4) == 268435456int) by (compute_only);
        assert(capacity(5) == 34359738368int) by (compute_only);
        assert(capacity(6) == 4398046511104int) by (compute_only);
        assert(capacity(7) == 562949953421312int) by (compute_only);
        assert(capacity(8) == 72057594037927936int) by (compute_only);
        assert(capacity(9) == 9223372036854775808int) by (compute_only);
        width(n);
        fits(n, 1);
        fits(n, 2);
        fits(n, 3);
        fits(n, 4);
        fits(n, 5);
        fits(n, 6);
        fits(n, 7);
        fits(n, 8);
        fits(n, 9);
    }

    /// The canonical representation followed by arbitrary bytes
    /// decodes to exactly the supplied value and those trailing bytes.
    pub proof fn prepend(n: u64, tail: Seq<u8>, limit: u64)
        requires n <= limit,
        ensures parse(bytes(n) + tail, limit) == Ok((n, tail)),
        decreases n,
    {
        reveal(parse);
        let input = bytes(n) + tail;
        if n < 128 {
            assert(input[0] == n);
            assert(input.skip(1) =~= tail);
        } else {
            assert(input[0] == 128 + n % 128);
            assert(input.skip(1) =~= bytes(n / 128) + tail);
            prepend(n / 128, tail, limit / 128);
            assert(128 * (n / 128) + n % 128 == n);
        }
    }

    pub proof fn interrupted(n: u64, limit: u64, cut: int)
        requires n <= limit, 0 <= cut < bytes(n).len(),
        ensures parse(bytes(n).take(cut), limit) == Err(Issue::Truncated),
        decreases n,
    {
        reveal(parse);
        if cut > 0 {
            assert(n >= 128);
            let shortened = bytes(n).take(cut);
            assert(shortened[0] >= 128);
            assert(shortened.skip(1) =~= bytes(n / 128).take(cut - 1));
            interrupted(n / 128, limit / 128, cut - 1);
        }
    }

    pub proof fn canonical(input: Seq<u8>, limit: u64)
        ensures parse(input, limit) matches Ok((n, tail)) ==>
            n <= limit && input == bytes(n) + tail,
        decreases limit,
    {
        reveal(parse);
        if input.len() == 0 { return; }
        let b = input[0];
        let rest = input.skip(1);
        assert(input =~= seq![b] + rest);
        if b < 128 {
            assert(bytes(b as u64) == seq![b]);
        } else if limit >= 128 {
            canonical(rest, limit / 128);
            if let Ok((high, tail)) = parse(rest, limit / 128) {
                let n = 128 * high + (b - 128);
                if 0 < high && n <= limit {
                    assert(n / 128 == high && n % 128 == b - 128);
                    assert(bytes(n as u64) =~= seq![b] + bytes(high));
                    assert(input =~= bytes(n as u64) + tail);
                }
            }
        }
    }

    /// [`bytes`] at 128 bits: the same groups, low first.
    pub open spec fn bytes_u128(n: u128) -> Seq<u8>
        decreases n,
    {
        if n < 128 { seq![n as u8] }
        else { seq![(128 + n % 128) as u8] + bytes_u128(n / 128) }
    }

    /// [`parse`] at 128 bits, case for case.
    #[verifier::opaque]
    pub open spec fn parse_u128(input: Seq<u8>, limit: u128) -> Result<(u128, Seq<u8>), Issue>
        decreases limit,
    {
        if input.len() == 0 { Err(Issue::Truncated) }
        else if input[0] < 128 {
            if input[0] > limit { Err(Issue::Overflow) }
            else { Ok((input[0] as u128, input.skip(1))) }
        } else if limit < 128 { Err(Issue::Overflow) }
        else {
            match parse_u128(input.skip(1), limit / 128) {
                Err(why) => Err(why),
                Ok((high, rest)) => {
                    let n = 128 * high + (input[0] - 128);
                    if high == 0 { Err(Issue::NonMinimal) }
                    else if n > limit { Err(Issue::Overflow) }
                    else { Ok((n as u128, rest)) }
                },
            }
        }
    }

    /// One code at both widths: a 64-bit number is written the same at 128 bits.
    pub proof fn widened(n: u64)
        ensures bytes_u128(n as u128) == bytes(n),
        decreases n,
    {
        if n >= 128 {
            widened(n / 128);
            assert((n as u128) / 128 == (n / 128) as u128);
            assert((n as u128) % 128 == (n % 128) as u128);
        }
    }

    /// [`prepend`] at 128 bits.
    pub proof fn prepend_u128(n: u128, tail: Seq<u8>, limit: u128)
        requires n <= limit,
        ensures parse_u128(bytes_u128(n) + tail, limit) == Ok((n, tail)),
        decreases n,
    {
        reveal(parse_u128);
        let input = bytes_u128(n) + tail;
        if n < 128 {
            assert(input[0] == n);
            assert(input.skip(1) =~= tail);
        } else {
            assert(input[0] == 128 + n % 128);
            assert(input.skip(1) =~= bytes_u128(n / 128) + tail);
            prepend_u128(n / 128, tail, limit / 128);
            assert(128 * (n / 128) + n % 128 == n);
        }
    }

    /// [`canonical`] at 128 bits: only the canonical encoding is read.
    pub proof fn canonical_u128(input: Seq<u8>, limit: u128)
        ensures parse_u128(input, limit) matches Ok((n, tail)) ==>
            n <= limit && input == bytes_u128(n) + tail,
        decreases limit,
    {
        reveal(parse_u128);
        if input.len() == 0 { return; }
        let b = input[0];
        let rest = input.skip(1);
        assert(input =~= seq![b] + rest);
        if b < 128 {
            assert(bytes_u128(b as u128) == seq![b]);
        } else if limit >= 128 {
            canonical_u128(rest, limit / 128);
            if let Ok((high, tail)) = parse_u128(rest, limit / 128) {
                let n = 128 * high + (b - 128);
                if 0 < high && n <= limit {
                    assert(n / 128 == high && n % 128 == b - 128);
                    assert(bytes_u128(n as u128) =~= seq![b] + bytes_u128(high));
                    assert(input =~= bytes_u128(n as u128) + tail);
                }
            }
        }
    }

    pub open spec fn encoded_signed(n: i64) -> u64 {
        (if n < 0 { -2 * n - 1 } else { 2 * n }) as u64
    }

    pub open spec fn decoded_signed(code: u64) -> i64 {
        (if code % 2 == 0 { (code / 2) as int } else { -1 - (code / 2) }) as i64
    }

    /// The two codings invert each other on the entire machine domains.
    /// The k-byte signed interval contains exactly 128^k integers until saturation.
    pub proof fn signed_width(n: i64, k: u8)
        requires k > 0,
        ensures
            decoded_signed(encoded_signed(n)) == n,
            bytes(encoded_signed(n)).len() <= k <==>
                -capacity(k) <= 2 * n < capacity(k),
    {
        fits(encoded_signed(n), k);
        assert(capacity(k) == 128 * capacity((k - 1) as u8)) by { reveal(capacity); }
    }

    pub proof fn signed_reencode(code: u64)
        ensures encoded_signed(decoded_signed(code)) == code,
    {}

    /// [`encoded_signed`] at 128 bits.
    pub open spec fn encoded_signed_u128(n: i128) -> u128 {
        (if n < 0 { -2 * n - 1 } else { 2 * n }) as u128
    }

    /// [`decoded_signed`] at 128 bits.
    pub open spec fn decoded_signed_u128(code: u128) -> i128 {
        (if code % 2 == 0 { (code / 2) as int } else { -1 - (code / 2) }) as i128
    }
}

/// Protobuf sint64 ZigZag. Subtract before doubling so i64::MIN fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == encoded_signed(n), decoded_signed(out) == n,
))]
pub fn zigzag(n: i64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! { signed_width(n, 10); }
    if n < 0 { (-1 - n) as u64 * 2 + 1 } else { n as u64 * 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == decoded_signed(code), encoded_signed(out) == code,
))]
pub fn unzigzag(code: u64) -> i64 {
    #[cfg(verus_keep_ghost)]
    proof! { signed_reencode(code); }
    let half = (code / 2) as i64;
    if code % 2 == 0 { half } else { -1 - half }
}

/// [`zigzag`] at 128 bits, for deltas of `i64` values that need one more bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == encoded_signed_u128(n), decoded_signed_u128(out) == n,
))]
pub fn zigzag_u128(n: i128) -> u128 {
    if n < 0 { (-1 - n) as u128 * 2 + 1 } else { n as u128 * 2 }
}

/// [`unzigzag`] at 128 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == decoded_signed_u128(code), encoded_signed_u128(out) == code,
))]
pub fn unzigzag_u128(code: u128) -> i128 {
    let half = (code / 2) as i128;
    if code % 2 == 0 { half } else { -1 - half }
}


/// Size exactly the space that `append` will consume.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes(n).len(), 1 <= out <= 10,
))]
pub fn encoded_len(n: u64) -> usize {
    let mut left = n;
    let mut count = 1usize;
    #[cfg(verus_keep_ghost)]
    proof! { width(n); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= count,
            count + bytes(left).len() == 1 + bytes(n).len(),
            bytes(n).len() <= 10,
        decreases left,
    ))]
    while left >= 128 {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(bytes); }
        count += 1;
        left /= 128;
    }
    count
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + bytes(n),))]
pub fn append(out: &mut Vec<u8>, n: u64) {
    let mut value = n;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant out@ + bytes(value) == old(out)@ + bytes(n),
        decreases value,
    ))]
    while value >= 128 {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(bytes); }
        out.push(128 + (value % 128) as u8);
        value /= 128;
    }
    out.push(value as u8);
}

#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok((n, rest)) ==> parse(input@, limit) == Ok((n, rest@)) && n <= limit,
        out matches Err(why) ==> parse(input@, limit) == Err(why),
    decreases limit,
))]
fn take(input: &[u8], limit: u64) -> Result<(u64, &[u8]), Issue> {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(parse); }
    if input.is_empty() { return Err(Issue::Truncated); }
    let b = input[0];
    if b < 128 {
        if b as u64 > limit { return Err(Issue::Overflow); }
        return Ok((b as u64, &input[1..]));
    }
    if limit < 128 { return Err(Issue::Overflow); }
    let (high, rest) = take(&input[1..], limit / 128)?;
    if high == 0 { return Err(Issue::NonMinimal); }
    let n = 128 * high + (b - 128) as u64;
    if n > limit { return Err(Issue::Overflow); }
    Ok((n, rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok((n, rest)) ==> parse(input@, u64::MAX) == Ok((n, rest@)) &&
            input@ == bytes(n) + rest@,
        out matches Err(why) ==> parse(input@, u64::MAX) == Err(why),
))]
pub fn split(input: &[u8]) -> Result<(u64, &[u8]), Issue> {
    #[cfg(verus_keep_ghost)]
    proof! { canonical(input@, u64::MAX); }
    take(input, u64::MAX)
}

/// Advance the cursor only on success.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(n) ==> parse((*old(cursor))@, u64::MAX) == Ok((n, (*final(cursor))@)) &&
            (*old(cursor))@ == bytes(n) + (*final(cursor))@,
        out matches Err(why) ==> parse((*old(cursor))@, u64::MAX) == Err(why) &&
            *final(cursor) == *old(cursor),
))]
pub fn consume(cursor: &mut &[u8]) -> Result<u64, Issue> {
    let (n, tail) = split(*cursor)?;
    *cursor = tail;
    Ok(n)
}

/// [`append`] at 128 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + bytes_u128(n),))]
pub fn append_u128(out: &mut Vec<u8>, n: u128) {
    let mut wide = n;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant out@ + bytes_u128(wide) == old(out)@ + bytes_u128(n),
        decreases wide,
    ))]
    while wide >= 128 {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(bytes_u128); }
        out.push(128 + (wide % 128) as u8);
        wide /= 128;
    }
    out.push(wide as u8);
}

/// [`take`] at 128 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok((n, rest)) ==> parse_u128(input@, limit) == Ok((n, rest@)) && n <= limit,
        out matches Err(why) ==> parse_u128(input@, limit) == Err(why),
    decreases limit,
))]
fn take_u128(input: &[u8], limit: u128) -> Result<(u128, &[u8]), Issue> {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(parse_u128); }
    if input.len() == 0 { return Err(Issue::Truncated); }
    let first = input[0];
    if first < 128 {
        if first as u128 > limit { return Err(Issue::Overflow); }
        return Ok((first as u128, &input[1..]));
    }
    if limit < 128 { return Err(Issue::Overflow); }
    let (upper, rest) = take_u128(&input[1..], limit / 128)?;
    if upper == 0 { return Err(Issue::NonMinimal); }
    let n = 128 * upper + (first - 128) as u128;
    if n > limit { return Err(Issue::Overflow); }
    Ok((n, rest))
}

/// [`split`] at 128 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok((n, rest)) ==> parse_u128(input@, u128::MAX) == Ok((n, rest@)) &&
            input@ == bytes_u128(n) + rest@,
        out matches Err(why) ==> parse_u128(input@, u128::MAX) == Err(why),
))]
pub fn split_u128(input: &[u8]) -> Result<(u128, &[u8]), Issue> {
    #[cfg(verus_keep_ghost)]
    proof! { canonical_u128(input@, u128::MAX); }
    take_u128(input, u128::MAX)
}

/// [`consume`] at 128 bits: advance the cursor only on success.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(n) ==> parse_u128((*old(cursor))@, u128::MAX) == Ok((n, (*final(cursor))@)) &&
            (*old(cursor))@ == bytes_u128(n) + (*final(cursor))@,
        out matches Err(why) ==> parse_u128((*old(cursor))@, u128::MAX) == Err(why) &&
            *final(cursor) == *old(cursor),
))]
pub fn consume_u128(cursor: &mut &[u8]) -> Result<u128, Issue> {
    let (n, after) = split_u128(*cursor)?;
    *cursor = after;
    Ok(n)
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn reason_for(issue: Issue) -> &'static str {
        match issue {
            Issue::Truncated => "it ends inside a number",
            Issue::Overflow => "a number exceeds its width",
            Issue::NonMinimal => "a number is not minimal",
        }
    }
}

/// Why bytes are not a canonical number, for a decoder's refusal.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Issue {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reason_for(self)))]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Truncated => "it ends inside a number",
            Self::Overflow => "a number exceeds its width",
            Self::NonMinimal => "a number is not minimal",
        }
    }
}

/// [`consume`] for a decoder: a field that is not a canonical number is refused through `refuse` with its reason.
/// Every catalog codec reads its counts and lengths through this one reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|reason: &'static str| #[trigger] call_requires(refuse, (reason,)),
    ensures
        out matches Ok(n) ==> parse((*old(cursor))@, u64::MAX) == Ok((n, (*final(cursor))@)) &&
            (*old(cursor))@ == bytes(n) + (*final(cursor))@,
        out matches Err(error) ==> *final(cursor) == *old(cursor) &&
            (match parse((*old(cursor))@, u64::MAX) {
                Err(issue) => call_ensures(refuse, (reason_for(issue),), error),
                Ok(_) => false,
            }),
))]
pub fn read<E>(cursor: &mut &[u8], refuse: impl FnOnce(&'static str) -> E) -> Result<u64, E> {
    match consume(cursor) {
        Ok(n) => Ok(n),
        Err(issue) => Err(refuse(issue.reason())),
    }
}

/// [`read`] at 128 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|reason: &'static str| #[trigger] call_requires(refuse, (reason,)),
    ensures
        out matches Ok(n) ==> parse_u128((*old(cursor))@, u128::MAX) == Ok((n, (*final(cursor))@)) &&
            (*old(cursor))@ == bytes_u128(n) + (*final(cursor))@,
        out matches Err(error) ==> *final(cursor) == *old(cursor) &&
            (match parse_u128((*old(cursor))@, u128::MAX) {
                Err(issue) => call_ensures(refuse, (reason_for(issue),), error),
                Ok(_) => false,
            }),
))]
pub fn read_u128<E>(cursor: &mut &[u8], refuse: impl FnOnce(&'static str) -> E) -> Result<u128, E> {
    match consume_u128(cursor) {
        Ok(n) => Ok(n),
        Err(issue) => Err(refuse(issue.reason())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_endpoints_and_the_one_byte_interval() {
        for (n, code, size) in [
            (i64::MIN, u64::MAX, 10), (-65, 129, 2), (-64, 127, 1),
            (-1, 1, 1), (0, 0, 1), (1, 2, 1), (63, 126, 1), (64, 128, 2),
            (i64::MAX, u64::MAX - 1, 10),
        ] {
            assert_eq!(zigzag(n), code);
            assert_eq!(unzigzag(code), n);
            assert_eq!(encoded_len(code), size);
        }
    }

    #[test]
    fn canonical_unsigned_fields_never_borrow_from_the_next_field() {
        for (n, expected) in [
            (0, &[0][..]), (127, &[127]), (128, &[128, 1]), (16_383, &[255, 127]),
            (16_384, &[128, 128, 1]), (u64::MAX, &[255, 255, 255, 255, 255, 255, 255, 255, 255, 1]),
        ] {
            let mut wire = vec![37];
            append(&mut wire, n);
            assert_eq!(encoded_len(n), expected.len());
            assert_eq!(&wire[1..], expected);
            for end in 1..wire.len() {
                let mut cursor = &wire[1..end];
                assert_eq!(consume(&mut cursor), Err(Issue::Truncated));
                assert_eq!(cursor, &wire[1..end]);
            }
            wire.extend([241, 7]);
            let mut cursor = &wire[1..];
            assert_eq!(consume(&mut cursor), Ok(n));
            assert_eq!(cursor, &[241, 7]);
        }
    }

    #[test]
    fn wide_numbers_share_the_code_and_refuse_padding() {
        for n in [0u128, 127, 128, u128::from(u64::MAX), u128::MAX] {
            let mut wire = Vec::new();
            append_u128(&mut wire, n);
            if let Ok(narrow) = u64::try_from(n) {
                let mut same = Vec::new();
                append(&mut same, narrow);
                assert_eq!(wire, same);
            }
            wire.push(9);
            let mut cursor = &wire[..];
            assert_eq!(consume_u128(&mut cursor), Ok(n));
            assert_eq!(cursor, &[9]);
        }
        for (input, issue) in [
            (&[128, 0][..], Issue::NonMinimal),
            (&[], Issue::Truncated),
            (&[255; 19], Issue::Overflow),
        ] {
            let mut cursor = input;
            assert_eq!(consume_u128(&mut cursor), Err(issue));
            assert_eq!(input, cursor);
        }
    }

    #[test]
    fn decoder_refusals_keep_the_cursor_and_report_the_specific_issue() {
        for (input, reason) in [
            (&[128][..], "it ends inside a number"),
            (&[128, 0], "a number is not minimal"),
            (&[255; 19], "a number exceeds its width"),
        ] {
            let mut cursor = input;
            assert_eq!(read(&mut cursor, |reason| reason), Err(reason));
            assert_eq!(cursor, input);
            assert_eq!(read_u128(&mut cursor, |reason| reason), Err(reason));
            assert_eq!(cursor, input);
        }
    }

    #[test]
    fn malformed_fields_are_refused_without_advancing() {
        for (input, issue) in [
            (&[128, 0][..], Issue::NonMinimal),
            (&[255, 128, 0], Issue::NonMinimal),
            (&[128, 128, 128, 128, 128, 128, 128, 128, 128, 2], Issue::Overflow),
            (&[255; 10], Issue::Overflow),
        ] {
            let mut cursor = input;
            assert_eq!(consume(&mut cursor), Err(issue));
            assert_eq!(input, cursor);
        }
    }
}
