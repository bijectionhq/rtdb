//! Deterministic identity corpus and range expectations, independent of the encoded bytes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let a = state ^ (state << 13u64);
        let b = a ^ (a >> 7u64);
        b ^ (b << 17u64)
    },
))]
pub(super) fn next_word(state: u64) -> u64 {
    let left = state ^ (state << 13);
    let right = left ^ (left >> 7);
    right ^ (right << 17)
}

pub(super) enum Kind {
    Text,
    Keyword,
    Integer,
    Uuid,
    Binary,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if word % 5 == 0 { Kind::Text }
        else if word % 5 == 1 { Kind::Keyword }
        else if word % 5 == 2 { Kind::Integer }
        else if word % 5 == 3 { Kind::Uuid }
        else { Kind::Binary }),
))]
pub(super) fn draw_kind(word: u64) -> Kind {
    match word % 5 {
        0 => Kind::Text,
        1 => Kind::Keyword,
        2 => Kind::Integer,
        3 => Kind::Uuid,
        _ => Kind::Binary,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 4, out == word % 5,
))]
pub(super) fn short_length(word: u64) -> u64 {
    word % 5
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 4,
    ensures out == ((word >> ((8 * index) as u64)) as u8),
))]
pub(super) fn short_byte(word: u64, index: u64) -> u8 {
    (word >> (8 * index)) as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 128, out == byte % 128,
))]
pub(super) fn ascii_byte(byte: u8) -> u8 {
    byte % 0x80
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 1000, out == word % 1000,
))]
pub(super) fn keyword_suffix(word: u64) -> u64 {
    word % 1000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((word as i64) >> ((distance % 64) as u64)),
))]
pub(super) fn draw_integer(word: u64, distance: u64) -> i64 {
    (word as i64) >> (distance % 64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_type && ascending),
))]
pub(super) fn valid_bounds(same_type: bool, ascending: bool) -> bool {
    ascending && same_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at_or_above && below_end != Some(false)),
))]
pub(super) fn in_range(at_or_above: bool, below_end: Option<bool>) -> bool {
    match below_end {
        Some(below) => at_or_above && below,
        None => at_or_above,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (width > 0),
))]
pub(super) fn include_keyword(width: usize) -> bool {
    width != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == high as int * 18446744073709551616 + low as int,
))]
pub(super) fn uuid_word(high: u64, low: u64) -> u128 {
    (high as u128) * 18446744073709551616 + low as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (column@.len() == 3 && column@[0] == 95 && column@[1] == 105 && column@[2] == 100),
))]
pub(super) fn reserved_partition(column: &[u8]) -> bool {
    column.len() == 3 && column[0] == b'_' && column[1] == b'i' && column[2] == b'd'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (by_key && !by_id),
))]
pub(super) fn key_placement(by_key: bool, by_id: bool) -> bool {
    by_key && !by_id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 16,
    ensures out == (if index < 8 { base@[index as int] } else { digest@[index - 8] }),
))]
pub(super) fn derived_byte(base: &[u8; 16], digest: &[u8; 12], index: usize) -> u8 {
    if index < 8 { base[index] } else { digest[index - 8] }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 16,
    ensures out == (if index < 4 { place@[index as int] } else { home@[index - 4] }),
))]
pub(super) fn placed_byte(place: &[u8; 4], home: &[u8; 16], index: usize) -> u8 {
    if index < 4 { place[index] } else { home[index - 4] }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match *id {
        super::EntityId::String(_) => 0u8,
        super::EntityId::Keyword(_) => 1u8,
        super::EntityId::Integer(_) => 2u8,
        super::EntityId::Uuid(_) => 3u8,
        super::EntityId::Binary(_) => 4u8,
    }),
))]
pub(super) fn entity_tag(id: &super::EntityId) -> u8 {
    match id {
        super::EntityId::String(_) => 0,
        super::EntityId::Keyword(_) => 1,
        super::EntityId::Integer(_) => 2,
        super::EntityId::Uuid(_) => 3,
        super::EntityId::Binary(_) => 4,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tag <= 4 && (tag == 2 ==> width == 8) && (tag == 3 ==> width == 16)),
))]
pub(super) fn payload_width(tag: u8, width: usize) -> bool {
    match tag {
        2 => width == 8,
        3 => width == 16,
        _ => tag <= 4,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (payload@.len() == 8 && (payload@[0] < 128) == (value < 0)),
))]
pub(super) fn biased_sign(value: i64, payload: &[u8]) -> bool {
    payload.len() == 8 && (payload[0] >= 128) == (value >= 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tag < 5,
    ensures out.0 == tag, out.1 == tag + 1,
))]
pub(super) fn tag_bounds(tag: u8) -> (u8, u8) {
    (tag, tag + 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (actual == requested && requested <= 4),
))]
pub(super) fn tag_member(actual: u8, requested: u8) -> bool {
    requested < 5 && requested == actual
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (open == above && bounded == (above && below)),
))]
pub(super) fn range_membership(above: bool, below: bool, bounded: bool, open: bool) -> bool {
    open == in_range(above, None) && bounded == in_range(above, Some(below))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == number as int + 9223372036854775808,
))]
pub(super) fn integer_rank(number: i64) -> u64 {
    (number as i128 - i64::MIN as i128) as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 8,
    ensures out == ((word >> ((56 - 8 * index) as usize)) as u8),
))]
pub(super) fn network_octet(word: u64, index: usize) -> u8 {
    (word >> ((7 - index) * 8)) as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tag <= 1 ==> utf8),
))]
pub(super) fn text_decodable(tag: u8, utf8: bool) -> bool {
    tag > 1 || utf8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tag <= 4 && (tag <= 1 ==> utf8)
        && (tag == 2 ==> width == 8) && (tag == 3 ==> width == 16)),
))]
pub(super) fn handle_decodable(tag: u8, width: usize, utf8: bool) -> bool {
    payload_width(tag, width) && text_decodable(tag, utf8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (decoded == (length == 16) && invalid_iid == (length != 16)),
))]
pub(super) fn iid_slice_result(length: usize, decoded: bool, invalid_iid: bool) -> bool {
    if length == 16 { decoded && !invalid_iid } else { !decoded && invalid_iid }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == (row < count) && past_end == (row >= count)),
))]
pub(super) fn iid_row_result(count: usize, row: u32, found: bool, past_end: bool) -> bool {
    if (row as usize) < count { found && !past_end } else { !found && past_end }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 8,
    ensures out == (bytes@[index as int] == ((cell >> ((56 - 8 * index) as usize)) as u8)),
))]
pub(super) fn iid_cell_matches(cell: u64, bytes: &[u8; 16], index: usize) -> bool {
    network_octet(cell, index) == bytes[index]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (accepted == ascending && refused == !ascending),
))]
pub(super) fn encoded_bounds_result(ascending: bool, accepted: bool, refused: bool) -> bool {
    if ascending { accepted && !refused } else { refused && !accepted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (accepted == (low == high && ascending) && refused == (low != high || !ascending)),
))]
pub(super) fn typed_bounds_result(low: u8, high: u8, ascending: bool, accepted: bool, refused: bool) -> bool {
    encoded_bounds_result(valid_bounds(low == high, ascending), accepted, refused)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (start_matches && (match end_matches { None => open, Some(ok) => !open && ok })),
))]
pub(super) fn encoded_endpoints(open: bool, start_matches: bool, end_matches: Option<bool>) -> bool {
    start_matches && if open { end_matches.is_none() } else { end_matches == Some(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (includes_start && includes_end == open),
))]
pub(super) fn endpoint_membership(open: bool, includes_start: bool, includes_end: bool) -> bool {
    includes_start && (if open { includes_end } else { !includes_end })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (whole == (left || right) && !(left && right)),
))]
pub(super) fn split_membership(whole: bool, left: bool, right: bool) -> bool {
    if left { whole && !right } else { whole == right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below == !at_or_above && suffix == at_or_above),
))]
pub(super) fn complementary_ranges(at_or_above: bool, below: bool, suffix: bool) -> bool {
    below != suffix && suffix == at_or_above
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (kept > 0 && tag <= 4 && (tag == 2 ==> kept == 9) && (tag == 3 ==> kept == 17)),
))]
pub(super) fn prefix_shape(tag: u8, kept: usize) -> bool {
    kept != 0 && payload_width(tag, kept - 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (kept > 0 && ((tag <= 1 && utf8) || (tag == 2 && kept == 9)
        || (tag == 3 && kept == 17) || tag == 4)),
))]
pub(super) fn prefix_decodable(tag: u8, kept: usize, utf8: bool) -> bool {
    prefix_shape(tag, kept) && text_decodable(tag, utf8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (decoded == (if valid { Some(tag) } else { None }) && invalid_handle == !valid),
))]
pub(super) fn prefix_result(valid: bool, tag: u8, decoded: Option<u8>, invalid_handle: bool) -> bool {
    if valid { decoded == Some(tag) && !invalid_handle } else { decoded.is_none() && invalid_handle }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (less == (kept < length) && equal == (kept == length)),
))]
pub(super) fn prefix_order(kept: usize, length: usize, less: bool, equal: bool) -> bool {
    (less, equal) == (length > kept, length == kept)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (accepted == (kept < length) && refused == (length <= kept)),
))]
pub(super) fn prefix_interval(kept: usize, length: usize, accepted: bool, refused: bool) -> bool {
    encoded_bounds_result(kept < length, accepted, refused)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix_low && !prefix_high && !full_low && full_high),
))]
pub(super) fn prefix_partition(prefix_low: bool, prefix_high: bool, full_low: bool, full_high: bool) -> bool {
    complementary_ranges(false, prefix_low, prefix_high) && complementary_ranges(true, full_low, full_high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (encoded == kept && same_bytes && same_tag),
))]
pub(super) fn prefix_round_trip(kept: usize, encoded: usize, same_bytes: bool, same_tag: bool) -> bool {
    same_tag && same_bytes && kept == encoded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (kept == width + 1 && matches),
))]
pub(super) fn prefix_payload(kept: usize, width: usize, matches: bool) -> bool {
    kept > 0 && width == kept - 1 && matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == index % 256,
))]
pub(super) fn iid_fixture_byte(index: usize) -> u8 {
    (index % 256) as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if row == 0 { Some(255u8) } else if row == 1 { Some(0u8) } else { None }),
))]
pub(super) fn iid_fixture_row(row: u32) -> Option<u8> {
    match row { 0 => Some(u8::MAX), 1 => Some(0), _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (split == (tag <= 4 && (tag == 2 ==> width == 8) && (tag == 3 ==> width == 16))
        && decoded == (split && (tag <= 1 ==> utf8))),
))]
pub(super) fn handle_split_result(tag: u8, width: usize, split: bool, decoded: bool, utf8: bool) -> bool {
    split == payload_width(tag, width) && decoded == (split && (utf8 || tag > 1))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (invalid == !decoded && round_trip == decoded),
))]
pub(super) fn handle_refusal(decoded: bool, invalid: bool, round_trip: bool) -> bool {
    if decoded { round_trip && !invalid } else { invalid && !round_trip }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if tag == 2 { payload_in_word } else { scratch_zero }),
))]
pub(super) fn handle_word(tag: u8, scratch_zero: bool, payload_in_word: bool) -> bool {
    if tag != 2 { scratch_zero } else { payload_in_word }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(less && greater) && (left < right ==> less) && (left > right ==> greater)),
))]
pub(super) fn handle_tag_order(left: u8, right: u8, less: bool, greater: bool) -> bool {
    if left == right { !less || !greater } else { (less, greater) == (left < right, right < left) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (less == byte_less && equal == byte_equal && !(less && equal)),
))]
pub(super) fn handle_order(less: bool, equal: bool, byte_less: bool, byte_equal: bool) -> bool {
    if equal { !less && byte_equal && !byte_less } else { !byte_equal && less == byte_less }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (typed == (if same { Some(bounded) } else { None })),
))]
pub(super) fn typed_projection(same: bool, bounded: bool, typed: Option<bool>) -> bool {
    match typed { Some(member) => same && member == bounded, None => !same }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below == (actual < cut) && inside == (actual == cut && cut <= 4) && above == (actual > cut)),
))]
pub(super) fn tag_partition(actual: u8, cut: u8, below: bool, inside: bool, above: bool) -> bool {
    (below, inside, above) == (actual < cut, tag_member(actual, cut), cut < actual)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (accepted == (kept < full) && contains_full == (if kept < full { Some(false) } else { None })),
))]
pub(super) fn prefix_raw_cut(kept: usize, full: usize, accepted: bool, contains_full: Option<bool>) -> bool {
    if kept >= full { !accepted && contains_full.is_none() } else { accepted && contains_full == Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (texts == 15 && keywords + 1 == texts && integers == 21 && uuids == 4 && binaries == 9),
))]
pub(super) fn boundary_counts(texts: usize, keywords: usize, integers: usize, uuids: usize, binaries: usize) -> bool {
    (texts, keywords, integers, uuids, binaries) == (15, 14, 21, 4, 9)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (selector % 5 == 2 || selector % 5 == 3),
))]
pub(super) fn draw_pair(selector: u64) -> bool {
    match draw_kind(selector) {
        Kind::Integer | Kind::Uuid => true,
        Kind::Text | Kind::Keyword | Kind::Binary => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if selector % 5 == 2 || selector % 5 == 3 { second } else { first }),
))]
pub(super) fn draw_state(selector: u64, first: u64, second: u64) -> u64 {
    if draw_pair(selector) { second } else { first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (actual == selector % 5 && width == (if actual == 1 {
            if first % 1000 < 10 { 2int } else if first % 1000 < 100 { 3int } else { 4int }
        } else if actual == 2 { 8int } else if actual == 3 { 16int } else { (first % 5) as int })),
))]
pub(super) fn draw_shape(selector: u64, first: u64, actual: u8, width: usize) -> bool {
    (actual as u64) == selector % 5 && match actual {
        1 => width == draw_keyword_width(first),
        2 | 3 => payload_width(actual, width),
        _ => width == short_length(first) as usize,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (fixed + draws == total && fixed == 63),
))]
pub(super) fn corpus_extent(fixed: usize, draws: usize, total: usize) -> bool {
    fixed == 63 && total >= fixed && total - fixed == draws
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (index < 63 && actual == (if index < 21 { 2u8 } else if index < 50 {
            if index == 21 || index % 2 == 0 { 0u8 } else { 1u8 }
        } else if index < 54 { 3u8 } else { 4u8 })),
))]
pub(super) fn corpus_tag(index: usize, actual: u8) -> bool {
    if index < 21 { actual == 2 }
    else if index == 21 { actual == 0 }
    else if index < 50 { (actual as usize) == index % 2 }
    else if index < 54 { actual == 3 }
    else { index < 63 && actual == 4 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if word % 1000 < 10 { 2int } else if word % 1000 < 100 { 3int } else { 4int }),
))]
pub(super) fn draw_keyword_width(word: u64) -> usize {
    let suffix = keyword_suffix(word);
    if suffix >= 100 { 4 } else if suffix >= 10 { 3 } else { 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 4,
    ensures out == {
        let byte = (word >> ((8 * index) as u64)) as u8;
        if text { (byte % 128) as u8 } else { byte }
    },
))]
pub(super) fn draw_short_octet(word: u64, index: usize, text: bool) -> u8 {
    let raw = short_byte(word, index as u64);
    if text { ascii_byte(raw) } else { raw }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 16,
    ensures out == (if index < 8 { (first >> ((56 - 8 * index) as usize)) as u8 }
        else { (second >> ((120 - 8 * index) as usize)) as u8 }),
))]
pub(super) fn draw_uuid_octet(first: u64, second: u64, index: usize) -> u8 {
    if index < 8 { network_octet(first, index) } else { network_octet(second, index - 8) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 8,
    ensures out == {
        let number = (first as i64) >> ((second % 64) as u64);
        let rank = (number as int + 9223372036854775808) as u64;
        (rank >> ((56 - 8 * index) as usize)) as u8
    },
))]
pub(super) fn draw_integer_octet(first: u64, second: u64, index: usize) -> u8 {
    network_octet(integer_rank(draw_integer(first, second)), index)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset < 3,
    ensures out == 48 + (if offset == 0 { word % 10 } else if offset == 1 { (word / 10) % 10 }
        else { (word / 100) % 10 }),
))]
pub(super) fn draw_keyword_octet(word: u64, offset: usize) -> u8 {
    let divisor = match offset { 0 => 1, 1 => 10, _ => 100 };
    48 + ((word / divisor) % 10) as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < width, width <= 4,
    ensures out == (if index == 0 { 107int } else if index + 1 == width { 48 + word % 10 }
        else if index + 2 == width { 48 + (word / 10) % 10 } else { 48 + (word / 100) % 10 }),
))]
pub(super) fn draw_keyword_byte(word: u64, width: usize, index: usize) -> u8 {
    if index == 0 { b'k' } else { draw_keyword_octet(word, width - index - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (index < 63 && (index < 21 ==> width == 8) && (21 <= index && index < 50 ==> width <= 4)
        && (50 <= index && index < 54 ==> width == 16) && (54 <= index ==> width <= 2)),
))]
pub(super) fn boundary_width(index: usize, width: usize) -> bool {
    if index < 21 { width == 8 }
    else if index < 50 { width <= 4 }
    else if index < 54 { width == 16 }
    else { index < 63 && width <= 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tag <= 4 && total == draws + (if tag == 0 { 15int } else if tag == 1 { 14int }
        else if tag == 2 { 21int } else if tag == 3 { 4int } else { 9int })),
))]
pub(super) fn corpus_count(tag: u8, draws: usize, total: usize) -> bool {
    let fixed = match tag { 0 => 15, 1 => 14, 2 => 21, 3 => 4, 4 => 9, _ => return false };
    total >= draws && total - draws == fixed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if width == 16 { None } else { Some(width as u64) }),
))]
pub(super) fn iid_error_length(width: usize) -> Option<u64> {
    if width != 16 { Some(width as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (start <= end && end == start + 16 && end <= size),
))]
pub(super) fn iid_window(size: usize, start: usize, end: usize) -> bool {
    end <= size && end >= start && end - start == 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= 16, index < 16,
    ensures out == start + index,
))]
pub(super) fn iid_window_byte(start: usize, index: usize) -> u8 {
    iid_fixture_byte(start + index)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 15,
    ensures out == (left@[index + 1] == right@[index as int]),
))]
pub(super) fn iid_overlap(left: &[u8; 16], right: &[u8; 16], index: usize) -> bool {
    left[index + 1] == right[index]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((first < second) == less && (first == second) == equal && (first > second) == greater),
))]
pub(super) fn iid_window_order(first: usize, second: usize, less: bool, equal: bool, greater: bool) -> bool {
    match (less, equal, greater) {
        (true, false, false) => first < second,
        (false, true, false) => first == second,
        (false, false, true) => first > second,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 16,
    ensures out == (derived@[index as int] ==
        (if index < 8 { base@[index as int] } else { source@[index - 8] })),
))]
pub(super) fn iid_window_derived(base: &[u8; 16], source: &[u8; 16], derived: &[u8; 16], index: usize) -> bool {
    let expected = if index >= 8 { source[index - 8] } else { base[index] };
    derived[index] == expected
}
