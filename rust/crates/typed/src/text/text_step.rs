//! Text cursor accumulation, corpus coverage, expansion charges and posting layout.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn key_only_rule(terms: usize, dictionary: usize, documents: usize, every: bool) -> bool {
    terms == 0 && dictionary == 0 && (documents == 0 || !every)
}

pub open spec fn extend_coverage_rule(previous: bool, includes_documents: bool) -> bool {
    previous || includes_documents
}

pub open spec fn scoring_union_rule(literal: bool, pattern: bool) -> bool {
    literal || pattern
}

pub open spec fn score_term_rule(documents: i128, scoring: bool) -> bool {
    documents > 0 && scoring
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 as int + (if out.1 { u64::MAX as int + 1 } else { 0 })
        == previous as int + next as int + (if carry { 1int } else { 0int }),
))]
pub(crate) fn digest_limb(previous: u64, next: u64, carry: bool) -> (u64, bool) {
    let wide = previous as u128 + next as u128 + if carry { 1u128 } else { 0u128 };
    let base = u64::MAX as u128 + 1;
    if wide >= base { ((wide - base) as u64, true) } else { (wide as u64, false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> key_only_rule(terms, dictionary, documents, every),
))]
pub(crate) fn key_only(terms: usize, dictionary: usize, documents: usize, every: bool) -> bool {
    terms == 0 && dictionary == 0 && (documents == 0 || !every)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> extend_coverage_rule(previous, includes_documents),
))]
pub(crate) fn extend_coverage(previous: bool, includes_documents: bool) -> bool {
    previous || includes_documents
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires encoded >= 2,
    ensures out + 2 == encoded,
))]
pub(crate) fn prefix_length(encoded: usize) -> usize {
    encoded - 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires header as int + token as int <= usize::MAX,
    ensures out as int == header as int + token as int,
))]
pub(crate) fn term_bytes(header: usize, token: usize) -> u64 {
    (header + token) as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 * prefix as int + header as int <= u64::MAX,
    ensures out as int == 2 * prefix as int + header as int,
))]
pub(crate) fn range_bytes(prefix: u64, header: u64) -> u64 {
    2 * prefix + header
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if 2 * bytes as int <= u64::MAX { 2 * bytes as int } else { u64::MAX as int },
))]
pub(crate) fn place_endpoints(bytes: u64) -> u64 {
    bytes.saturating_mul(2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> scoring_union_rule(literal, pattern),
))]
pub(crate) fn scoring_union(literal: bool, pattern: bool) -> bool {
    literal || pattern
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> score_term_rule(documents, scoring),
))]
pub(crate) fn score_term(documents: i128, scoring: bool) -> bool {
    documents > 0 && scoring
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) <==> payload < 16,
        out matches Some(n) ==> n + 16 == payload,
))]
pub(crate) fn posting_fields(payload: usize) -> Option<usize> {
    if payload < 16 { None } else { Some(payload - 16) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (from, 0i64, 0u64, 0u64),
))]
pub(crate) fn staged_order(from: i64) -> (i64, i64, u64, u64) {
    (from, 0, 0, 0)
}
