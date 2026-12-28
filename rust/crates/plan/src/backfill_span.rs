//! Which versions of a typed table show a column's backfill: those that were written before the definition that added the
//! column, and not those of a dropped table of the name. The scan tells them by the bytes of the written basis. The Verus
//! area `backfill_span` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the version begins in a written basis, counted from one: the database id fills the bytes before it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WRITTEN_VERSION: i64 = 17;

/// The versions that show the backfill of a column which the definition at `added` added.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct BackfillSpan {
    /// The newest drop of a table of the name, where the scan can reach a row of an earlier table.
    pub dropped: Option<u64>,
    pub added: u64,
}

/// The tests of the version bytes that a scanned row passes where it shows the backfill.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SpanBytes {
    /// The version is not below these bytes. A row without a version fails the test.
    pub from: Option<[u8; 8]>,
    /// The version is below these bytes. A row without a version passes where `from` asks for none.
    pub added: [u8; 8],
}

#[cfg(verus_keep_ghost)]
verus! {

impl BackfillSpan {
    /// The row shows the backfill. One without a version is older than every typed definition, and so it is of a dropped
    /// table where there was one.
    pub open spec fn shows(self, written: Option<u64>) -> bool {
        match (written, self.dropped) {
            (Some(version), Some(dropped)) => dropped <= version && version < self.added,
            (Some(version), None) => version < self.added,
            (None, dropped) => dropped is None,
        }
    }
}

impl SpanBytes {
    pub open spec fn pass(self, version: Option<Seq<u8>>) -> bool {
        match (version, self.from) {
            (Some(version), Some(from)) => !lex::before(version, from@) && lex::before(version, self.added@),
            (Some(version), None) => lex::before(version, self.added@),
            (None, from) => from is None,
        }
    }
}

pub open spec fn version_bytes(written: Option<u64>) -> Option<Seq<u8>> {
    match written { Some(version) => Some(big_endian::bytes(version)), None => None }
}

proof fn the_lower_version_comes_first(a: u64, b: u64)
    requires a < b,
    ensures lex::before(big_endian::bytes(a), big_endian::bytes(b)),
{
    let (x, y) = (big_endian::bytes(a), big_endian::bytes(b));
    assert(
        ((a >> 56u64) as u8) < ((b >> 56u64) as u8) || ((a >> 56u64) as u8 == (b >> 56u64) as u8 && (
        ((a >> 48u64) as u8) < ((b >> 48u64) as u8) || ((a >> 48u64) as u8 == (b >> 48u64) as u8 && (
        ((a >> 40u64) as u8) < ((b >> 40u64) as u8) || ((a >> 40u64) as u8 == (b >> 40u64) as u8 && (
        ((a >> 32u64) as u8) < ((b >> 32u64) as u8) || ((a >> 32u64) as u8 == (b >> 32u64) as u8 && (
        ((a >> 24u64) as u8) < ((b >> 24u64) as u8) || ((a >> 24u64) as u8 == (b >> 24u64) as u8 && (
        ((a >> 16u64) as u8) < ((b >> 16u64) as u8) || ((a >> 16u64) as u8 == (b >> 16u64) as u8 && (
        ((a >> 8u64) as u8) < ((b >> 8u64) as u8) || ((a >> 8u64) as u8 == (b >> 8u64) as u8 && (
        (a as u8) < (b as u8)))))))))))))))
    ) by (bit_vector) requires a < b;
    let at: int = if x[0] != y[0] { 0 } else if x[1] != y[1] { 1 } else if x[2] != y[2] { 2 } else if x[3] != y[3] { 3 }
        else if x[4] != y[4] { 4 } else if x[5] != y[5] { 5 } else if x[6] != y[6] { 6 } else { 7 };
    assert forall|i: int| 0 <= i < at implies x[i] == y[i] by {
        assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5 || i == 6);
    }
    assert(lex::shared(x, y, at));
    assert(lex::smaller(x, y, at));
}

/// The bytes of two versions stand as the versions do.
pub proof fn versions_stand_as_their_bytes(a: u64, b: u64)
    ensures lex::before(big_endian::bytes(a), big_endian::bytes(b)) == (a < b),
{
    lex::order(big_endian::bytes(a), big_endian::bytes(b));
    if a < b { the_lower_version_comes_first(a, b); }
    if b < a { the_lower_version_comes_first(b, a); }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BackfillSpan {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|written: Option<u64>| #[trigger] out.pass(version_bytes(written)) == self.shows(written),
    ))]
    pub fn bytes(self) -> SpanBytes {
        let from = match self.dropped { Some(dropped) => Some(big_endian::encode(dropped)), None => None };
        let out = SpanBytes { from, added: big_endian::encode(self.added) };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|written: Option<u64>| #[trigger] out.pass(version_bytes(written)) == self.shows(written) by {
                if let Some(version) = written {
                    versions_stand_as_their_bytes(version, self.added);
                    if let Some(dropped) = self.dropped { versions_stand_as_their_bytes(version, dropped); }
                }
            }
        }
        out
    }
}

/// Only a historical read can see an earlier table. Zero records no drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (before > 0 && !default_time),
    out is Some ==> out->0 == before,
))]
pub fn reachable_drop(before: u64, default_time: bool) -> Option<u64> {
    if before == 0 || default_time { None } else { Some(before) }
}

/// A missing cell identifies a pre-definition row only for a required column of the current table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (required && dropped is None),
))]
pub fn missing_means_backfill(required: bool, dropped: Option<u64>) -> bool {
    required && dropped.is_none()
}

/// Earlier tables may lack user columns that the current definition requires.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (dropped is Some && !system),
))]
pub fn may_lack_column(dropped: Option<u64>, system: bool) -> bool {
    dropped.is_some() && !system
}

/// Both historical and current columns retain their name and a per-entry charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prior + name + overhead <= usize::MAX { (prior + name + overhead) as usize } else { usize::MAX },
))]
pub(crate) fn named_bytes(prior: usize, name: usize, overhead: usize) -> usize {
    prior.saturating_add(name).saturating_add(overhead)
}

/// Retained bytes after one name in the history of a dropped table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prior + name + 128 <= usize::MAX { (prior + name + 128) as usize } else { usize::MAX },
))]
pub fn retyped_bytes(prior: usize, name: usize) -> usize {
    named_bytes(prior, name, 128)
}

/// Each backfilled column owns its name, inline representation, value and stored type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prior + name + header + 256 + value + stored <= usize::MAX {
        (prior + name + header + 256 + value + stored) as usize
    } else { usize::MAX },
))]
pub fn column_bytes(prior: usize, name: usize, header: usize, value: usize, stored: usize) -> usize {
    named_bytes(prior, name, 256).saturating_add(header)
        .saturating_add(value).saturating_add(stored)
}
