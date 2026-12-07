//! The basis and raw clock carried by a successful Store read reply.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum PageBasisMatch {
    ForeignDatabaseId,
    WrongVersion,
    Exact,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is ForeignDatabaseId) <==> (expected_database_id@ != observed_database_id@),
    (out is WrongVersion) <==> (expected_database_id@ == observed_database_id@ && expected_at != observed_at),
    (out is Exact) <==> (expected_database_id@ == observed_database_id@ && expected_at == observed_at),
))]
pub(super) fn match_page_basis(
    expected_database_id: [u8; 16], expected_at: u64, observed_database_id: [u8; 16], observed_at: u64,
) -> PageBasisMatch {
    if !same_bytes(expected_database_id.as_slice(), observed_database_id.as_slice()) {
        PageBasisMatch::ForeignDatabaseId
    } else if expected_at != observed_at {
        PageBasisMatch::WrongVersion
    } else {
        PageBasisMatch::Exact
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ =~= right@)))]
fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    left == right
}

pub(super) struct Header {
    pub database_id: [u8; 16],
    pub at: u64,
    pub clock_micros: Option<i64>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.database_id@ == database_id@,
    out.at == at,
    out.clock_micros == Some(raw_clock_micros),
))]
pub(super) fn header(database_id: [u8; 16], at: u64, raw_clock_micros: i64) -> Header {
    Header { database_id, at, clock_micros: Some(raw_clock_micros) }
}
