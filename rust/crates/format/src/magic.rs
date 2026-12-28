//! Which format a persisted data file is, read from its leading bytes: the one rule every reader decides by.
//!
//! `PAR1` names Apache Parquet and `ARROW1` names Arrow IPC. Anything else, a file shorter than four bytes
//! included, names no format and is refused: no reader guesses Arrow for bytes it cannot place. The two magics
//! differ in their first byte, so no file is read by both decoders. Lean `RTDB.Recovery.CanonicalPages.formatOf`
//! states the rule (`formatOf_short`, `formatOf_none_iff`, `magics_disjoint`); `verification/verus/data_format`
//! mounts this file, and the link area `data_format` proves the two rules equal.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_format_keys::table_keys::DataFormat;

#[cfg(verus_keep_ghost)]
verus! {
    /// `lead` starts with `PAR1`.
    // lean-link: data_format
    pub open spec fn names_parquet(lead: Seq<u8>) -> bool {
        lead.len() >= 4 && lead[0] == 80u8 && lead[1] == 65u8 && lead[2] == 82u8 && lead[3] == 49u8
    }

    /// `lead` starts with `ARROW1`.
    // lean-link: data_format
    pub open spec fn names_arrow(lead: Seq<u8>) -> bool {
        lead.len() >= 6 && lead[0] == 65u8 && lead[1] == 82u8 && lead[2] == 82u8 && lead[3] == 79u8
            && lead[4] == 87u8 && lead[5] == 49u8
    }

    /// Lean `RTDB.Recovery.CanonicalPages.formatOf`, case for case.
    // lean-link: data_format = RTDB.Recovery.CanonicalPages.formatOf
    pub open spec fn format_of(lead: Seq<u8>) -> Option<DataFormat> {
        if names_parquet(lead) {
            Some(DataFormat::Parquet)
        } else if names_arrow(lead) {
            Some(DataFormat::ArrowIpc)
        } else {
            None
        }
    }
}

/// The format the leading bytes `lead` of a data file name, or `None` when they name none (the caller refuses the
/// file).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == format_of(lead@)))]
pub fn detect_format(lead: &[u8]) -> Option<DataFormat> {
    if lead.len() >= 4 && lead[0] == 0x50 && lead[1] == 0x41 && lead[2] == 0x52 && lead[3] == 0x31 {
        Some(DataFormat::Parquet)
    } else if lead.len() >= 6
        && lead[0] == 0x41
        && lead[1] == 0x52
        && lead[2] == 0x52
        && lead[3] == 0x4F
        && lead[4] == 0x57
        && lead[5] == 0x31
    {
        Some(DataFormat::ArrowIpc)
    } else {
        None
    }
}

#[test]
fn each_magic_names_its_format_and_anything_else_names_none() {
    assert_eq!(detect_format(b"PAR1rest"), Some(DataFormat::Parquet));
    assert_eq!(detect_format(b"ARROW1\x00\x00"), Some(DataFormat::ArrowIpc));
    for refused in [&b""[..], b"PAR", b"ARROW", b"NOPE", b"ARROW2"] {
        assert_eq!(detect_format(refused), None);
    }
}
