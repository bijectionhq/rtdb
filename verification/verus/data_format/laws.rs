// The data file format rule (Lean `RTDB.Recovery.CanonicalPages.formatOf`): what every reader of a persisted data
// file (`event_file` open, buffer and reader sniffing, the erasure patcher, the page reader) relies on.
use crate::magic::{detect_format, names_arrow, names_parquet};
use crate::table_keys::DataFormat;
use vstd::prelude::*;

verus! {

/// A file shorter than four bytes names no format: it is refused, never read as Arrow.
pub fn a_short_file_is_refused(lead: &[u8])
    requires lead@.len() < 4,
{
    let format = detect_format(lead);
    assert(format matches None);
}

/// Bytes that start with neither magic name no format.
pub fn an_unknown_magic_is_refused(lead: &[u8])
    requires !names_parquet(lead@), !names_arrow(lead@),
{
    let format = detect_format(lead);
    assert(format matches None);
}

/// `PAR1` is read as Parquet.
pub fn a_parquet_magic_reads_as_parquet(lead: &[u8])
    requires names_parquet(lead@),
{
    let format = detect_format(lead);
    assert(format matches Some(DataFormat::Parquet));
}

/// `ARROW1` is read as Arrow IPC.
pub fn an_arrow_magic_reads_as_arrow(lead: &[u8])
    requires names_arrow(lead@),
{
    let format = detect_format(lead);
    assert(format matches Some(DataFormat::ArrowIpc));
}

/// No file is read by both decoders: a file read as Parquet does not start with `ARROW1`.
pub fn no_file_names_both_formats(lead: &[u8]) {
    let format = detect_format(lead);
    if let Some(DataFormat::Parquet) = format {
        assert(!names_arrow(lead@));
    }
}

}
