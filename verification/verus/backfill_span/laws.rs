// Which rows of a typed table show the backfill of a column.
use crate::backfill_span::{version_bytes, BackfillSpan, WRITTEN_VERSION};
use crate::big_endian;
use crate::cut_line::{basis_spec, encode};
use crate::lex;
use vstd::prelude::*;

verus! {

/// BACKFILL-SPAN-1: the scan reads the bytes of a written basis from the version on. By their order alone, a row shows the
/// backfill exactly where it was written before the definition that added the column, and since the drop where the scan can
/// reach an earlier table of the name.
fn a_written_basis_shows_the_backfill_of_its_version(span: BackfillSpan, database: [u8; 16], version: u64)
{
    let basis = encode(database, version);
    let tests = span.bytes();
    let ghost read = basis@.skip(WRITTEN_VERSION - 1);
    proof {
        assert(basis@ == basis_spec(database@, version));
        assert(read =~= big_endian::bytes(version));
        assert(tests.pass(version_bytes(Some(version))) == span.shows(Some(version)));
        assert(tests.pass(version_bytes(None)) == span.shows(None));
    }
    assert(tests.pass(Some(read)) == (version < span.added && (span.dropped matches Some(dropped) ==> dropped <= version)));
    assert(tests.pass(None) == (span.dropped is None));
}

}
