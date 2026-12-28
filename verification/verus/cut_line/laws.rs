// What a holder of a basis relies on (`rtdb_storage_encoding::coord` `Cut`, `LogCut` and `DatabaseId`).
use crate::big_endian;
use crate::cut_line::{basis_spec, decode, encode, order, order_spec};
use crate::{Lsn, Version, terminal::SuspensionFence};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// Moving the same cut to another log position cannot change what the caller names on resume.
pub fn a_suspension_survives_relocation(first: Lsn, second: Lsn, version: Version, time_micros: Option<i64>) {
    let before = SuspensionFence { at: first, version, time_micros }.told();
    let after = SuspensionFence { at: second, version, time_micros }.told();
    assert(before == after);
    assert(after.position == version.0 && after.time_micros == time_micros);
}

/// A basis reads back as the database and the version that it was written from.
pub fn a_basis_reads_back(home: [u8; 16], version: u64) {
    let refuse = || -> (out: ()) { () };
    let bytes = encode(home, version);
    let read = decode(bytes.as_slice(), refuse);
    assert(bytes@.len() == 24);
    if let Ok((read_home, read_version)) = read {
        proof {
            let (a, b) = (basis_spec(home@, version), basis_spec(read_home@, read_version));
            assert(a == b);
            assert(a.take(16) =~= home@ && b.take(16) =~= read_home@);
            assert(a.skip(16) =~= big_endian::bytes(version) && b.skip(16) =~= big_endian::bytes(read_version));
            big_endian::value_bytes(version);
            big_endian::value_bytes(read_version);
        }
        assert(read_home@ == home@ && read_version == version);
    } else {
        assert(false);
    }
}

/// An incarnation retains both its database identity and the marker on that line.
pub fn an_incarnation_reads_back(original: crate::incarnation::DatabaseIncarnation) {
    let bytes = original.bytes();
    let read = crate::incarnation::DatabaseIncarnation::from_bytes(bytes);
    proof {
        assert(bytes@.take(16) =~= original.database.0@);
        assert(bytes@.skip(16) =~= big_endian::bytes(original.marker.0));
        big_endian::value_bytes(original.marker.0);
    }
    assert(read.database.0@ == original.database.0@);
    assert(read.marker.0 == original.marker.0);
}

/// Two logs have no order, whatever their versions are.
pub fn versions_of_two_logs_have_no_order(left: u64, right: u64) {
    let found = order(false, left, right);
    assert(found is None);
}

/// Exactly one of before, at and after holds on one log, and exchanging the cuts exchanges before and after.
pub proof fn one_log_is_a_line(left: u64, right: u64)
    ensures
        order_spec(true, left, right) is Some,
        order_spec(true, left, right) == Some(Ordering::Less) <==> order_spec(true, right, left) == Some(Ordering::Greater),
        order_spec(true, left, right) == Some(Ordering::Equal) <==> left == right,
{
}

/// A cut of a longer or a shorter identity names no database.
pub fn only_sixteen_bytes_name_a_database(bytes: &[u8])
    requires bytes@.len() != 16,
{
    let named = crate::record_field::fixed::<16>(bytes);
    assert(named is None);
}

}
