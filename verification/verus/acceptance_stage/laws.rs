use crate::stage_binding::{checked_journal_fields, stage_coordinates};
use vstd::prelude::*;

verus! {

fn stage_preserves_admitted_coordinates_and_certificate(
    source: i64,
    replica: i64,
    ordered_at: i64,
    upper: i64,
    cutoff: i64,
    before: i64,
    digest: &[u8; 32],
)
    requires
        0 < replica,
        0 < upper < cutoff,
        ordered_at < cutoff <= before,
{
    let Some(coordinates) = stage_coordinates(Some(source), Some(ordered_at), Some(upper), Some(cutoff)) else {
        assert(false);
        return;
    };
    let matches = coordinates.binds_outcome(Some(true), Some(replica), source, false);
    assert(matches);
    let bytes: &[u8] = digest;
    let Ok(Some((sealed_cutoff, sealed_digest))) = checked_journal_fields(coordinates.cutoff, Some(before), Some(bytes)) else {
        assert(false);
        return;
    };
    assert(sealed_cutoff == before);
    assert(sealed_digest@ == digest@);
}

}
