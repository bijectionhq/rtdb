use crate::stage_journal::checked_journal_fields;
use vstd::prelude::*;

verus! {

fn the_stage_preserves_the_admitted_journal_pair(stage_cutoff: i64, before: i64, digest: &[u8; 32])
    requires
        before >= stage_cutoff,
{
    let bytes: &[u8] = digest;
    let checked = checked_journal_fields(stage_cutoff, Some(before), Some(bytes));
    let Ok(Some((sealed_cutoff, sealed_digest))) = checked else {
        assert(false);
        return;
    };
    assert(sealed_cutoff == before);
    assert(sealed_digest@ == digest@);
}

}
