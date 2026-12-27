//! Consequences of combining the decisions made at different stages of a pass.

use crate::collection_w50_step::{claim_waits_spec, log_complete_spec, probe_upload_spec, release_ring_spec};
use crate::collector_w50_step::destroys_spec;
use crate::disposal_evidence_w50_step::{SweptWith, sweep_phase_spec};
use crate::swap_w50_step::{check_sections_spec, conflicts_spec};
use vstd::prelude::*;

verus! {

proof fn leased_upload_still_waits(receipt: bool, retired: bool, unopened: bool)
    requires !retired, !unopened,
    ensures
        probe_upload_spec(false, true, receipt),
        claim_waits_spec(false, true, false),
        !release_ring_spec(retired, unopened),
{
}

proof fn sweep_precedes_completion(patch: bool, progress: bool, prepared: bool)
    requires sweep_phase_spec(patch, progress) == SweptWith::Ledger,
    ensures patch, destroys_spec(false, false, true), !log_complete_spec(prepared, false),
{
}

proof fn completion_needs_review(same: bool, reviewed: bool, reached: bool)
    requires made_progress_spec(false, archive_stands_spec(true, same, true, true, true, reviewed), reached),
    ensures same, reviewed, reached,
{
}

proof fn clean_sections_do_not_release_a_dependency(whole: bool, page: bool, no_data: bool, routed: bool)
    requires check_sections_spec(no_data, routed), whole || page,
    ensures !routed, conflicts_spec(whole, page),
{
}

}
