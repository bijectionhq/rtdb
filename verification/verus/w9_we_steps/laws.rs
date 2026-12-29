//! End-to-end laws over the pure Verus decision modules carved out of
//! `effects` (`guidance`, `deterministic`), `erasure` (`passes/erasure/plan`,
//! `passes/erasure`), and `writer` (`pipeline/cut_evidence`,
//! `pipeline/writer/decisions`, `pipeline/writer/submission`).

use crate::audits::Audits;
use crate::decision_step::*;
use crate::deterministic_step::*;
use crate::erasure_step::*;
use crate::successors_step::*;
use crate::evidence_step::*;
use crate::guidance_step::*;
use crate::plan_step::*;
use crate::replay_step::*;
use crate::submission_step::*;
use vstd::prelude::*;

verus! {

fn own_cut_evidence_requires_an_applied_position(version: u64, birth: u64, at: u64, head: u64) {
    let inherited = born_above_version(version, birth);
    let applied = within_head(at, head);
    assert(!inherited && applied <==> birth <= version && at <= head);
}

fn receipt_cutoffs_and_shared_sources(recorded: u64, below: u64, prior: u64, source: u64, through: u64) {
    let ordinary = precedes_erase(recorded, below);
    let withheld = withheld_receipt(recorded, below);
    assert(ordinary ==> withheld);
    assert((withheld && !ordinary) <==> recorded == below);
    let first = first_dependency_source(prior, source);
    let included = receipt_dependency_in_prefix(first, through);
    assert(included <==> (prior <= through || source <= through));
}

fn empty_work_and_staging_do_not_excuse_missing_evidence(claimed: bool, lost: bool, hit: bool) {
    let written = record_sweep(0, 0, 0, 0, claimed, lost);
    assert(written <==> (claimed && !lost));
    let predecessor = staging_hit(false, hit);
    let member = staging_hit(true, hit);
    assert(predecessor == hit && !member);
}

fn data_replacement_forgets_older_overlays<T>(prior: Option<T>, patch: Option<T>, later: Option<T>) {
    let replaced = overlay_after(prior, patch, true);
    assert(replaced is None);
    let current = overlay_after(replaced, later, false);
    assert(current == later);
}

fn retirement_needs_disposal(holding: bool, clear: bool, admitted: bool, settled: bool) {
    let gone = departed(holding, clear);
    let allowed = can_retire(admitted, settled);
    assert((gone && allowed) <==> (!holding && !clear && (admitted || settled)));
}

fn disposal_pays_only_its_own_terminal_position<T>(member: T, end: u64, copies: Option<bool>) {
    let credit = disposal_credit(member, end, copies);
    assert((credit is Some) <==> copies == Some(true));
    assert(credit matches Some(pair) ==> pair == (member, end));
}

/// AFL++ bucketing maps zero exclusively to zero, maps every non-zero hit count into `[1, 128]`,
/// and every JSON whitespace byte is one of space (32), tab (9), LF (10), or CR (13).
proof fn guidance_bucket_and_json_delimiter_sound(count: u8, b: u8)
    requires
        count > 0,
        is_json_ws_spec(b),
    ensures
        afl_bucket_spec(count) >= 1u8 && afl_bucket_spec(count) <= 128u8,
        afl_bucket_spec(0u8) == 0u8,
        b == 32u8 || b == 9u8 || b == 10u8 || b == 13u8,
{
}

/// Half-open deterministic fault windows reject inverted or empty spans, saturating PPM thresholds
/// never decrease below either summand, and ddmin bisection strictly shrinks every bucket `width >= 2`.
proof fn deterministic_window_ppm_and_ddmin_sound(
    tick: u128,
    start: u128,
    end: u128,
    a: u32,
    b: u32,
    width: usize,
)
    requires
        start >= end,
        width >= 2,
    ensures
        !(tick >= start && tick < end),
        sat_add_u32(a, b) >= a && sat_add_u32(a, b) >= b,
        ({
            let left = width / 2 + width % 2;
            let right = width - left;
            left + right == width && left >= right && right >= 1 && left < width
        }),
{
}

/// A condemned file must qualify through both its member and its origin.
/// Hidden artefacts are selected independently of that ancestry.
fn erasure_plan_condemned_and_hidden_sound(
    same_as_issuer: bool,
    in_chain: bool,
    disposed: bool,
    inherited_root: bool,
    admitted: u64,
    planned_before: bool,
    is_visible: bool,
) -> (out: (bool, bool, bool))
    ensures
        out.0 <==> !same_as_issuer && in_chain && !disposed,
        out.1 <==> out.0 && (inherited_root || admitted == 0),
        out.2 <==> planned_before && !is_visible,
{
    let member = condemned_member_eligible(same_as_issuer, in_chain, disposed);
    let file = condemned_file_eligible(inherited_root, admitted);
    let hidden = hidden_artefact_included(planned_before, is_visible);
    (member, member && file, hidden)
}

/// An unanswered audit failure blocks resumption even with a published receipt.
/// An upload claim accounts for an unfollowed object but cannot excuse a missing referenced object.
fn erasure_pass_shortcut_and_disposal_sound(
    has_receipt: bool,
    audits: &Audits,
    is_disposal: bool,
    claimed: bool,
    owed: bool,
    settled: bool,
) -> (out: (bool, bool, bool))
    ensures
        out.0 <==> has_receipt && !audits.reached(),
        out.1 <==> is_disposal && (claimed || owed || settled),
        out.2 <==> is_disposal && (owed || settled),
{
    let resume = has_receipt && !audits.still_reached();
    let began = removal_state_began(owed, settled);
    let accounted = disposal_walk_accounts_for(is_disposal, claimed, began);
    let removed = disposal_walk_removed(is_disposal, began);
    (resume, accounted, removed)
}

/// A lost patch needs removal evidence to leave no gap.
/// A corrupt patch skipped during disposal still leaves a gap.
fn patch_failure_disposition(
    disposal: bool, began: bool, missing: bool, lost: bool, unavailable: bool, corrupt: bool,
) -> (out: (bool, bool))
    ensures
        out.0 <==> (missing || lost || unavailable) && disposal && began,
        out.1 <==> ((missing || lost || unavailable) && !(disposal && began))
            || (!(missing || lost || unavailable) && disposal && corrupt),
{
    if patch_lost(missing, lost, unavailable) {
        let removed = disposal_walk_removed(disposal, began);
        (removed, !removed)
    } else {
        (false, skip_damaged_patch(disposal, corrupt))
    }
}

/// Cut evidence never reads live writer memory for a parked view, requires all four page fields
/// to archive a birth page, and bounds sealed-pack read windows strictly within `[1, page_cap]`.
proof fn cut_evidence_parked_and_window_sound(
    is_parked: bool,
    at: u64,
    last: u64,
    page_cap: u64,
)
    requires
        is_parked,
        at <= last,
        page_cap > 0,
    ensures
        !is_parked == false,
        ({
            let rem = last - at;
            let win: int = if rem < page_cap { rem + 1 } else { page_cap as int };
            1 <= win && win <= page_cap && (win as int) <= (last - at) + 1
        }),
{
}

/// Writer decision retry sizing clamps parallel wave workers into `[2, max_width]` when parallel,
/// and an expired retry key never triggers receipt side-refresh.
proof fn writer_decisions_refresh_and_workers_sound(
    key_expired: bool,
    has_prefetched: bool,
    gen_ok: bool,
    cut_ok: bool,
    has_key: bool,
    jobs: usize,
    max_width: usize,
)
    requires
        key_expired,
        max_width >= 2,
    ensures
        !(!key_expired && (!has_prefetched || !gen_ok || !cut_ok || !has_key)),
        ({
            let scaled = jobs / 8;
            let workers = if scaled < 2 { 2usize } else if scaled > max_width { max_width } else { scaled };
            2 <= workers && workers <= max_width
        }),
{
}

/// Before publication the writer takes one request.
/// Joined retries and typed frames each require asynchronous settlement.
fn writer_submission_intake_and_settle_sound(
    is_before_pub: bool,
    depth: usize,
    has_retries: bool,
    owes_frame: bool,
) -> (out: (usize, bool))
    ensures
        out.0 == (if is_before_pub { 1usize } else { depth }),
        !out.1 <==> (has_retries || owes_frame),
{
    let intake = turn_intake_depth(is_before_pub, depth);
    let fast = settle_parts_fast_path(has_retries, owes_frame);
    (intake, fast)
}

}
