//! Future-frame size budget assertions for hot writer commit-dispatch and append paths.
//!
//! Keeps hot commit submission, group decision, burst orchestration, and log-append futures
//! bounded so accidental stack-frame bloat cannot silently regress latency or stack usage.

use std::future::Future;

use super::{
    AppendAuthority, Control, GuardedWrite, Observations, RevocationPoll, Submission,
    TransactionOrder, Work, WriterCore, WriterHandle, Writes,
    append::{Append, Authority, Prepared},
    decisions::DecisionInput,
    submission::{Turn, burst},
};
use rtdb_keys::claims::ClaimVerifier;
use rtdb_log::append_capacity::AppendKind;
use rtdb_typed::submit::{Submit, SubmitGrant, SubmitSeal};
use rtdb_value::labels::DecisionVisibility;
use tokio::sync::mpsc;

fn check_future_budget<A, F: Future>(
    _build: impl FnOnce(A) -> F,
    name: &str,
    max_bytes: usize,
    violations: &mut Vec<String>,
) {
    let size = std::mem::size_of::<F>();
    eprintln!("FUTURE_SIZE {name} = {size} bytes (ceiling {max_bytes})");
    if size > max_bytes {
        violations.push(format!(
            "{name} future frame is {size} bytes, exceeding budget of {max_bytes} bytes"
        ));
    }
}

#[test]
fn hot_writer_commit_and_append_futures_stay_within_size_budgets() {
    let mut violations = Vec::new();
    check_future_budget(
        |(handle, req): (&WriterHandle, GuardedWrite)| handle.transact(req),
        "writer::WriterHandle::transact",
        57_344,
        &mut violations,
    );
    check_future_budget(
        |(handle, epoch, principal, submit, seal, grant, visibility): (
            &WriterHandle,
            u64,
            [u8; 32],
            Submit,
            SubmitSeal,
            Option<SubmitGrant>,
            DecisionVisibility,
        )| handle.adapter_submit(epoch, principal, submit, seal, grant, visibility),
        "writer::WriterHandle::adapter_submit",
        57_344,
        &mut violations,
    );
    check_future_budget(
        |(writes, epoch, append): (&mut Writes<'_>, AppendAuthority, Append)| {
            writes.commit_one(epoch, append)
        },
        "writer::Writes::commit_one",
        6_656,
        &mut violations,
    );
    check_future_budget(
        |(writes, epoch, appends): (&mut Writes<'_>, AppendAuthority, Vec<Append>)| {
            writes.commit_group(epoch, appends)
        },
        "writer::Writes::commit_group",
        128,
        &mut violations,
    );
    check_future_budget(
        |(authority, writes, reserve): (&mut Authority, Vec<Append>, u64)| {
            authority.prepare(writes, reserve)
        },
        "writer::append::Authority::prepare",
        30_720,
        &mut violations,
    );
    check_future_budget(
        |(authority, batch, kind): (&Authority, Prepared, AppendKind)| {
            authority.send(batch, kind)
        },
        "writer::append::Authority::send",
        4_096,
        &mut violations,
    );
    check_future_budget(
        |(writes, request, order, claims, prefetched, premises): (
            &mut Writes<'_>,
            &GuardedWrite,
            TransactionOrder<'_>,
            &dyn ClaimVerifier,
            Option<super::Prefetched>,
            rtdb_tx::adapter::FreshPremises,
        )| writes.decide_one(request, order, claims, prefetched, premises),
        "writer::Writes::decide_one",
        98_304,
        &mut violations,
    );
    check_future_budget(
        |(writes, requests): (&mut Writes<'_>, Vec<DecisionInput<'_>>)| {
            writes.decide_group(requests)
        },
        "writer::Writes::decide_group",
        81_920,
        &mut violations,
    );
    check_future_budget(
        |(database, status, input, barrier, controls, pending, revocations, first, turn): (
            &mut WriterCore,
            &Observations,
            &mut mpsc::Receiver<Submission>,
            &mut Option<Submission>,
            &mut mpsc::Receiver<Control>,
            &mut Option<Control>,
            &mut RevocationPoll,
            Work,
            Turn<'_>,
        )| burst(database, status, input, barrier, controls, pending, revocations, first, turn),
        "writer::submission::burst",
        143_360,
        &mut violations,
    );
    assert!(violations.is_empty(), "Future-size budget violations:\n{}", violations.join("\n"));
}
