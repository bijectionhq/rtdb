//! Future-frame size budget assertions for hot writer commit-dispatch and append paths.
//!
//! Keeps hot commit submission, group decision, burst orchestration, and log-append futures
//! bounded so accidental stack-frame bloat cannot silently regress latency or stack usage.

use std::future::Future;

use super::{
    Append, AppendAuthority, Control, GuardedWrite, Observations, RevocationPoll, Submission,
    TransactionOrder, Work, WriterCore, WriterHandle, Writes,
    append::{Authority, Prepared},
    decisions::DecisionInput,
    submission::{Turn, burst},
};
use rtdb_domain::claim::evidence::ClaimVerifier;
use rtdb_submit::submit::{Submit, SubmitGrant};
use rtdb_domain::scope::DecisionScope;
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
fn queued_writes_move_one_pointer_through_the_fifo_and_waiter_lists() {
    assert_eq!(std::mem::size_of::<Work>(), std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Submission>() < std::mem::size_of::<super::QueuedWrite>());
}

#[test]
fn hot_writer_commit_and_append_futures_stay_within_size_budgets() {
    let mut violations = Vec::new();
    check_future_budget(
        |(request, db, status): (Box<super::ports::WriterControl>, &mut WriterCore, &Observations)| request.execute(db, status),
        "writer::WriterControl::execute",
        8_192,
        &mut violations,
    );
    check_future_budget(
        |(request, db, status): (super::ports::WriterControl, &mut WriterCore, &Observations)| request.execute_remaining(db, status),
        "writer::WriterControl::execute_remaining",
        16_384,
        &mut violations,
    );
    check_future_budget(
        |(handle, req): (&WriterHandle, GuardedWrite)| handle.transact(req),
        "writer::WriterHandle::transact",
        12_288,
        &mut violations,
    );
    check_future_budget(
        |(handle, epoch, principal, submit, grant, visibility): (
            &WriterHandle,
            u64,
            [u8; 32],
            Submit,
            Option<SubmitGrant>,
            DecisionScope,
        )| handle.adapter_submit(epoch, principal, submit, grant, visibility),
        "writer::WriterHandle::adapter_submit",
        18_432,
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
        |(authority, writes): (&mut Authority, Vec<Append>)| {
            authority.prepare(writes)
        },
        "writer::append::Authority::prepare",
        8_192,
        &mut violations,
    );
    check_future_budget(
        |(authority, batch): (&Authority, Prepared)| {
            authority.send(batch)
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
            rtdb_tx_contract::premises::FreshPremises,
        )| writes.decide_one(request, order, claims, prefetched, premises),
        "writer::Writes::decide_one",
        8_192,
        &mut violations,
    );
    check_future_budget(
        |(writes, requests): (&mut Writes<'_>, Vec<DecisionInput<'_>>)| {
            writes.decide_group(requests)
        },
        "writer::Writes::decide_group",
        14_336,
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
        28_672,
        &mut violations,
    );
    assert!(violations.is_empty(), "Future-size budget violations:\n{}", violations.join("\n"));
}
