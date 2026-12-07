use crate::{close_cut, producer, publication, visible, writer_fence};
use visible::{HeldCut, IndexedEvent};
use vstd::prelude::*;

verus! {

#[derive(Clone, Copy)]
pub(crate) struct WriterClaim {
    pub epoch: u64,
    pub assignment: [u8; 16],
    pub attempt: [u8; 16],
    pub generation: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct Handoff {
    pub incarnation: [u8; 16],
    pub operation: [u8; 16],
    pub predecessor: [u8; 16],
    pub successor: [u8; 16],
}

pub(crate) struct OrderedClose {
    pub handoff: Handoff,
    pub epoch: u64,
    pub previous: WriterClaim,
    pub final_cut: HeldCut,
    pub fenced: HeldCut,
    pub installed_fence: writer_fence::CurrentWriter,
}

pub(crate) struct ActiveSuccessor {
    pub closed: OrderedClose,
    pub confirmed: WriterClaim,
    pub claim_cut: HeldCut,
    pub reading_floor: Option<i64>,
}

pub(crate) open spec fn nonzero(id: [u8; 16]) -> bool {
    id@ != Seq::new(16, |_: int| 0u8)
}

pub(crate) open spec fn same_source(left: HeldCut, right: HeldCut) -> bool {
    left.incarnation@ == right.incarnation@ && left.generation == right.generation
}

pub(crate) open spec fn ordered_after(previous: HeldCut, later: HeldCut) -> bool {
    same_source(previous, later) && previous.position < later.position && previous.time < later.time
}

pub(crate) open spec fn exact_handoff(
    request: Handoff, current_operation: [u8; 16], current: WriterClaim,
    settled: HeldCut, fenced: HeldCut,
) -> bool {
    &&& request.incarnation@ == settled.incarnation@ && request.predecessor@ == current_operation@
    &&& nonzero(request.operation) && nonzero(request.predecessor) && nonzero(request.successor)
    &&& request.operation@ != request.predecessor@
    &&& 0 < current.epoch < u64::MAX
    &&& 0 < current.generation <= settled.position
    &&& nonzero(current.assignment) && nonzero(current.attempt)
    &&& ordered_after(settled, fenced)
}

fn publish_control<R>(receipt: R, effect: writer_fence::CurrentWriter)
    -> (out: (R, writer_fence::CurrentWriter))
    ensures out.0 == receipt && out.1 == effect,
{
    let effects = vec![effect];
    assert(effects@ =~= seq![effect]);
    let observe = |rows: &Vec<writer_fence::CurrentWriter>| -> (out: writer_fence::CurrentWriter)
        requires rows@.len() == 1,
        ensures out == rows@[0],
    { rows[0] };
    let apply = |_receipt: &R, rows: Vec<writer_fence::CurrentWriter>|
        -> (out: Result<writer_fence::CurrentWriter, ()>)
        requires rows@.len() == 1,
        ensures out == Ok(rows@[0]),
    { Ok(rows[0]) };
    let Some((accepted, installed)) = publication::publish(receipt, effects, observe, apply).ok() else {
        assert(false);
        unreached()
    };
    assert(accepted.effects == installed);
    (accepted.receipt, installed)
}

/// The native successful HandoffWriter first records the retained predecessor
/// cut and previously effective claim, then publishes its new closed epoch.
pub(crate) fn close_over_original_index(
    request: Handoff, current_operation: [u8; 16], current: WriterClaim,
    settled: HeldCut, fenced: HeldCut,
) -> (out: OrderedClose)
    requires exact_handoff(request, current_operation, current, settled, fenced),
    ensures
        out.handoff == request, out.epoch as int == current.epoch as int + 1,
        out.previous == current, out.final_cut == settled, out.fenced == fenced,
        out.installed_fence.epoch == out.epoch && out.installed_fence.generation == fenced.position
            && out.installed_fence.writer.is_none() && out.installed_fence.claim.is_none(),
{
    let next = current.epoch.checked_add(1).unwrap();
    let retained = close_cut::retains_ordered_predecessor(
        settled.position, settled.time, fenced.position, fenced.time, Some((settled.position, settled.time)),
    );
    assert(retained);
    let at = publication::receipt_position(fenced.position, false);
    assert(at == Some(fenced.position));
    let installed_fence = writer_fence::CurrentWriter { epoch: next, writer: None,
        generation: fenced.position, claim: None };
    let closed = OrderedClose { handoff: request, epoch: next, previous: current, final_cut: settled, fenced, installed_fence };
    let (recorded, stored) = publish_control(closed, installed_fence);
    assert(recorded.installed_fence == stored);
    recorded
}

pub(crate) open spec fn selected_claim(
    closed: &OrderedClose, incarnation: [u8; 16], assignment: [u8; 16],
    epoch: u64, attempt: [u8; 16], claim_cut: HeldCut,
    reading_floor: Option<i64>, sample: i64, last_reading: Option<i64>,
) -> bool {
    &&& incarnation@ == closed.handoff.incarnation@
    &&& incarnation@ == claim_cut.incarnation@
    &&& epoch == closed.epoch && epoch == closed.installed_fence.epoch && 0 < epoch
    &&& closed.installed_fence.writer.is_none() && closed.installed_fence.claim.is_none()
    &&& assignment@ == closed.handoff.successor@
    &&& nonzero(assignment) && nonzero(attempt)
    &&& ordered_after(closed.fenced, claim_cut)
    &&& match reading_floor {
        Some(floor) => 0 <= floor < sample && (last_reading matches Some(last) ==> last <= sample),
        None => true,
    }
}

/// The successful claim publishes exactly the placement assignment from
/// the current handoff. Its generation is the native claim receipt position.
/// The application predecessor and retained history are separate fields.
pub(crate) fn publish_successor_claim(
    closed: OrderedClose, incarnation: [u8; 16], assignment: [u8; 16],
    epoch: u64, attempt: [u8; 16], claim_cut: HeldCut,
    reading_floor: Option<i64>, sample: i64, last_reading: Option<i64>,
) -> (out: ActiveSuccessor)
    requires selected_claim(&closed, incarnation, assignment, epoch, attempt, claim_cut, reading_floor, sample, last_reading),
    ensures
        out.closed == closed, out.claim_cut == claim_cut, out.reading_floor == reading_floor,
        out.confirmed.generation == claim_cut.position,
        out.confirmed.epoch == closed.epoch,
        out.confirmed.assignment@ == closed.handoff.successor@,
        out.confirmed.attempt@ == attempt@,
        writer_fence::admits_store_writer_spec(incarnation@,
            Some(writer_fence::CurrentWriter {
                epoch, writer: Some(assignment), generation: out.confirmed.generation, claim: Some(attempt),
            }),
            Some(writer_fence::RequestedWriter {
                incarnation, epoch, writer: Some(out.confirmed.assignment),
                generation: out.confirmed.generation, claim: out.confirmed.attempt,
            })),
{
    if let Some(floor) = reading_floor {
        let first = floor.checked_add(1).unwrap();
        assert(first <= sample);
        assert(last_reading matches Some(last) ==> last <= sample);
    }
    let generation = publication::receipt_position(claim_cut.position, false).unwrap();
    let confirmed = WriterClaim { epoch, assignment, attempt, generation };
    let current = writer_fence::CurrentWriter {
        epoch, writer: Some(assignment), generation, claim: Some(attempt),
    };
    let requested = writer_fence::RequestedWriter {
        incarnation, epoch, writer: Some(confirmed.assignment), generation, claim: confirmed.attempt,
    };
    let (recorded, stored) = publish_control(confirmed, current);
    let admitted = writer_fence::admits_store_writer(&incarnation, Some(stored), Some(requested));
    assert(admitted);
    ActiveSuccessor { closed, confirmed: recorded, claim_cut, reading_floor }
}

pub(crate) struct RetainedRecovery {
    pub active: ActiveSuccessor,
    pub held: HeldCut,
    pub row: producer::VisibleEntry,
}

/// Both resolved control effects change only writer authority and advance
/// their ordered head. A still-admitted held read continues to use the
/// unchanged exact BranchIndex history and original cut.
pub(crate) fn original_held_row_after_replacement(
    request: Handoff, current_operation: [u8; 16], current: WriterClaim,
    settled: HeldCut, fenced: HeldCut, claimed: HeldCut,
    attempt: [u8; 16], reading_floor: Option<i64>, sample: i64, last_reading: Option<i64>,
    held: HeldCut, key: &[u8], original_history: &[IndexedEvent<'_>],
) -> (out: RetainedRecovery)
    requires
        exact_handoff(request, current_operation, current, settled, fenced),
        ordered_after(fenced, claimed),
        nonzero(attempt),
        match reading_floor {
            Some(floor) => 0 <= floor < sample && (last_reading matches Some(last) ==> last <= sample),
            None => true,
        },
        same_source(held, settled), held.position <= settled.position,
        visible::original_row(key@, original_history@, held).is_some(),
    ensures
        out.active.closed.handoff == request,
        out.active.closed.final_cut == settled,
        out.active.claim_cut == claimed,
        out.active.closed.fenced == fenced,
        out.active.closed.previous == current,
        out.active.closed.epoch as int == current.epoch as int + 1,
        out.active.closed.installed_fence.generation == fenced.position,
        out.active.confirmed.generation == claimed.position,
        out.active.confirmed.epoch == out.active.closed.epoch,
        out.active.confirmed.assignment@ == request.successor@,
        out.active.confirmed.attempt@ == attempt@,
        out.active.reading_floor == reading_floor,
        out.held == held,
        visible::original_row(key@, original_history@, held) == Some(visible::entry_view(out.row)),
{
    let closed = close_over_original_index(request, current_operation, current, settled, fenced);
    let epoch = closed.epoch;
    let active = publish_successor_claim(
        closed, request.incarnation, request.successor, epoch, attempt, claimed, reading_floor, sample, last_reading,
    );
    let row = visible::original_at_held_cut(key, original_history, held).unwrap();
    RetainedRecovery { active, held, row }
}

pub(crate) fn writer_close_keeps_its_original_predecessor(
    request: Handoff, current_operation: [u8; 16], current: WriterClaim,
    settled: HeldCut, fenced: HeldCut,
)
    requires exact_handoff(request, current_operation, current, settled, fenced),
{
    let closed = close_over_original_index(request, current_operation, current, settled, fenced);
    let original_position = closed.final_cut.position;
    let original_time = closed.final_cut.time;
    assert(original_position == settled.position);
    assert(original_time == settled.time);
}

}
