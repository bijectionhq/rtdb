use crate::{checkpoint_input, finite, opening, producer, replay_order, visible};
use finite::AcceptedPut;
use opening::HistoricalCut;
use visible::{HeldCut, IndexedEvent};
use vstd::prelude::*;

verus! {

/// Ordinary authenticated at-floor binary checkpoint with unchanged
/// incarnation, generation and zero coordinate offset. The decoded native
/// index and exact time lookup come from the supplied checkpoint image.
pub(crate) struct AtFloorCheckpoint<'a> {
    pub database: [u8; 16],
    pub manifest_database: [u8; 16],
    pub stream: u128,
    pub floor: u64,
    pub bookmark: u64,
    pub through: u64,
    pub announced: u64,
    pub epoch: u64,
    pub key_generation: u64,
    pub entry_generation: u64,
    pub manifest_generation: u64,
    pub remaining: usize,
    pub control_position: u64,
    pub control_time: i64,
    pub index_head: HeldCut,
    pub exact_head: HeldCut,
    pub history_floor: u64,
    pub reverse_history: &'a [IndexedEvent<'a>],
}

pub(crate) open spec fn exact_retained_base(base: &AtFloorCheckpoint<'_>, source: &HistoricalCut) -> bool {
    &&& source.stream == source.proof_stream == base.stream
    &&& source.proof_end == source.head
    &&& 1 < source.floor == base.floor
    &&& base.floor <= source.head
    &&& base.bookmark == base.announced == base.floor
    &&& base.through as int + 1 == base.floor as int
    &&& base.key_generation == base.entry_generation == base.manifest_generation
    &&& base.database@ == base.manifest_database@
    &&& base.index_head.incarnation@ == base.database@
    &&& base.control_position <= base.through
    &&& base.index_head.position == base.control_position && base.index_head.time == base.control_time
    &&& base.index_head == base.exact_head
    &&& base.history_floor <= base.control_position
    &&& base.remaining == 0
}

pub(crate) struct ReplayStart {
    pub applied: u64,
    pub epoch: u64,
    pub cut: HeldCut,
}

/// Installing the native binary image sets its exact BranchIndex head.
/// Applying its ordinary checkpoint record advances the journal cursor
/// to the floor while keeping that same independent index head.
pub(crate) fn install_at_floor(base: &AtFloorCheckpoint<'_>, source: &HistoricalCut) -> (out: Option<ReplayStart>)
    ensures
        out.is_some() <==> exact_retained_base(base, source),
        out matches Some(active) ==> (
            active.applied == source.floor && active.epoch == base.epoch && active.cut == base.index_head
        ),
{
    if source.stream != source.proof_stream || source.stream != base.stream
        || source.proof_end != source.head || source.floor <= 1 || source.floor != base.floor
        || base.bookmark != base.floor || base.announced != base.bookmark
        || base.key_generation != base.entry_generation || base.key_generation != base.manifest_generation
        || base.database.as_slice() != base.manifest_database.as_slice()
        || base.index_head.incarnation.as_slice() != base.database.as_slice()
        || base.control_position > base.through || base.history_floor > base.control_position
        || base.index_head.position != base.control_position || base.index_head.time != base.control_time
        || base.index_head.position != base.exact_head.position || base.index_head.time != base.exact_head.time
        || base.index_head.incarnation.as_slice() != base.exact_head.incarnation.as_slice()
        || base.index_head.generation != base.exact_head.generation
    {
        return None;
    }
    let next = replay_order::following(base.through)?;
    if next != base.floor
        || !replay_order::admits_checkpoint(base.through, next, base.through, base.announced, false)
        || !replay_order::admits_page_position(source.floor, source.head, source.head, next, base.announced)
        || !replay_order::admits_entry(next, base.announced, 0, base.epoch)
        || !checkpoint_input::consumed(base.remaining)
    {
        return None;
    }
    assert(base.database@ =~= base.manifest_database@);
    assert(base.index_head.incarnation@ =~= base.database@);
    assert(base.index_head.incarnation@ =~= base.exact_head.incarnation@);
    assert(base.index_head.incarnation == base.exact_head.incarnation);
    assert(base.index_head == base.exact_head);
    Some(ReplayStart { applied: base.announced, epoch: base.epoch, cut: base.index_head })
}

pub(crate) open spec fn exact_suffix(
    base: &AtFloorCheckpoint<'_>, source: &HistoricalCut,
    scope: [u8; 32], key: Seq<u8>, items: Seq<AcceptedPut<'_>>,
) -> bool {
    &&& exact_retained_base(base, source)
    &&& finite::prefix(items, source, base.database, scope, key, base.floor, base.epoch, base.index_head, 0)
    &&& forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).append.generation == base.key_generation
}

fn copy_event<'a>(event: &IndexedEvent<'a>) -> (out: IndexedEvent<'a>)
    ensures out == *event,
{
    IndexedEvent { generation: event.generation, version: event.version, from: event.from, to: event.to,
        image: event.image, expires: event.expires }
}

pub(crate) open spec fn reverse_extension(
    merged: Seq<IndexedEvent<'_>>, later: Seq<IndexedEvent<'_>>, checkpoint: Seq<IndexedEvent<'_>>,
) -> bool {
    &&& merged.len() == later.len() + checkpoint.len()
    &&& forall|i: int| 0 <= i < later.len() ==> #[trigger] merged[i] == later[later.len() - 1 - i]
    &&& forall|i: int| later.len() <= i < merged.len() ==> #[trigger] merged[i] == checkpoint[i - later.len()]
}

fn append_checkpoint_to_reversed_suffix<'a>(
    selected: &[IndexedEvent<'a>], checkpoint: &[IndexedEvent<'a>],
) -> (out: Vec<IndexedEvent<'a>>)
    ensures reverse_extension(out@, selected@, checkpoint@),
{
    let mut out = Vec::new();
    let mut i = selected.len();
    while i > 0
        invariant
            i <= selected@.len(),
            out@.len() + i == selected@.len(),
            forall|j: int| 0 <= j < out@.len() ==> #[trigger] out@[j] == selected@[selected@.len() - 1 - j],
        decreases i,
    {
        i -= 1;
        out.push(copy_event(&selected[i]));
    }
    let mut i = 0usize;
    while i < checkpoint.len()
        invariant
            i <= checkpoint@.len(),
            out@.len() == selected@.len() + i,
            forall|j: int| 0 <= j < selected@.len() ==> #[trigger] out@[j] == selected@[selected@.len() - 1 - j],
            forall|j: int| selected@.len() <= j < out@.len() ==> #[trigger] out@[j] == checkpoint@[j - selected@.len()],
        decreases checkpoint@.len() - i,
    {
        out.push(copy_event(&checkpoint[i]));
        i += 1;
    }
    out
}

proof fn later_versions_keep_checkpoint_winner(
    key: Seq<u8>, merged: Seq<IndexedEvent<'_>>, later: Seq<IndexedEvent<'_>>,
    checkpoint: Seq<IndexedEvent<'_>>, held: HeldCut,
)
    requires
        reverse_extension(merged, later, checkpoint),
        forall|i: int| 0 <= i < later.len() ==> (#[trigger] later[i]).version > held.position,
        visible::original_row(key, checkpoint, held).is_some(),
    ensures visible::original_row(key, merged, held) == visible::original_row(key, checkpoint, held),
{
    let before = choose|i: int| visible::first_eligible(checkpoint, held, i);
    let original = later.len() as int + before;
    assert(merged[original] == checkpoint[before]);
    assert forall|i: int| 0 <= i < original implies !visible::eligible(#[trigger] merged[i], held) by {
        if i < later.len() {
            assert(merged[i] == later[later.len() - 1 - i]);
        } else {
            assert(merged[i] == checkpoint[i - later.len()]);
        }
    }
    assert(visible::first_eligible(merged, held, original));
    let after = choose|i: int| visible::first_eligible(merged, held, i);
    if after < original {
        assert(!visible::eligible(merged[after], held));
    } else if original < after {
        assert(!visible::eligible(merged[original], held));
    }
    assert(after == original);
    assert(visible::row_projection(key, merged[after], held) == visible::row_projection(key, checkpoint[before], held));
}

/// Read a checkpoint-owned original at its own still-admitted held cut
/// after all later authenticated suffix records have applied.
pub(crate) fn held_checkpoint_original_after_suffix(
    base: &AtFloorCheckpoint<'_>, source: &HistoricalCut, scope: [u8; 32],
    key: &[u8], items: &[AcceptedPut<'_>], held: HeldCut,
) -> (out: (u64, producer::VisibleEntry))
    requires
        exact_suffix(base, source, scope, key@, items@),
        held.incarnation@ == base.index_head.incarnation@,
        base.history_floor <= held.position <= base.index_head.position,
        visible::original_row(key@, base.reverse_history@, held).is_some(),
    ensures
        out.0 == source.head,
        visible::original_row(key@, base.reverse_history@, held) == Some(visible::entry_view(out.1)),
{
    let start = install_at_floor(base, source).unwrap();
    let state = finite::apply_complete_prefix(items, source, base.database, scope, key, start.applied, start.epoch, start.cut, 0);
    let records = append_checkpoint_to_reversed_suffix(&state.events, base.reverse_history);
    proof {
        assert forall|i: int| 0 <= i < state.events@.len() implies
            (#[trigger] state.events@[i]).version > held.position by {
            assert(state.events@[i].version as int == base.floor as int + i + 1);
            assert(held.position <= base.through < base.floor);
        }
        later_versions_keep_checkpoint_winner(key@, records@, state.events@, base.reverse_history@, held);
    }
    let Some(row) = visible::original_at_held_cut(key, &records, held) else {
        assert(false);
        unreached()
    };
    (state.through, row)
}

/// The first suffix-owned occurrence was absent in the original checkpoint.
/// Once its applied record becomes the held subject, later writes preserve it.
pub(crate) fn held_first_suffix_original_after_checkpoint(
    base: &AtFloorCheckpoint<'_>, source: &HistoricalCut, scope: [u8; 32],
    key: &[u8], items: &[AcceptedPut<'_>],
) -> (out: (u64, producer::VisibleEntry))
    requires
        0 < items@.len(),
        exact_suffix(base, source, scope, key@, items@),
        visible::original_row(key@, base.reverse_history@, base.index_head).is_none(),
    ensures
        out.0 == source.head,
        visible::entry_view(out.1) == (key@, items@[0].write.value@, items@[0].receipt.position),
        out.1.written as int == base.floor as int + 1,
{
    let start = install_at_floor(base, source).unwrap();
    let checkpoint_row = visible::original_at_held_cut(key, base.reverse_history, start.cut);
    assert(checkpoint_row.is_none());
    finite::first_held_row_after_prefix(items, source, base.database, scope, key, start.applied,
        start.epoch, start.cut, 0, base.reverse_history)
}

pub(crate) fn checkpoint_index_cut_and_journal_floor_stay_distinct(
    base: &AtFloorCheckpoint<'_>, source: &HistoricalCut,
)
    requires exact_retained_base(base, source),
{
    let start = install_at_floor(base, source).unwrap();
    let observed_checkpoint = start.cut.position;
    assert(observed_checkpoint == base.index_head.position);
    let observed_journal_start = start.applied;
    assert(observed_journal_start == base.floor);
}

}
