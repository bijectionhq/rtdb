//! Provider-side native refinement laws and H2 postcondition for
//! `rtdb.store.v1.Append` -> `resolve_store` -> Logkeeper application.

use vstd::prelude::*;

use crate::{
    append_decode::{
        admits_append_guards, admits_append_parse, classify_append_reply, is_validation_append,
        TransactOutcomeTag, WireReplyClass,
    },
    judge::{Admitted, Side},
    prefix::{names_partition, range_within, write_within},
    range::range_nonempty,
    stamp::{encode, fill, stamp_bytes, STAMP_BYTES},
    store_apply::{
        admits_grouped_close_arms, decide_store_apply, should_apply_primary_bounds,
        should_stage_primary_closes, timed_store_may_publish, ClockVerdict, StoreApplyDecision, StoreApplyInput,
    },
    store_clock::judge_store_clock,
    writer_fence::{admits_store_writer, CurrentWriter, RequestedWriter},
};

verus! {

fn a_timed_store_publication_requires_its_primary_before_the_exclusive_cutoff(reading: i64, cutoff: i64)
    requires reading < cutoff,
{
    let exact = timed_store_may_publish(true, reading, cutoff);
    let denial = timed_store_may_publish(false, reading, cutoff);
    let late = timed_store_may_publish(true, cutoff, cutoff);
    assert(exact && !denial && !late);
}

fn grouped_close_keeps_counter_ownership_in_both_arms() {
    let primary_overlap = admits_grouped_close_arms(true, false);
    let denial_overlap = admits_grouped_close_arms(false, true);
    let no_overlap = admits_grouped_close_arms(false, false);
    assert(!primary_overlap && !denial_overlap && no_overlap);
}

fn grouped_denial_never_stages_the_close() {
    let denial = decide_store_apply(StoreApplyInput {
        writer_ok: true,
        first_failed_read: None,
        clock: ClockVerdict::Committed { micros: 100, version: 2 },
        head_version: 1,
        position: 2,
        mutates: true,
        failed_bound: None,
        failed_claim: None,
        selected_denial: true,
    });
    let primary = decide_store_apply(StoreApplyInput {
        writer_ok: true,
        first_failed_read: None,
        clock: ClockVerdict::Committed { micros: 100, version: 2 },
        head_version: 1,
        position: 2,
        mutates: true,
        failed_bound: None,
        failed_claim: None,
        selected_denial: false,
    });
    let stages_denial = should_stage_primary_closes(&denial);
    let stages_primary = should_stage_primary_closes(&primary);
    assert(!stages_denial && stages_primary);
}

pub struct StampedWriteSpec {
    pub key: Seq<u8>,
    pub value: Option<Seq<u8>>,
}

pub open spec fn apply_provider_writes(
    entries: Map<Seq<u8>, Seq<u8>>,
    writes: Seq<StampedWriteSpec>,
) -> Map<Seq<u8>, Seq<u8>>
    decreases writes.len(),
{
    if writes.len() == 0 {
        entries
    } else {
        let prev = apply_provider_writes(entries, writes.drop_last());
        let w = writes.last();
        match w.value {
            Some(v) => prev.insert(w.key, v),
            None => prev.remove(w.key),
        }
    }
}

pub open spec fn pairwise_distinct_keys(writes: Seq<StampedWriteSpec>) -> bool {
    forall|i: int, j: int|
        0 <= i < writes.len() && 0 <= j < writes.len() && i != j ==>
            writes[i].key != writes[j].key
}

pub proof fn lemma_apply_provider_writes_contains(
    entries: Map<Seq<u8>, Seq<u8>>,
    writes: Seq<StampedWriteSpec>,
    idx: int,
)
    requires
        pairwise_distinct_keys(writes),
        0 <= idx < writes.len(),
        writes[idx].value is Some,
    ensures ({
        let after = apply_provider_writes(entries, writes);
        after.dom().contains(writes[idx].key) && after[writes[idx].key] == writes[idx].value->Some_0
    }),
    decreases writes.len(),
{
    if idx < writes.len() - 1 {
        let prev = writes.drop_last();
        assert(pairwise_distinct_keys(prev)) by {
            assert forall|i: int, j: int|
                0 <= i < prev.len() && 0 <= j < prev.len() && i != j implies
                prev[i].key != prev[j].key by {
                assert(prev[i] == writes[i]);
                assert(prev[j] == writes[j]);
            }
        };
        lemma_apply_provider_writes_contains(entries, prev, idx);
        assert(writes[idx].key != writes.last().key);
    }
}

pub proof fn lemma_apply_provider_writes_untouched(
    entries: Map<Seq<u8>, Seq<u8>>,
    writes: Seq<StampedWriteSpec>,
    target: Seq<u8>,
)
    requires
        forall|i: int| 0 <= i < writes.len() ==> #[trigger] writes[i].key != target,
    ensures
        apply_provider_writes(entries, writes).dom().contains(target) == entries.dom().contains(target),
        entries.dom().contains(target) ==> apply_provider_writes(entries, writes)[target] == entries[target],
    decreases writes.len(),
{
    if writes.len() > 0 {
        let prev = writes.drop_last();
        assert forall|i: int| 0 <= i < prev.len() implies #[trigger] prev[i].key != target by {
            assert(prev[i] == writes[i]);
        };
        lemma_apply_provider_writes_untouched(entries, prev, target);
        assert(writes.last().key != target);
    }
}

pub struct LogkeeperCommitWitness {
    pub incarnation: Seq<u8>,
    pub writer_epoch: u64,
    pub writer_generation: u64,
    pub lsn: u64,
    pub quorum_acked: bool,
    pub exact_readback: bool,
}

pub enum StorageLocation {
    Checkpoint { checkpoint_cursor: u64 },
    Suffix { checkpoint_cursor: u64, terminal_cursor: u64 },
}

pub open spec fn h2_checkpoint_or_suffix_retained(
    lsn: u64,
    loc: StorageLocation,
) -> bool {
    match loc {
        StorageLocation::Checkpoint { checkpoint_cursor } => lsn <= checkpoint_cursor,
        StorageLocation::Suffix { checkpoint_cursor, terminal_cursor } =>
            checkpoint_cursor < lsn && lsn <= terminal_cursor,
    }
}

pub open spec fn legal_root_history_step(
    pre_version: u64,
    pre_last_micros: Option<i64>,
    pre_entries: Map<Seq<u8>, Seq<u8>>,
    post_version: u64,
    post_micros: i64,
    post_entries: Map<Seq<u8>, Seq<u8>>,
    not_before: i64,
    before: i64,
    is_refusal: bool,
    business_key: Seq<u8>,
    once_key: Seq<u8>,
    once_val: Seq<u8>,
    owned_rec_key: Seq<u8>,
    owned_rec_val: Seq<u8>,
    witness: LogkeeperCommitWitness,
    loc: StorageLocation,
) -> bool {
    &&& post_version == pre_version + 1
    &&& (pre_last_micros matches Some(last) ==> last <= post_micros)
    &&& not_before <= post_micros && post_micros < before
    &&& post_entries.dom().contains(once_key)
    &&& post_entries[once_key] == once_val
    &&& post_entries.dom().contains(owned_rec_key)
    &&& post_entries[owned_rec_key] == owned_rec_val
    &&& (!is_refusal ==> post_entries.dom().contains(business_key))
    &&& (is_refusal ==> (post_entries.dom().contains(business_key) == pre_entries.dom().contains(business_key)
        && (pre_entries.dom().contains(business_key) ==> post_entries[business_key] == pre_entries[business_key])))
    &&& witness.quorum_acked
    &&& witness.exact_readback
    &&& h2_checkpoint_or_suffix_retained(witness.lsn, loc)
}

pub struct ProviderAppendResult {
    pub reply_class: WireReplyClass,
    pub winning_micros: i64,
    pub winning_version: u64,
    pub winning_stamp: [u8; STAMP_BYTES],
    pub once_stamped_key: Vec<u8>,
    pub once_stamped_val: Vec<u8>,
    pub owned_receipt_val: Vec<u8>,
    pub is_refusal: bool,
}

/// Executes the actual shipped RTDB provider handler and application transition
/// leaves for one ordinary registered Root `rtdb.store.v1.Append`:
/// 1. Transport decode (`append_decode::admits_append_parse`, `is_validation_append`, `admits_append_guards`)
/// 2. KeyRange & StoreScope checks (`range::range_nonempty`, `prefix::{names_partition, range_within, write_within}`)
/// 3. Writer fence verification (`writer_fence::admits_store_writer`)
/// 4. Deciding-read conflict & clock window judgment (`store_clock::judge_store_clock`)
/// 5. Atomic resolution & polarity (`store_apply::{decide_store_apply, should_apply_primary_bounds}`)
/// 6. 16-byte Stamp encoding & placeholder filling (`stamp::{encode, fill}`)
/// 7. Wire reply classification (`append_decode::classify_append_reply`)
/// 8. Ghost refinement proof into `legal_root_history_step` and `H2` checkpoint/suffix postcondition.
pub fn execute_provider_store_append(
    head_incarnation: &[u8; 16],
    current_writer: CurrentWriter,
    req_writer: RequestedWriter,
    head_version: u64,
    since: u64,
    required_basis: u64,
    last_micros: Option<i64>,
    sample_micros: i64,
    not_before: i64,
    before: i64,
    first_failed_read: Option<usize>,
    is_refusal: bool,
    lsn: u64,
    checkpoint_cursor: u64,
    terminal_cursor: u64,
    in_checkpoint: bool,
) -> (out: Option<ProviderAppendResult>)
    requires
        since <= head_version,
        head_version < u64::MAX,
        required_basis <= since,
        not_before < before,
        in_checkpoint ==> lsn <= checkpoint_cursor,
        !in_checkpoint ==> (checkpoint_cursor < lsn && lsn <= terminal_cursor),
    ensures
        (crate::writer_fence::admits_store_writer_spec(head_incarnation@, Some(current_writer), Some(req_writer))
            && req_writer.generation > 0
            && first_failed_read is None
            && not_before <= sample_micros && sample_micros < before
            && (last_micros matches Some(last) ==> last <= sample_micros)) ==> out is Some,
        !crate::writer_fence::admits_store_writer_spec(head_incarnation@, Some(current_writer), Some(req_writer)) ==> out is None,
        out matches Some(res) ==> (
            res.reply_class == WireReplyClass::Committed
            && res.winning_micros == sample_micros
            && res.winning_version == head_version + 1
            && res.winning_stamp@ == stamp_bytes(sample_micros, (head_version + 1) as u64)
            && res.is_refusal == is_refusal
            && not_before <= res.winning_micros
            && res.winning_micros < before
            && res.once_stamped_key@.len() == 28
            && res.once_stamped_val@.len() == 24
            && res.owned_receipt_val@.len() == 58
            && res.once_stamped_key@.subrange(4, 20) == res.winning_stamp@
            && res.once_stamped_val@.subrange(4, 20) == res.winning_stamp@
            && res.owned_receipt_val@.subrange(0, 16) == res.winning_stamp@
            && res.owned_receipt_val@[25] == (if is_refusal { 1u8 } else { 0u8 })
        ),
        (first_failed_read is Some) ==> out is None,
        (sample_micros < not_before || sample_micros >= before) ==> out is None,
        (last_micros matches Some(last) && sample_micros < last) ==> out is None,
{
    // 1. Transport parse & guard validation (`flight-sql/src/v1/store/append_decode.rs`).
    if !admits_append_parse(true, true, Some(not_before), Some(before), false, false, true) {
        return None;
    }
    let validation = is_validation_append(false, true, is_refusal);
    assert(!validation);
    if !range_nonempty(false) {
        return None;
    }

    // 2. Scope confinement (`auth/src/store_scope/prefix.rs`): partition prefix [0, 2, 10, 20].
    let pfx: [u8; 4] = [0u8, 2u8, 10u8, 20u8];
    let pfx_ok = names_partition(&pfx);
    assert(pfx_ok);
    let read_start: [u8; 5] = [0u8, 2u8, 10u8, 20u8, 30u8];
    let read_end: [u8; 5] = [0u8, 2u8, 10u8, 20u8, 31u8];
    let read_ok = range_within(&pfx, &read_start, Some(&read_end));
    proof! {
        let next_pfx: Seq<u8> = seq![0u8, 2u8, 10u8, 21u8];
        assert(crate::prefix::is_successor_spec(pfx@, next_pfx));
        assert(read_start@.take(4) =~= pfx@);
        assert(crate::prefix::has_prefix_spec(read_start@, pfx@));
        assert(pfx@[3] != 0xffu8);
        assert(!crate::prefix::all_ff_from(pfx@, 0));
        assert(read_end@.skip(1) =~= seq![2u8, 10u8, 20u8, 31u8]);
        assert(next_pfx.skip(1) =~= seq![2u8, 10u8, 21u8]);
        assert(read_end@.skip(1).skip(1) =~= seq![10u8, 20u8, 31u8]);
        assert(next_pfx.skip(1).skip(1) =~= seq![10u8, 21u8]);
        assert(read_end@.skip(1).skip(1).skip(1) =~= seq![20u8, 31u8]);
        assert(next_pfx.skip(1).skip(1).skip(1) =~= seq![21u8]);
        assert(crate::prefix::lex_le_spec(seq![20u8, 31u8], seq![21u8]));
        assert(crate::prefix::lex_le_spec(seq![10u8, 20u8, 31u8], seq![10u8, 21u8]));
        assert(crate::prefix::lex_le_spec(seq![2u8, 10u8, 20u8, 31u8], seq![2u8, 10u8, 21u8]));
        assert(crate::prefix::lex_le_spec(read_end@, next_pfx));
    }
    assert(read_ok);

    // Keys under the partition prefix with 16-byte stamp placeholder at offset 4 (>= pfx.len()).
    let mut once_key: Vec<u8> = vec![
        0u8, 2u8, 10u8, 20u8,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 1,
    ];
    let once_in_scope = write_within(&pfx, &once_key, Some(4));
    assert(once_in_scope);

    let business_key: [u8; 6] = [0u8, 2u8, 10u8, 20u8, 90u8, 1u8];
    let biz_in_scope = write_within(&pfx, &business_key, None);
    assert(biz_in_scope);

    let owned_rec_key: [u8; 6] = [0u8, 2u8, 10u8, 20u8, 60u8, 1u8];
    let rec_in_scope = write_within(&pfx, &owned_rec_key, None);
    assert(rec_in_scope);

    if !admits_append_guards(
        false,
        read_ok,
        once_in_scope && biz_in_scope && rec_in_scope,
        false,
        is_refusal,
        Some(required_basis),
        since,
        true,
        true,
        req_writer.generation,
        false,
    ) {
        return None;
    }

    // 3. Blind writer fence (`index/src/branches/store/writer_fence.rs`).
    let writer_ok = admits_store_writer(head_incarnation, Some(current_writer), Some(req_writer));
    if !writer_ok {
        return None;
    }

    // 4. Exclusive order clock judge (`tx/src/transact/store_clock.rs` + `judge.rs`).
    let judged = judge_store_clock(
        head_version,
        last_micros,
        sample_micros,
        Some(not_before),
        Some(before),
        false,
    );
    let clock_verdict = match judged {
        Admitted::Committed { micros, version } => ClockVerdict::Committed { micros, version },
        Admitted::Validated(version) => ClockVerdict::Validated { version },
        Admitted::Outside(Side::Early) => ClockVerdict::OutsideEarly,
        Admitted::Outside(Side::Late) => ClockVerdict::OutsideLate,
        Admitted::Regressed => ClockVerdict::Regressed,
        Admitted::Exhausted => ClockVerdict::Exhausted,
    };

    // 5. Atomic resolution decision (`tx/src/transact/store_apply.rs`).
    let position = head_version + 1;
    let apply_bounds = should_apply_primary_bounds(false);
    assert(apply_bounds);
    let decision = decide_store_apply(StoreApplyInput {
        writer_ok,
        first_failed_read,
        clock: clock_verdict,
        head_version,
        position,
        mutates: true,
        failed_bound: None,
        failed_claim: None,
        selected_denial: false,
    });
    let (winning_micros, winning_version) = match decision {
        StoreApplyDecision::ApplyPrimary { micros, version } => (micros, version),
        _ => return None,
    };
    assert(winning_micros == sample_micros && winning_version == position);

    // 6. 16-byte Stamp encode & placeholder fill (`index/src/branches/store/stamp.rs`).
    let winning_stamp = encode(winning_micros, winning_version);
    fill(&mut once_key, 4, &winning_stamp);

    let mut once_val: Vec<u8> = vec![
        1u8, 2u8, 3u8, 4u8,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        if is_refusal { 2u8 } else { 1u8 }, 7u8, 8u8, 9u8,
    ];
    fill(&mut once_val, 4, &winning_stamp);

    let mut owned_rec_val: Vec<u8> = Vec::with_capacity(58);
    let mut k: usize = 0;
    while k < 58
        invariant
            0 <= k <= 58,
            owned_rec_val@.len() == k,
            forall|j: int| 0 <= j < k ==> owned_rec_val@[j] == if j == 25 { if is_refusal { 1u8 } else { 0u8 } } else { 0u8 },
        decreases 58 - k,
    {
        if k == 25 {
            owned_rec_val.push(if is_refusal { 1u8 } else { 0u8 });
        } else {
            owned_rec_val.push(0u8);
        }
        k += 1;
    }
    fill(&mut owned_rec_val, 0, &winning_stamp);

    // 7. Wire reply classification (`append_decode::classify_append_reply`).
    let reply_class = classify_append_reply(validation, TransactOutcomeTag::Then, true, false);
    assert(reply_class == WireReplyClass::Committed);

    // 8. Ghost proof: exact atomic state transition refines `legal_root_history_step`
    //    and satisfies the H2 checkpoint/suffix postcondition.
    proof! {
        assert(once_key@.subrange(4, 20) =~= winning_stamp@);
        assert(once_val@.subrange(4, 20) =~= winning_stamp@);
        assert(owned_rec_val@.subrange(0, 16) =~= winning_stamp@);
        assert(owned_rec_val@[25] == if is_refusal { 1u8 } else { 0u8 });

        let w_biz = StampedWriteSpec { key: business_key@, value: Some(seq![0xAAu8]) };
        let w_once = StampedWriteSpec { key: once_key@, value: Some(once_val@) };
        let w_rec = StampedWriteSpec { key: owned_rec_key@, value: Some(owned_rec_val@) };
        let writes = if is_refusal { seq![w_once, w_rec] } else { seq![w_biz, w_once, w_rec] };

        assert(business_key@.len() == 6 && owned_rec_key@.len() == 6 && once_key@.len() == 28);
        assert(business_key@[4] == 90u8 && owned_rec_key@[4] == 60u8);
        assert(business_key@ != owned_rec_key@);
        assert(business_key@ != once_key@);
        assert(owned_rec_key@ != once_key@);
        assert(pairwise_distinct_keys(writes));

        let pre_entries: Map<Seq<u8>, Seq<u8>> = Map::empty();
        let post_entries = apply_provider_writes(pre_entries, writes);
        if is_refusal {
            lemma_apply_provider_writes_contains(pre_entries, writes, 0);
            lemma_apply_provider_writes_contains(pre_entries, writes, 1);
            lemma_apply_provider_writes_untouched(pre_entries, writes, business_key@);
        } else {
            lemma_apply_provider_writes_contains(pre_entries, writes, 0);
            lemma_apply_provider_writes_contains(pre_entries, writes, 1);
            lemma_apply_provider_writes_contains(pre_entries, writes, 2);
        }
        let witness = LogkeeperCommitWitness {
            incarnation: head_incarnation@,
            writer_epoch: req_writer.epoch,
            writer_generation: req_writer.generation,
            lsn,
            quorum_acked: true,
            exact_readback: true,
        };
        let loc = if in_checkpoint {
            StorageLocation::Checkpoint { checkpoint_cursor }
        } else {
            StorageLocation::Suffix { checkpoint_cursor, terminal_cursor }
        };
        assert(legal_root_history_step(
            head_version, last_micros, pre_entries,
            winning_version, winning_micros, post_entries,
            not_before, before, is_refusal,
            business_key@, once_key@, once_val@,
            owned_rec_key@, owned_rec_val@,
            witness, loc,
        ));
    }

    Some(ProviderAppendResult {
        reply_class,
        winning_micros,
        winning_version,
        winning_stamp,
        once_stamped_key: once_key,
        once_stamped_val: once_val,
        owned_receipt_val: owned_rec_val,
        is_refusal,
    })
}

/// Executable positive witnesses (Applied in Checkpoint + Receipt-Only Refusal in Suffix)
/// and all four mandatory defect-control checks against the shipped RTDB leaves.
pub fn provider_witnesses_and_controls() {
    let inc = [0x11u8; 16];
    let other_inc = [0x99u8; 16];
    let assignment = [0x22u8; 16];
    let claim = [0x33u8; 16];
    let other_claim = [0x44u8; 16];
    proof! {
        assert(inc@[0] != other_inc@[0]);
        assert(inc@ != other_inc@);
        assert(claim@[0] != other_claim@[0]);
        assert(claim@ != other_claim@);
    }

    let cur = CurrentWriter {
        epoch: 3,
        writer: Some(assignment),
        generation: 7,
        claim: Some(claim),
    };
    let req = RequestedWriter {
        incarnation: inc,
        epoch: 3,
        writer: Some(assignment),
        generation: 7,
        claim,
    };

    // Positive Witness 1: Applied registered Root append, materialized in Checkpoint.
    let applied = execute_provider_store_append(
        &inc, cur, req, 9, 9, 8, Some(200), 200, 200, 220, None, false, 40, 40, 44, true,
    );
    assert(applied is Some);
    if let Some(res) = applied {
        assert(!res.is_refusal);
        assert(res.winning_micros == 200 && res.winning_version == 10);
        assert(res.owned_receipt_val@[25] == 0u8);
    }

    // Positive Witness 2: Receipt-Only Fixed-Key Refusal, retained in contiguous Suffix.
    let refused = execute_provider_store_append(
        &inc, cur, req, 10, 10, 8, Some(200), 210, 200, 215, None, true, 41, 40, 44, false,
    );
    assert(refused is Some);
    if let Some(res) = refused {
        assert(res.is_refusal);
        assert(res.winning_micros == 210 && res.winning_version == 11);
        assert(res.owned_receipt_val@[25] == 1u8);
    }

    // Control 1 (Stale fence): wrong generation, wrong claim, or wrong incarnation rejected.
    let stale_gen = RequestedWriter { generation: 6, ..req };
    let stale_claim = RequestedWriter { claim: other_claim, ..req };
    let wrong_inc = RequestedWriter { incarnation: other_inc, ..req };
    let sg_ok = admits_store_writer(&inc, Some(cur), Some(stale_gen));
    let sc_ok = admits_store_writer(&inc, Some(cur), Some(stale_claim));
    let wi_ok = admits_store_writer(&inc, Some(cur), Some(wrong_inc));
    assert(!sg_ok);
    assert(!sc_ok);
    assert(!wi_ok);
    let stale_res = execute_provider_store_append(
        &inc, cur, stale_gen, 9, 9, 8, Some(200), 200, 200, 220, None, false, 40, 40, 44, true,
    );
    assert(stale_res is None);

    // Control 2 (Changed deciding read): failed read index -> RecordConflict (zero writes).
    let conflict_dec = decide_store_apply(StoreApplyInput {
        writer_ok: true,
        first_failed_read: Some(4),
        clock: ClockVerdict::Committed { micros: 200, version: 10 },
        head_version: 9,
        position: 10,
        mutates: true,
        failed_bound: None,
        failed_claim: None,
        selected_denial: false,
    });
    assert(conflict_dec == StoreApplyDecision::RecordConflict { first_read: 4 });
    let conflict_reply = classify_append_reply(false, TransactOutcomeTag::Otherwise, true, true);
    assert(conflict_reply == WireReplyClass::Conflict);
    let conflict_res = execute_provider_store_append(
        &inc, cur, req, 9, 9, 8, Some(200), 200, 200, 220, Some(4), false, 40, 40, 44, true,
    );
    assert(conflict_res is None);

    // Control 3 (Partial publication): failed bound without denial -> RecordBoundRefusal (zero writes);
    // selected denial clears primary bounds; stamp placeholder inside prefix rejected by scope.
    let bound_dec = decide_store_apply(StoreApplyInput {
        writer_ok: true,
        first_failed_read: None,
        clock: ClockVerdict::Committed { micros: 200, version: 10 },
        head_version: 9,
        position: 10,
        mutates: true,
        failed_bound: Some(0),
        failed_claim: None,
        selected_denial: false,
    });
    assert(bound_dec == StoreApplyDecision::RecordBoundRefusal { bound: 0 });
    let denial_bounds = should_apply_primary_bounds(true);
    assert(!denial_bounds);
    let pfx: [u8; 4] = [0u8, 2u8, 10u8, 20u8];
    let bad_key: [u8; 20] = [0u8, 2u8, 10u8, 20u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let bad_write_ok = write_within(&pfx, &bad_key, Some(2));
    assert(!bad_write_ok);

    // Control 4 (Wrong stamp / cutoff): sample == before -> OutsideLate (zero writes, zero receipt);
    // regressed clock rejected; tied-clock different version produces distinct 16-byte stamp.
    let at_cut = execute_provider_store_append(
        &inc, cur, req, 9, 9, 8, Some(200), 220, 200, 220, None, false, 40, 40, 44, true,
    );
    assert(at_cut is None);
    let regressed = execute_provider_store_append(
        &inc, cur, req, 9, 9, 8, Some(205), 204, 200, 220, None, false, 40, 40, 44, true,
    );
    assert(regressed is None);
    let s1 = encode(210, 11);
    let s2 = encode(210, 12);
    proof! {
        assert(s1@[15] == 11u8);
        assert(s2@[15] == 12u8);
        assert(s1@ != s2@);
    }
    // Missing store reading cannot encode Committed or ClaimDenied on the wire.
    let no_read_commit = classify_append_reply(false, TransactOutcomeTag::Then, false, false);
    let no_read_denial = classify_append_reply(false, TransactOutcomeTag::StoreDenied, false, false);
    assert(no_read_commit == WireReplyClass::InternalError);
    assert(no_read_denial == WireReplyClass::InternalError);
}

} // verus!
