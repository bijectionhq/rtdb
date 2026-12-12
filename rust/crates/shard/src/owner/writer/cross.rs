//! Cross-shard transactions on a shard writer (SHARD-v2 §4): the writer that admitted a transaction is its
//! coordinator C.
//!
//! - **Reads anywhere at `v − 1`** (§6.2, §6.3 step 3). A decision at version `v` reads its own shard at its head and
//!   every other shard exactly at `v − 1`: once that shard is complete through `v − 1` (V5, X2: every grant to it below
//!   `v` is framed and durable or voided), its writer's published head plus the frames home forwards for its stream
//!   through `v − 1`, read by MVCC at `v − 1` where the head lies above it ([`PeerContext::state_at`]). A single-shard
//!   write whose claim or reads reach another shard runs through today's pipeline with these reads, and needs no
//!   transaction: it writes only its own stream.
//! - **Writes on several shards** (X1 to X3). The participants are the shards owning the places of the rows the request
//!   writes, and the coordinator. C asks home a framed grant `(v, v + 1)` naming them, which holds each until it
//!   acknowledges; it decides at `(v, t)` with the reads above, splits the decision into one share per participant,
//!   waits until every participant answered (bounded by [`SLOT_WINDOW_MAX`], X8), and appends `Xact{v}` at `v + 1`: the
//!   commit point. The record always lands, `Refuse` where the transaction does not commit: a write that lands on a
//!   shard the grant named no participant refuses it, and the retry names the shards the decision wrote; after two
//!   such misses it names every shard (§6.3 step 4). Home delivers each other participant its copy (X4); C folds its own
//!   share from the `Xact` before it answers, so its receipt row is in its state.
//! - **An unknown outcome** of the `Xact` is resolved definitely, as a lost append is (V9, X7): home fences C's epoch,
//!   which is its installed end, and reads its stream back; the transaction is then committed iff the `Xact` landed
//!   before the fence, and a voided one is re-admitted under the fence's epoch as a definite `Stale`.
//! - **Writes that share its append** (SHARD-v2 §4 X4, R56). The single-shard writes queued ahead of a transaction at its
//!   coordinator are not a batch of their own: home grants them with it in one grant, so their versions are contiguous
//!   with `v`, and they are decided before it on the same speculative head (every one lies below `v`, so none reads what
//!   the transaction writes and none depends on its outcome). Their frames and the `Xact` at `v + 1` are one
//!   [`FrameBatch`], hence one append: no frame of this stream lies above `v` before the `Xact`, which is the coordinator's
//!   own copy (X4, X5), and a client acknowledgement of the writes waits for that append. A transaction that fails before
//!   it submits leaves the writes appended by nothing: they run again as the batch they were.
//! - **Timed writes** (SHARD-v2 §6). The window is judged once, here, on home's witnessed bounds: `not_before` on the
//!   witnessed lower bound at the grant, and `before` on the witnessed upper bound. The upper bound is enforced again
//!   by `admit_before` on the keeper witness of the `Xact`'s append: a late one lands nothing, and C appends `Refuse`.
//!
//! A typed submission is a transaction like any other (SHARD-v2 §4): the owner of its anchor coordinates it, the owners of
//! the other places it writes are its participants, and it is decided through the typed judge at the granted time over
//! the reads of every owner at `v − 1`. Every refusal of the decision (`Expired`, `ProtectedRowUnreadable`, `Erased`, an
//! immutability or an index refusal) is the answer of a `Refuse` `Xact`, copied by every participant.
//!
//! A definition, a custody change or any other operation only home runs is a global record (V6), never a cross-shard
//! transaction, and neither is a scoped write nor a global mixed with placed writes: they stay refused, a typed global
//! (a definition, a drop, an erase by unit in a database that does not scope its erases)
//! [`GLOBAL_MIXED`](rtdb_tx::errors::GLOBAL_MIXED), the rest [`SHARD_CROSS_SHARD`](crate::SHARD_CROSS_SHARD), where
//! they reach another shard. An erase by unit in a database that scopes its erases is no global: it is one scoped `Xact`
//! carrying every leg beside it (SHARD-v2 §5.1, R71; [`super::scoped`]). At N = 1 no writer has peers, every key is its own,
//! and none of this runs.

use super::scoped::ScopedDecision;
use rtdb_fold_persisted::history::FreezeAttempt;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::log_record::{Record, shard::{Share, ShardId, ShardRecord, XactOutcome}};
use rtdb_fold_persisted::{catalog::Admission, head::HeadState, persisted::{ReadKey, ReadSet, prefetch}};
use rtdb_keys::claims::{Claim, ClaimVerifier};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_tx::request::Request;
use rtdb_tx::time_window::WindowFit;
use rtdb_tx::transact::{AnswerOwner, Decision, Effect, Receipt, GuardRound, GuardedWrite, TransactState, TransactionRecord, answer_replay::AnswerReplays};
use rtdb_writer::speculation::SpeculativeHead;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, coord::Version, coord::Cut as Basis, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use rtdb_writer::writer::{FEATURES, resolve_prefetched, resolve_rounds};
use rtdb_writer::writer::row_deadlines::{CursorFiring, GuardedElsewhere};
use crate::claims::SHARD_CROSS_SHARD;
use crate::{AppendTerms, Ask, FrameBatch, Granted, ScopedAsk, ShardFrame, ShardPort, XactAsk, is_definite, is_stale, late, moved, stale};
use crate::owner::reads::{fresh::retired_below, peers::{PeerContext, PeerReads, not_running, peer_context}};
use crate::multi::erase_turn::{EraseCross, EraseWork};
use crate::multi::xacts::XactEnd;
use super::entry::{Kind, Ready};
use super::{Admitted, Planned, READMISSIONS, ShardWriter, home_only, may_gate, replies_of, row_cells, stream_record};

/// `slot_window_max` (SHARD-v2 §4 X8): how long a coordinator waits for every participant to answer before it appends
/// `Refuse`. It drives liveness only: no outcome is ever decided by it, which only the `Xact`'s durability or the
/// coordinator's installed end decide (X7).
pub const SLOT_WINDOW_MAX: Duration = Duration::from_secs(5);

/// How many write misses (§6.3 step 4) a cross-shard transaction retries with the shards its decision wrote before its
/// grant names every shard.
const MISSES_BEFORE_ALL: usize = 2;

const BINDING_REPLANS_MAX: usize = 6;

pub(super) fn has_bindings(request: &GuardedWrite) -> bool {
    request.adapter_submit().is_some_and(|(_, submit)| submit.binding_points().next().is_some())
}

pub(in crate::owner) fn binding_incomplete() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The ordered predecessor is incomplete")
}

fn binding_error(error: Anomaly) -> Anomaly {
    if error.category() == rtdb_value::error::AnomalyCategory::Unavailable
        || [rtdb_writer::errors::INCOMPLETE, crate::errors::OWNER_UNREACHABLE, rtdb_writer::errors::SHARD_UNSUPPORTED]
            .contains(&error.code)
    {
        binding_incomplete()
    } else {
        error
    }
}

fn binding_read_cell(key: &ReadKey) -> Option<rtdb_value::cell::Cell> {
    use rtdb_value::cell::Cell;

    match key {
        ReadKey::Point { table, iid } if *table == rtdb_typed::erase::binding::table().table_ref() => Some(Cell::At(iid.cell())),
        ReadKey::BindingPremise { carrier, .. } => Some(*carrier),
        ReadKey::Anchor { unit } => Some(unit.cell()),
        _ => None,
    }
}


/// The shard each key of `keys` is read on by `head`'s placement map (§6.3 step 3): a point at its row's place, a
/// receipt at its anchor's, a range, a seek or a count of a placed table on every shard, since its `_id` keys lie at every
/// place, and anything of a home table, and a batch time of this stream's own, on the shard that owns it. The time of
/// a claim's cut is read on every shard (§13 A4), so the database's time at it is the newest of theirs. Whether the
/// signed sections cover an index of a table ([`ReadKey::Coverage`]) is asked of every owner of a placed table, and of
/// home alone for a home table: no owner is left out, and the answers are conjoined at the one basis
/// ([`require_every_owner`]).
pub(in crate) fn split_keys(head: &HeadState, keys: BTreeSet<ReadKey>, own: ShardId, local: &BTreeSet<ShardId>) -> BTreeMap<ShardId, BTreeSet<ReadKey>> {
    let placement = head.meta.shard_placement();
    // Each shard folds the deadline markers of the rows it owns (R12): the folded deadline table is read where its rows
    // lie, so a removal's cancelled deadlines are those of the rows on every shard, not of home's alone.
    let deadlines = rtdb_fold_persisted::row_deadlines::row_deadlines_table();
    let blocks = rtdb_typed::bound::bound_blocks_table().table.table_ref();
    let placed = |table: &rtdb_value::id::TableRef| !head.snapshot().placement(table).is_home();
    let every: BTreeSet<ShardId> = placement.shards().chain([ShardId::HOME, own]).collect();
    let owners: BTreeSet<ShardId> = placement.placed_table_owners(own);
    let mut split: BTreeMap<ShardId, BTreeSet<ReadKey>> = BTreeMap::new();
    for key in keys {
        let shards: Vec<ShardId> = match &key {
            // Row-scoped (SHARD-v2 R57 §3): a point lies at its iid's cell, which one owner holds.
            ReadKey::Point { table, iid } | ReadKey::PointKeyCheck { table, iid } if placed(table) => vec![placement.owner(rtdb_value::cell::Cell::At(iid.cell())).shard],
            // An escrowed bound's block lies at the shard its key names, routed by no placement (SHARD-v2 R59): it is read at this
            // shard and, in a cross-shard transaction, at every participant, each answering its own.
            ReadKey::Point { table, .. } if *table == blocks => local.iter().copied().chain([own]).collect(),
            ReadKey::Seek { table, lo, .. } if rtdb_typed::bound::is_parent_table(table) => {
                match rtdb_value::place::split_key(lo) {
                    Some((name, _)) => {
                        let place = rtdb_tx::typed::placer::declared_place(head, table, name);
                        placement.owner_shards(place).into_iter().collect()
                    }
                    None => every.iter().copied().collect(),
                }
            }
            ReadKey::Range { table, .. } | ReadKey::Seek { table, .. } | ReadKey::Count { table, .. } if placed(table) => every.iter().copied().collect(),
            ReadKey::Range { table, .. } | ReadKey::Seek { table, .. } if *table == deadlines => every.iter().copied().collect(),
            ReadKey::Coverage { table, .. } if placed(table) => owners.iter().copied().collect(),
            ReadKey::Receipt { anchor, .. } => vec![placement.owner(anchor.anchor_cell()).shard],
            // A unit's anchor row lies at the owner of its anchor cell, its marker at the owner of the writing cell (SHARD-v2 §5.1
            // K2, K3): each is read there, at the decision's predecessor.
            ReadKey::Anchor { unit } => vec![placement.owner(unit.cell()).shard],
            ReadKey::Marker { cell, .. } => vec![placement.owner(*cell).shard],
            ReadKey::BindingPremise { carrier, .. } => vec![placement.owner(*carrier).shard],
            ReadKey::CutTime { .. } => every.iter().copied().collect(),
            ReadKey::BatchTime { .. } => vec![own],
            ReadKey::Point { .. } | ReadKey::PointKeyCheck { .. } | ReadKey::Range { .. } | ReadKey::Seek { .. } | ReadKey::Count { .. } | ReadKey::Coverage { .. } =>
                vec![placement.owner(rtdb_value::cell::Cell::Home).shard],
        };
        for shard in shards {
            split.entry(shard).or_default().insert(key.clone());
        }
    }
    split
}

/// Refuses, retryably ([`rtdb_writer::errors::INCOMPLETE`]), a read of keys that reach a shard other than `own` for a placed
/// table or a coverage conjunction when no peers are there to read them (SHARD-v2 ix-guard): at N > 1 the shard's own
/// data is not every owner's, so proceeding would pass coverage on one owner, or miss rows of another's. Inert at
/// N = 1 (every key splits to `own`) and for home-only tables.
pub(in crate) fn require_peers_for(head: &HeadState, keys: &BTreeSet<ReadKey>, own: ShardId) -> Result<()> {
    let deadlines = rtdb_fold_persisted::row_deadlines::row_deadlines_table();
    let placed = |table: &rtdb_value::id::TableRef| !head.snapshot().placement(table).is_home() || *table == deadlines;
    let reaches_placed = |key: &ReadKey| match key {
        ReadKey::Point { table, .. } | ReadKey::PointKeyCheck { table, .. } | ReadKey::Range { table, .. } | ReadKey::Seek { table, .. } | ReadKey::Count { table, .. }
        | ReadKey::Coverage { table, .. } => placed(table),
        ReadKey::Receipt { anchor, .. } => !matches!(anchor, rtdb_value::id::Place::Home),
        ReadKey::CutTime { .. } => true,
        ReadKey::BatchTime { .. } => false,
        // Another owner's unit scopes (SHARD-v2 §5.1): an attach read as absent would register nothing it must.
        ReadKey::Anchor { .. } | ReadKey::Marker { .. } | ReadKey::BindingPremise { .. } => true,
    };
    let split = split_keys(head, keys.clone(), own, &BTreeSet::from([own]));
    let blind = split.iter().any(|(shard, owned)| *shard != own && owned.iter().any(&reaches_placed));
    if blind {
        return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A decision or read of a placed table needs every owner's data and has no peers to read them through")
            .with_context("shard", own.0.into()));
    }
    Ok(())
}

/// The shards `split` sends a placed table's section-coverage request to (SHARD-v2 R57 §4): the owners whose answers must tile
/// the cell space.
pub(in crate) fn coverage_owners(head: &HeadState, split: &BTreeMap<ShardId, BTreeSet<ReadKey>>) -> BTreeSet<ShardId> {
    split.iter()
        .filter(|(_, keys)| keys.iter().any(|key| matches!(key, ReadKey::Coverage { table, .. } if !head.snapshot().placement(table).is_home())))
        .map(|(shard, _)| *shard)
        .collect()
}

/// How many owners each section-coverage request of `split` is sent to: the answers its conjunction has to hold.
pub(in crate) fn owners_owed(split: &BTreeMap<ShardId, BTreeSet<ReadKey>>) -> BTreeMap<ReadKey, u32> {
    let mut owed = BTreeMap::new();
    for keys in split.values() {
        for key in keys.iter().filter(|key| matches!(key, ReadKey::Coverage { .. })) {
            *owed.entry(key.clone()).or_insert(0u32) += 1;
        }
    }
    owed
}

/// Refuses a section-coverage answer that does not hold every owner it was sent to (SHARD-v2 ix-guard): an owner that
/// could not answer is never omitted from the conjunction, it makes the activation refuse, retryably
/// ([`rtdb_writer::errors::INCOMPLETE`]).
pub(in crate) fn require_every_owner(round: &ReadSet, owed: &BTreeMap<ReadKey, u32>) -> Result<()> {
    for (key, owners) in owed {
        let ReadKey::Coverage { table, identity, generation } = key else { continue };
        let answered = round.coverage(table, identity, *generation)?.owners;
        if answered != *owners {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "An owner of a placed table did not answer whether its sections cover an index")
                .with_context("owners", u64::from(*owners).into())
                .with_context("answered", u64::from(answered).into()));
        }
    }
    Ok(())
}

/// The witnessed guards of `request`, and the witnesses its answer guards carry (SHARD-v2 R38), judged over every owner at the ordered predecessor (SHARD-v2 R43), `None` where the request
/// has none or the database has no placement (N = 1: the decision evaluates the witness at its own head, as today).
///
/// Every owner of the database, a membership owner that receives no share and writes nothing included, supplies its part of each
/// witness read at the decision's predecessor `before` in `Use::Unchanged`, over the places it owns there, each routed under its own
/// table ([`crate::owner::reads::witness::ordered_witness_part`]); all the parts of one witness are judged **once**
/// ([`rtdb_tx::transact::judge_unchanged_witness_parts`]) in the round that needs it. An owner whose evidence cannot be
/// collected (no peer to read it through, a state below the retention floor) refuses: missing or retired evidence never reads as
/// no change. The judgments are carried on a copy of the request, which the decision takes as the guard's answer in place of
/// evaluating the witness at its own head, so it neither judges owners separately nor advances the observed version line through
/// the data owners alone.
///
/// An indexed Absent or Unchanged guard (a place set resolved through a registry) is selected over the same owners at the same
/// pin ([`select_indexed_guards`]): Home's version line fixes its one basis cut, each owner replays the registry members of the
/// cells it owns, the destinations are deduplicated, and for Unchanged the registry's first change is judged once over every
/// owner's part. The data-cell owners stay among the collected heads, so the decision's reads at `v − 1` judge the destinations.
async fn judge_witnessed(
    head: &HeadState, buffers: &Arc<BufferPool>, peers: Option<&PeerContext<'_>>, own: ShardId, request: &mut GuardedWrite,
    typed_places: rtdb_tx::typed::placer::TypedPlaces, round: GuardRound,
) -> Result<()> {
    use rtdb_typed::submit::Guard;
    use rtdb_tx::transact::{OwnerJudgment, OwnerKeptPartials, judge_unchanged_witness_parts};
    request.open_guard_round(round).await;
    let Some((_, submit)) = request.adapter_submit() else { return Ok(()) };
    let guards = round.guards(submit);
    let mut witnessed = Vec::new();
    let mut answered = Vec::new();
    let mut indexed = BTreeSet::new();
    for guard in guards {
        match guard {
            Guard::Witnessed { sealed } => witnessed.extend(request.opened_witness(sealed).map(|witness| (sealed.as_slice(), witness))),
            Guard::Answer { sealed, recipe } => answered.extend(request.opened_answer(sealed, recipe).map(|answer| (sealed.as_slice(), answer))),
            guard => indexed.extend(guard.indexed_basis().map(|(predicate, since)| (predicate.clone(), since))),
        }
    }
    let placement = head.meta.shard_placement().clone();
    if placement.is_absent() || (witnessed.is_empty() && answered.is_empty() && indexed.is_empty()) {
        return Ok(());
    }
    let before = peers.map_or_else(|| head.cut().basis.version(), |peers| peers.before);
    let owners: BTreeSet<ShardId> = placement.placed_table_owners(own);
    let mut heads = vec![(own, head.clone())];
    for shard in owners.iter().copied().filter(|shard| *shard != own) {
        let Some(peers) = peers else {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A witnessed guard of a placed database needs every owner's part and has no peers to read them through")
                .with_context("shard", shard.0.into()));
        };
        let (state, _) = peers.state_at(shard, buffers).await?;
        heads.push((shard, state.head().clone()));
    }
    let locator = rtdb_tx::typed::placer::Locator::new(head, typed_places);
    let locate = |table: &rtdb_value::id::TableRef, name: &[u8]| locator.place(table, name);
    let unrestricted = rtdb_value::labels::ReaderScope::Unrestricted;
    let scope = request.read_scope().unwrap_or(&unrestricted);
    let invalid = rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness);
    let mut judged = request.clone();
    // A witnessed guard, and the witness an answer guard carries (SHARD-v2 R38): each is judged once over every owner's part
    // at the one pinned predecessor, by the common merge.
    let evidence = witnessed.iter().map(|(sealed, witness)| (*sealed, *witness))
        .chain(answered.iter().map(|(sealed, answer)| (*sealed, answer.witness())));
    for (sealed, witness) in evidence {
        // R77: a place census's premise is judged over every owner's postings, kept by cell custody and merged per place at the
        // pin, under the deciding writer's family mask; never owner by owner.
        if let Some(premise) = witness.footprint().place_census_premise() {
            let family = Arc::clone(head.snapshot().lineage_erasures());
            let judgment = crate::owner::reads::census::judge_placed_census(&heads, &placement, buffers, witness, premise, scope, &family, before).await?;
            judged = judged.with_owner_judgment(sealed.to_vec(), judgment);
            continue;
        }
        // R81: the range witness of one page of a census under a named hold is judged the same way, over the page's passed range
        // alone, and only while every owner keeps the hold it was issued under.
        if let Some(page) = witness.footprint().place_census_range_premise() {
            let family = Arc::clone(head.snapshot().lineage_erasures());
            let judgment = crate::owner::reads::census::judge_placed_census_range(&heads, &placement, buffers, witness, page, scope, &family, before).await?;
            judged = judged.with_owner_judgment(sealed.to_vec(), judgment);
            continue;
        }
        let mut parts = Vec::with_capacity(heads.len());
        let mut unreadable = false;
        for (shard, owner_head) in &heads {
            match crate::owner::reads::witness::ordered_witness_part(&placement, *shard, owner_head, buffers, witness, scope, before, &locate).await {
                Ok(part) => parts.push(part),
                Err(error) if error.is(&invalid) => unreadable = true,
                Err(error) => return Err(error),
            }
        }
        let judgment = if unreadable {
            OwnerJudgment::Invalid
        } else {
            let expiry = parts.iter().filter_map(rtdb_tx::transact::WitnessPart::expiry).min();
            match judge_unchanged_witness_parts(witness, parts, before) {
                Ok(first) => OwnerJudgment::Checked { first, expiry },
                Err(error) if error.is(&invalid) => OwnerJudgment::Invalid,
                Err(error) => return Err(error),
            }
        };
        judged = judged.with_owner_judgment(sealed.to_vec(), judgment);
    }
    if !indexed.is_empty() {
        judged = select_indexed_guards(judged, &indexed, &heads, &placement, buffers, peers, scope, before, &locate).await?;
    }
    if !answered.is_empty() {
        // The signed kept-count partials of the same owners at the same pin: an answer a changed witness flags is re-evaluated
        // over their sum (SHARD-v2 R57 §3.1), with the rows read across the owners at `v - 1` by the decision's read rounds.
        let partials = OwnerPartials { heads, placement, locator: locator.clone(), before };
        judged = judged.with_owner_kept(OwnerKeptPartials(Arc::new(partials)));
    }
    *request = judged;
    Ok(())
}

/// Selects each indexed guard of a placed database's request over every owner collected at the ordered predecessor `before`
/// (SHARD-v2 R43, R57 §3), and records the selection on `judged`. The basis is one cut of Home's version line: `before` for
/// Absent, the guard's `since` for Unchanged, timed once by the line ([`line_time`]) so every owner replays the same instant.
#[allow(clippy::too_many_arguments)]
async fn select_indexed_guards(
    mut judged: GuardedWrite, indexed: &BTreeSet<(rtdb_typed::filter::Predicate, Option<Version>)>, heads: &[(ShardId, HeadState)],
    placement: &rtdb_fold_persisted::history::ShardPlacement, buffers: &Arc<BufferPool>, peers: Option<&PeerContext<'_>>,
    scope: &rtdb_value::labels::ReaderScope, before: Version, locate: crate::owner::reads::witness::Locate<'_>,
) -> Result<GuardedWrite> {
    let Some((_, deciding)) = heads.first() else { return Ok(judged) };
    let database = deciding.cut().basis.database_id();
    for (predicate, since) in indexed {
        let basis = since.unwrap_or(before);
        let cut = Cut { basis: Basis::new(database, basis.0), system_time: line_time(peers, heads, buffers, basis).await? };
        let selection = select_indexed_guard(predicate, *since, cut, heads, placement, buffers, scope, before, locate).await?;
        judged = judged.with_owner_indexed_guard(predicate.clone(), *since, selection);
    }
    Ok(judged)
}

/// One indexed guard's selection over every owner (SHARD-v2 R43):
///
/// - **Registry owners by cell.** Each collected owner replays, at the basis cut, only the registry rows whose cell it owns at
///   `before`, under the request's reader scope (R18) and the family mask every owner folds at Home's versions (R52). A cell that
///   moved since the basis is replayed by its owner at `before`, which holds the history it adopted; a cell no owner can be named
///   for refuses the decision rather than dropping its members.
/// - **Deduplicated destinations.** The owners' members are one union ([`rtdb_typed::submit::IndexedGuardBasis::absorb`]).
/// - **One registry judgment.** For Unchanged, the registry evidence is judged once over every owner's part at `before`
///   ([`rtdb_tx::transact::judge_unchanged_witness_parts`]); evidence an owner no longer retains, or that an erase (R53) purged,
///   is unavailable, never unchanged.
/// - **Data-cell owners retained.** The destinations' owners are among `heads`, which the decision's reads at `v − 1` judge.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn select_indexed_guard(
    predicate: &rtdb_typed::filter::Predicate, since: Option<Version>, cut: Cut, heads: &[(ShardId, HeadState)],
    placement: &rtdb_fold_persisted::history::ShardPlacement, buffers: &Arc<BufferPool>, scope: &rtdb_value::labels::ReaderScope,
    before: Version, locate: crate::owner::reads::witness::Locate<'_>,
) -> Result<std::result::Result<rtdb_typed::submit::IndexedGuardSelection, rtdb_typed::submit::IndexedGuardError>> {
    use rtdb_typed::submit::{ChangeError, IndexedGuardBasis, IndexedGuardError, IndexedGuardSelection};
    let unavailable = IndexedGuardError::History(ChangeError::Unavailable);
    let invalid = rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness);
    let mut selected: Option<IndexedGuardBasis> = None;
    for (shard, owner_head) in heads {
        let refused = std::sync::Mutex::new(None);
        let owns = crate::owner::reads::witness::owns_at(placement, *shard, owner_head, before, locate, &refused);
        let part = rtdb_tx::transact::indexed_guard_part(owner_head, buffers, predicate, since, cut, scope, &owns).await?;
        drop(owns);
        if let Some(error) = refused.into_inner().expect("the refusal lock is not poisoned") {
            return Err(error);
        }
        let part = match part {
            Ok(part) => part,
            Err(error) => return Ok(Err(error)),
        };
        if let Some(selected) = selected.as_mut() {
            selected.absorb(part);
        } else {
            selected = Some(part);
        }
    }
    let Some(selected) = selected else { return Ok(Err(unavailable)) };
    let registry_changed = if since.is_some() {
        let mut parts = Vec::with_capacity(heads.len());
        for (shard, owner_head) in heads {
            match crate::owner::reads::witness::ordered_witness_part(placement, *shard, owner_head, buffers, &selected.registry, scope, before, locate).await {
                Ok(part) => parts.push(part),
                Err(error) if error.is(&invalid) => return Ok(Err(unavailable)),
                Err(error) => return Err(error),
            }
        }
        match rtdb_tx::transact::judge_unchanged_witness_parts(&selected.registry, parts, before) {
            Ok(first) => first,
            Err(error) if error.is(&invalid) => return Ok(Err(unavailable)),
            Err(error) => return Err(error),
        }
    } else {
        None
    };
    Ok(Ok(IndexedGuardSelection { data: selected.data, registry_changed }))
}

/// The system time of the one version line at `version` (SHARD-v2 ix-cut, R36): Home's, where its port holds it, else the greatest
/// batch time any collected owner records there. Never one owner's own time alone, which need not hold a batch at the version.
async fn line_time(
    peers: Option<&PeerContext<'_>>, heads: &[(ShardId, HeadState)], buffers: &Arc<BufferPool>, version: Version,
) -> Result<Timestamp> {
    if version.0 == 0 {
        return Ok(Timestamp::MIN);
    }
    if let Some(peers) = peers
        && let Some(time) = peers.port.cut_time(version).await?
    {
        return Ok(time);
    }
    let mut time = Timestamp::MIN;
    for (_, head) in heads {
        let current = head.cut();
        let recorded = if current.basis.position() == version.0 {
            Some(current.system_time)
        } else {
            rtdb_fold_persisted::persisted::recorded_time(head, buffers, version.0).await?
        };
        time = time.max(recorded.unwrap_or(Timestamp::MIN));
    }
    Ok(time)
}

/// Every owner's signed kept-count partials at the ordered predecessor `before` (SHARD-v2 R57 §3.1, R38, R45): the heads the
/// decision collected beside its own, each holding the partial of the places it owned there.
pub(crate) struct OwnerPartials {
    pub(crate) heads: Vec<(ShardId, HeadState)>,
    pub(crate) placement: rtdb_fold_persisted::history::ShardPlacement,
    pub(crate) locator: rtdb_tx::typed::placer::Locator,
    pub(crate) before: Version,
}

impl rtdb_tx::transact::OwnerKept for OwnerPartials {
    /// Every owner of any place a signed answer reads, at the pin (SHARD-v2 R38): the owner evidence its signed section or ranked
    /// replay merges, each owner kept to the places it held there. An owner of a place whose head was not collected at the pin
    /// has no evidence: `None`, which judges the answer an invalid witness. No places is the decider's own.
    fn answer_owners(&self, table: &rtdb_value::id::TableRef, places: &BTreeSet<Vec<u8>>) -> Result<Option<Vec<AnswerOwner>>> {
        let mut shards: BTreeSet<ShardId> = BTreeSet::new();
        for place in places {
            shards.extend(self.placement.owner_shards_at(self.locator.place(table, place), self.before.0)?);
        }
        if places.is_empty() {
            shards.extend(self.heads.first().map(|(own, _)| *own));
        }
        let mut owners = Vec::with_capacity(shards.len());
        for shard in shards {
            let Some((_, head)) = self.heads.iter().find(|(held, _)| *held == shard) else { return Ok(None) };
            let (placement, locator, table, before) = (self.placement.clone(), self.locator.clone(), table.clone(), self.before.0);
            let owns = {
                let (placement, locator, table) = (placement.clone(), locator.clone(), table.clone());
                Arc::new(move |place: &[u8]| Ok(placement.owner_shards_at(locator.place(&table, place), before)?.contains(&shard)))
            };
            let anchors = Arc::new(move |place: &[u8]| Ok(placement.owner_at(locator.place(&table, place).anchor_cell(), before)?.shard == shard));
            owners.push(AnswerOwner { shard, head: head.clone(), owns, anchors });
        }
        Ok(Some(owners))
    }

    fn places(&self, section: &rtdb_index::section::SectionKey, through: (Timestamp, u64)) -> Vec<Vec<u8>> {
        let places: BTreeSet<Vec<u8>> = self.heads.iter()
            .flat_map(|(_, head)| head.meta.kept_erased_places(section, through).map(<[u8]>::to_vec).collect::<Vec<_>>())
            .collect();
        places.into_iter().collect()
    }

    /// Each owner's partial of the place, own and absorbed, merged by admission time (never one owner's alone). Only the owners of
    /// the place at the pinned predecessor contribute, as a read sums them ([`crate::tiling`]).
    fn timeline(&self, section: &rtdb_index::section::SectionKey, place: &[u8], through: (Timestamp, u64)) -> Result<Vec<(Timestamp, u64)>> {
        let at = self.locator.place(&section.table, place);
        let owners = self.placement.owner_shards_at(at, self.before.0)?;
        let mut merged: BTreeMap<Timestamp, u64> = BTreeMap::new();
        for (shard, head) in &self.heads {
            if !owners.contains(shard) {
                continue;
            }
            for (time, count) in head.meta.kept_count_timeline(section, place, through) {
                *merged.entry(time).or_default() += count;
            }
        }
        Ok(merged.into_iter().collect())
    }

    /// Each owner's grouped residue of the place, own and absorbed, combined before overflow (SHARD-v2 R44, R57 §3.1): only the
    /// owners of the place at the pinned predecessor contribute, each read at its own cut through `cut`'s time and version.
    fn grouped(
        &self, section: &rtdb_index::section::SectionKey, place: &[u8], prefix: &[u8], cut: rtdb_value::coord::TimedCut,
        valid_until: Timestamp, width: usize,
    ) -> Result<rtdb_index::section::WideSummary> {
        let owners = self.placement.owner_shards_at(self.locator.place(&section.table, place), self.before.0)?;
        let mut total = rtdb_index::section::WideSummary::zero(width);
        for (_, head) in self.heads.iter().filter(|(shard, _)| owners.contains(shard)) {
            let (partial, _) = head.meta.grouped_carries_at(section, prefix, cut, valid_until, width)?;
            total = total.add_expiry(&partial)?;
        }
        Ok(total)
    }
}

/// Every owner's exact unique-key claims of `keys` (each a table and the place its key lies at) at the pinned predecessor `before`
/// (SHARD-v2 R45), from the heads the decision collected beside its own at the pin: each owner of a key's place
/// at the pin is asked once, by `read`, which answers the claims its head holds. An owner whose head was not collected refuses
/// the whole set, so no owner's claim is left out; a giver that no longer owns the place at the pin is never asked. The set
/// travels to the `Xact`'s decision on the request ([`GuardedWrite::with_unique_claims`]); what the claims mean for a unique
/// condition over the ordered overlay is the typed decision's.
pub fn assemble_unique_claims(
    heads: &[(ShardId, HeadState)], placement: &rtdb_fold_persisted::history::ShardPlacement, locator: &rtdb_tx::typed::placer::Locator,
    before: Version, keys: &[(rtdb_value::id::TableRef, Vec<u8>)],
    mut read: impl FnMut(ShardId, &HeadState) -> Result<Vec<rtdb_tx::transact::UniqueClaim>>,
) -> Result<rtdb_tx::transact::UniqueClaims> {
    let mut owners = BTreeSet::new();
    for (table, place) in keys {
        owners.extend(placement.owner_shards_at(locator.place(table, place), before.0)?);
    }
    let mut claims = rtdb_tx::transact::UniqueClaims::new(before);
    for owner in owners {
        let head = heads.iter().find(|(shard, _)| *shard == owner).map(|(_, head)| head).ok_or_else(|| not_running(owner))?;
        claims.insert_owner(owner.0, read(owner, head)?)?;
    }
    Ok(claims)
}

/// Today's read rounds (`resolve_rounds`), each round's keys read where they lie (§6.3 step 3): this shard's own at its
/// head, every other shard's exactly at the version below the decision's ([`PeerContext`]). Without peers, and at
/// N = 1, it is `resolve_rounds` itself.
///
/// `answers` are the signed answer replays the decision's guard judge requests (SHARD-v2 R38), served between its read rounds,
/// each on the head of the one owner of its places that the judge pinned at `v - 1`; only a decision with peers takes them.
pub(super) async fn resolve_across(
    pipeline: &mut SpeculativeHead, buffers: &Arc<BufferPool>, peers: Option<PeerContext<'_>>, own: ShardId, request: &GuardedWrite,
    admission: &mut Admission, typed_places: rtdb_tx::typed::placer::TypedPlaces,
    mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet, &GuardedWrite, Option<&AnswerReplays>) -> Result<Decision>,
) -> Result<Decision> {
    let head = pipeline.read_head(request)?;
    let keys = pipeline.read_keys(request, None);
    if peers.is_none() && head.meta.shard_placement().is_absent() {
        require_peers_for(&head, &keys, own)?;
        let decide = failing_closed(head, own, |pipeline, reads| decide(pipeline, reads, request, None));
        return resolve_rounds(pipeline, buffers, request, None, admission, decide).await;
    }
    let memory = pipeline.durable().memory();
    let answers = if head.meta.shard_placement().is_absent() { AnswerReplays::new(memory) } else { AnswerReplays::across_owners(memory) };
    let mut ordered = OrderedGuards { request: request.clone(), answers, typed_places };
    judge_witnessed(&head, buffers, peers.as_ref(), own, &mut ordered.request, typed_places, GuardRound::Selection).await?;
    resolve_keys_across(pipeline, buffers, peers.as_ref(), own, head, keys, Some(ordered), admission, |pipeline, reads, ordered| {
        let ordered = ordered.expect("ordered guard rounds for a write");
        decide(pipeline, reads, &ordered.request, Some(&ordered.answers))
    }).await
}

/// Guard evidence belongs to one granted decision and accumulates only at its pinned predecessor.
struct OrderedGuards {
    request: GuardedWrite,
    answers: AnswerReplays,
    typed_places: rtdb_tx::typed::placer::TypedPlaces,
}

/// [`resolve_across`] for a kernel request that is no write: a fork family member's resolution of a family erase (R5c),
/// whose unit seek reads the `units` index entries and the rows they name on every shard at the version below the
/// decision's, so the versions it erases are those of every shard's own rows and not home's alone. Without peers it
/// reads this shard's head alone, as [`resolve_across`] does.
pub(super) async fn resolve_kernel_across(
    pipeline: &mut SpeculativeHead, buffers: &Arc<BufferPool>, peers: Option<PeerContext<'_>>, own: ShardId, kernel: &Request,
    admission: &mut Admission, mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let (head, keys) = pipeline.read_keys_for(kernel, None)?;
    match peers {
        Some(peers) => resolve_keys_across(pipeline, buffers, Some(&peers), own, head, keys, None, admission,
            |pipeline, reads, _| decide(pipeline, reads)).await,
        None => {
            require_peers_for(&head, &keys, own)?;
            let decide = failing_closed(head.clone(), own, decide);
            resolve_prefetched(pipeline, head, buffers, keys, admission, decide).await
        }
    }
}

/// `decide` without peers, refusing the keys it asks for in a later round as [`require_peers_for`] refuses the first
/// round's: a decision does not grow into a placed table it could not have read.
fn failing_closed(
    head: HeadState, own: ShardId, mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision> {
    move |pipeline, reads| {
        let decided = decide(pipeline, reads)?;
        if let Decision::NeedReads(more) = &decided {
            require_peers_for(&head, more, own)?;
        }
        Ok(decided)
    }
}

/// The read rounds of [`resolve_across`], from the head the decision reads at and its first-round `keys`.
async fn resolve_keys_across(
    pipeline: &mut SpeculativeHead, buffers: &Arc<BufferPool>, peers: Option<&PeerContext<'_>>, own: ShardId,
    head: HeadState, mut keys: BTreeSet<ReadKey>, mut ordered: Option<OrderedGuards>, admission: &mut Admission,
    mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet, Option<&OrderedGuards>) -> Result<Decision>,
) -> Result<Decision> {
    // The coordinator folded every raise below its grant (A13): a decision whose `v - 1` lies below the floor is refused.
    if let Some(peers) = peers { retired_below(head.meta.raised_floor(), peers.before)?; }
    let cut = head.cut();
    let binding = ordered.as_ref().is_some_and(|ordered| has_bindings(&ordered.request));
    let mut reads: Option<ReadSet> = None;
    let mut foreign: BTreeMap<ShardId, (TransactState, Cut)> = BTreeMap::new();
    loop {
        let round = if let Some(peers) = peers {
            let mut split = split_keys(&head, keys, peers.own, &peers.local);
            let owed = owners_owed(&split);
            let coverage = coverage_owners(&head, &split);
            let own = split.remove(&peers.own).unwrap_or_default();
            let mut round = prefetch(&head, buffers, &own, cut, admission).await?;
            round.read_across(peers.before.0);
            for (shard, keys) in split {
                if !foreign.contains_key(&shard) {
                    let state = if binding {
                        tokio::time::timeout(SLOT_WINDOW_MAX, async {
                            peers.peers.refresh_binding_peer(shard).await?;
                            peers.state_at(shard, buffers).await
                        }).await.map_err(|_| binding_incomplete())?.map_err(|_| binding_incomplete())?
                    } else {
                        peers.state_at(shard, buffers).await?
                    };
                    foreign.insert(shard, state);
                }
                if let Some((state, at)) = foreign.get(&shard) {
                    if binding {
                        let map = head.meta.shard_placement();
                        let source = state.head().meta.shard_placement();
                        let reader = peers.peers.peer(shard).ok_or_else(binding_incomplete)?;
                        for cell in keys.iter().filter_map(binding_read_cell) {
                            let expected = map.owner_at(cell, peers.before.0).map_err(|_| binding_incomplete())?;
                            let actual = source.owner_at(cell, peers.before.0).map_err(|_| binding_incomplete())?;
                            if expected.shard != shard || actual != expected
                                || expected.epoch.is_some_and(|epoch| epoch != reader.epoch())
                                || state.cut().basis.position() > peers.before.0
                            {
                                return Err(binding_incomplete());
                            }
                        }
                    }
                    round.adopt(prefetch(state.head(), buffers, &keys, *at, admission).await?)?;
                }
            }
            require_every_owner(&round, &owed)?;
            // SHARD-v2 R57 §4: each owner asked a placed table's Coverage names the cells it answers for at the pinned cut by its
            // own placement map, and the answers tile the whole cell space against the reader's map at that cut, home naming its
            // gap ranges. An owner left out, or two naming one cell, refuses the read `incomplete`.
            if !coverage.is_empty() {
                let mut answers = Vec::with_capacity(coverage.len());
                for shard in &coverage {
                    let named = if *shard == peers.own {
                        head.meta.shard_placement()
                    } else {
                        foreign.get(shard).map(|(state, _)| state.head().meta.shard_placement()).ok_or_else(|| not_running(*shard))?
                    };
                    answers.push(crate::placement::tiling::Answer::named_by(named, *shard, peers.before.0)?);
                }
                crate::placement::tiling::require_tiling(head.meta.shard_placement(), peers.before.0, &rtdb_value::cell::CellRange::ALL, &answers)?;
            }
            round
        } else {
            require_peers_for(&head, &keys, own)?;
            prefetch(&head, buffers, &keys, cut, admission).await?
        };
        let mut set = match reads.take() {
            Some(mut reads) => {
                reads.merge(round)?;
                reads
            }
            None => round,
        };
        if peers.is_none() { pipeline.settle_deadline_reads(&head, &mut set, admission).await?; }
        let decided = pipeline.within_room(admission.staging_room(), |pipeline| decide(pipeline, &set, ordered.as_ref()))?;
        reads = Some(set);
        match decided {
            Decision::NeedReads(more) => {
                // SHARD-v2 R38: a flagged signed answer is replayed before the next round, on the head its one owner held at the
                // pin (the decision's own where it owns every place); the judge asked for it with no more keys.
                if let Some(ordered) = &mut ordered {
                    ordered.answers.read_at(&head, buffers, admission).await?;
                    if let Some(branch) = ordered.answers.requested_arm() {
                        judge_witnessed(&head, buffers, peers, own, &mut ordered.request, ordered.typed_places, GuardRound::Arm(branch)).await?;
                        ordered.answers.arm_loaded(branch);
                    }
                }
                keys = more;
            }
            decided @ Decision::Append { .. } => {
                admission.hold_staged(pipeline.newest_staged_bytes())?;
                return Ok(decided);
            }
            decided => return Ok(decided),
        }
    }
}

/// What a cross-shard transaction decides (SHARD-v2 §4): a write whose rows lie on several shards, or a router change of a
/// place several shards own, ordered over every owner of the place as one `Xact` (SHARD-v2 R57 §3: a router is per (table,
/// place, owner), and its stage, activation and taint are one decision every owner copies, so every owner holds the same
/// generation at the same version). A router change takes no claim, no window and no joined write.
#[derive(Clone, Copy)]
pub(super) enum CrossWork<'r, 'a> {
    Write(&'r Ready<'a>),
    /// A router change, an anchor change (SHARD-v2 §5.1 K4) or a member's derived erase (K12): a kernel request. `scoped` is the
    /// erase by unit a derived erase carries.
    Router { kernel: &'r Request, planned: &'r rtdb_fold_core::erasure::LedgerMark, scoped: Option<&'r ScopedDecision> },
    /// A write that erases by unit in a database that scopes its erases (SHARD-v2 §5.1 K5, K6): its `Xact` carries `scoped`.
    Scoped { ready: &'r Ready<'a>, scoped: &'r ScopedDecision },
}

impl<'r, 'a> CrossWork<'r, 'a> {
    /// The write it runs, scoped or not.
    fn write(&self) -> Option<&'r Ready<'a>> {
        match *self {
            Self::Write(ready) | Self::Scoped { ready, .. } => Some(ready),
            Self::Router { .. } => None,
        }
    }

    /// The erase by unit its `Xact` carries (SHARD-v2 §5.1 K5).
    fn scoped_decision(&self) -> Option<&'r ScopedDecision> {
        match *self {
            Self::Write(_) => None,
            Self::Router { scoped, .. } => scoped,
            Self::Scoped { scoped, .. } => Some(scoped),
        }
    }

    fn scoped(&self) -> Option<&'r ScopedAsk> {
        self.scoped_decision().map(|scoped| &scoped.ask)
    }

    fn scoped_attempt(&self) -> Option<FreezeAttempt> {
        self.scoped_decision().map(|scoped| scoped.attempt)
    }
}

impl CrossWork<'_, '_> {
    /// The transaction its `Xact` names, which a retry of the same work names again.
    fn transaction(&self) -> Result<[u8; 32]> {
        match self {
            Self::Write(ready) | Self::Scoped { ready, .. } => Ok(transaction_id(&ready.transact)),
            Self::Router { kernel, .. } => {
                let key = super::routers::kernel_key(kernel)?;
                let mut digest = Sha256::new();
                digest.update(b"rtdb/shard/xact/router/v1");
                digest.update(&key.key);
                Ok(digest.finalize().into())
            }
        }
    }

    /// The ask of its framed grant.
    fn ask(&self, floor: Timestamp) -> Ask {
        match self {
            Self::Write(ready) | Self::Scoped { ready, .. } => Ask::of(&ready.transact, floor, false),
            Self::Router { .. } => Ask {
                floor, time: rtdb_tx::system_time::TimeReq::Observed(floor.0), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false,
            },
        }
    }

    /// The claims its decision opens.
    fn claims(&self) -> Vec<Claim> {
        match self {
            Self::Write(ready) | Self::Scoped { ready, .. } => ready.transact.claims().cloned().collect(),
            Self::Router { .. } => Vec::new(),
        }
    }

    /// The upper bound of its window, judged once at the coordinator (SHARD-v2 §6).
    fn before(&self) -> Option<Timestamp> {
        match self {
            Self::Write(ready) | Self::Scoped { ready, .. } => ready.transact.window.before,
            Self::Router { .. } => None,
        }
    }

    /// Whether a grant past its window refuses it by kind, without a decision (R55): a plain write's.
    fn late_by_kind(&self) -> bool {
        matches!(self, Self::Write(ready) | Self::Scoped { ready, .. } if ready.transact.adapter_submit().is_none())
    }
}

/// How one attempt at a cross-shard transaction ended.
enum Attempted {
    EraseDeferred(crate::EraseDeferred),
    /// Its `Xact` committed it: its receipt.
    Committed(Receipt),
    /// Its decision appended nothing, and its `Xact` refused: the decision's answer.
    Answered(Result<Receipt>),
    /// Its decision wrote on shards its grant named no participant for (§6.3 step 4): the shards it wrote.
    Missed(BTreeSet<ShardId>),
    /// Its decision read a write sharing its append that the fold-set check at the append withdrew (SHARD-v2 §5.1 K10): its
    /// `Xact` refused, and it is decided again.
    Withdrawn,
}

/// The single-shard writes that share a cross-shard transaction's grant and append, and their answers once it is over.
struct Joined<'a, 'b> {
    writes: &'a [Ready<'b>],
    replies: Vec<Result<Receipt>>,
}

/// What a cross-shard decision came to.
enum Decided {
    /// It writes: each participant's share, and the transaction's receipt.
    Writes { shares: Vec<Share>, receipt: Receipt },
    Answered(Result<Receipt>),
    Missed(BTreeSet<ShardId>),
    /// It read a write sharing its append that the fold-set check at the append withdrew (SHARD-v2 §5.1 K10).
    Withdrawn,
}

impl ShardWriter {
    /// Sends this writer's reads of the other shards through `peers` from now on (SHARD-v1 §6.3 step 3); the shard
    /// runtime calls it before the writer runs. A writer without peers reads its own places only.
    pub(crate) fn read_peers(&mut self, peers: Arc<dyn PeerReads>) { self.peers = Some(peers); }

    /// The shards a cross-shard transaction of `ready` holds as participants (SHARD-v2 §4 X1): this writer and every shard
    /// owning a place of a row it writes, by this writer's placement map. A shard the transaction only reads is no
    /// participant (R56): it is validated at the granted version through [`PeerContext::state_at`], at `v − 1` on its
    /// durable prefix (X2), and takes no hold, no copy and no entry in a Mark. The argument is in [`PeerContext::state_at`]. `None` while it writes only this shard's
    /// places, or this writer has no peers to read the others through, or it is not plain row work.
    pub(super) fn cross_participants(&self, ready: &Ready<'_>, claimed: &BTreeSet<ShardId>) -> Option<BTreeSet<ShardId>> {
        self.peers.as_ref()?;
        if !matches!(ready.kind, Kind::Plain | Kind::Granted { .. }) {
            return None;
        }
        // An expiry sweep is its owner's alone. Any other typed submission is row work at the places its rows name
        // ([`row_cells`]): one whose owners are several is a cross-shard transaction, its coordinator the owner of its
        // anchor (SHARD-v2 §4).
        if ready.transact.adapter_submit().is_some_and(|(_, submit)| submit.sweep_entries().is_some()) {
            return None;
        }
        let placement = self.head().meta.shard_placement();
        let mut shards: BTreeSet<ShardId> = row_cells(&ready.transact, self.head()).into_iter()
            .map(|cell| placement.owner(cell).shard).collect();
        // A guard over a split place reads every owner of it, and commits over them (SHARD-v2 R57 §5).
        shards.extend(claimed.iter().copied());
        // A publication across owners settles every owner that holds a part of it, in its share (SHARD-v2 R37, R57 §7).
        if let Some(settlements) = ready.transact.owner_settlements() {
            shards.extend(settlements.keys().copied());
        }
        // A reaction edit reaches every custody owner in its share (SHARD-v2 R73, R57 §1): every owner holds the enrollments
        // and their stock, so an enrollment or a withdrawal edits each custody root, and a logical cursor's covered cells are
        // those of its member place, whose custody slots any owner of a cell of the place holds. An advance names no table to
        // locate its place by, so every owner is asked; one holding no slot of the cursor covers nothing. A Publish whose staged
        // parts or terminal carry reaction edits is one such edit, its manifest settled in the same `Xact` (R37, R57 §7).
        if super::reacts(&ready.transact) || ready.transact.span_grant().is_some() {
            shards.extend(super::custody_owners(placement));
        }
        if shards.iter().all(|shard| *shard == self.shard) {
            return None;
        }
        shards.insert(self.shard);
        Some(shards)
    }

    /// Replans an unframed binding discovery as R56 attach work. A freeze releases the grant and
    /// returns to the writer handle's park so the lane can fold copies and run freeze-clear work.
    pub(super) async fn transact_binding(&mut self, ready: &Ready<'_>, claimed: &BTreeSet<ShardId>) -> Result<Receipt> {
        let mut extra = BTreeSet::new();
        let mut plans = BTreeSet::new();
        let mut closures = BTreeSet::new();
        for _ in 0..=BINDING_REPLANS_MAX {
            let placement = self.head().meta.shard_placement().version();
            let mut participants = self.cross_participants(ready, claimed).unwrap_or_default();
            if !extra.is_empty() {
                participants.extend(extra.iter().copied());
                participants.insert(self.shard);
            }
            let result = if participants.is_empty() {
                let mut local = ready.again();
                if let Some(settlement) = ready.transact.owner_settlements().and_then(|owners| owners.get(&self.shard)) {
                    crate::staging::judge_owner_settlement(self.head(), settlement, ready.transact.reader_scope_token())?;
                    local.transact = std::borrow::Cow::Owned(ready.transact.as_ref().clone().settle_at_owner(self.shard)?);
                }
                self.transact_batch(&[local]).await.pop().expect("one binding reply")
            } else {
                if self.peers.is_none() { return Err(binding_incomplete()); }
                self.transact_cross(ready, participants).await
            };
            match result {
                Err(error) if error.code == rtdb_tx::errors::BINDING_PARTICIPANTS => {
                    let Some(owners) = error.context.get("participants").and_then(|owners| owners.as_array()) else {
                        return Err(binding_incomplete());
                    };
                    let Some(owners) = owners.iter().map(|owner| {
                        owner.as_u64().and_then(|owner| u32::try_from(owner).ok()).map(ShardId)
                    }).collect::<Option<BTreeSet<_>>>() else {
                        return Err(binding_incomplete());
                    };
                    if !plans.insert((placement, owners.clone())) {
                        return Err(binding_incomplete());
                    }
                    extra = owners;
                }
                Err(error) if error.code == rtdb_tx::errors::BINDING_CLOSURE => {
                    let Some(digest) = error.context.get("unit-digest").and_then(|digest| digest.as_str()) else {
                        return Err(binding_incomplete());
                    };
                    if !closures.insert(digest.to_owned()) {
                        return Err(binding_incomplete());
                    }
                    extra.clear();
                    self.catch_up().await.map_err(binding_error)?;
                }
                result => return result.map_err(binding_error),
            }
        }
        Err(binding_incomplete())
    }

    /// Runs `ready`, which writes on the shards `participants` beside this one, as a cross-shard transaction (SHARD-v2
    /// §4) and answers it. A definite `Stale` re-admits it after catching up, as a batch's does; a write miss retries
    /// it naming the shards its decision wrote, and every shard after two misses.
    pub(super) async fn transact_cross(&mut self, ready: &Ready<'_>, participants: BTreeSet<ShardId>) -> Result<Receipt> {
        self.transact_cross_from(CrossWork::Write(ready), participants, 0).await
    }

    /// [`Self::transact_cross`] after `misses` write misses already (§6.3 step 4).
    pub(super) async fn transact_cross_from(&mut self, work: CrossWork<'_, '_>, participants: BTreeSet<ShardId>, misses: usize) -> Result<Receipt> {
        self.hold_family().await?;
        let mut participants = participants;
        // A write's spend of `U` is held in this owner's block before it is admitted (SHARD-v2 R59); a router change holds its own.
        if let Some(ready) = work.write() {
            self.hold_quota_for([&*ready.transact]).await?;
        }
        let mut readmissions = 0;
        let mut misses = misses;
        let mut alone = Joined { writes: &[], replies: Vec::new() };
        loop {
            if work.write().and_then(|ready| ready.transact.span_grant()).is_some() {
                participants.extend(super::custody_owners(self.head().meta.shard_placement()));
            }
            match self.cross_attempt(work, &participants, &mut alone, None).await {
                Ok(Attempted::EraseDeferred(_)) => unreachable!("ordinary grants carry no erase turn"),
                Ok(Attempted::Committed(receipt)) => return Ok(receipt),
                Ok(Attempted::Answered(reply)) => return reply,
                // SHARD-v2 §5.1 K10: decided over a write withdrawn at the append; decided again, under the mask read again.
                Ok(Attempted::Withdrawn) => {
                    readmissions += 1;
                    if readmissions > READMISSIONS {
                        return Err(super::fold_set::decided_over_refused());
                    }
                    self.hold_committed().await?;
                }
                Ok(Attempted::Missed(wrote)) => {
                    misses += 1;
                    participants.extend(wrote);
                    if misses >= MISSES_BEFORE_ALL {
                        let placement = self.head().meta.shard_placement();
                        participants.extend(placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()));
                        participants.insert(ShardId::HOME);
                    }
                    if misses > MISSES_BEFORE_ALL {
                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A cross-shard transaction granted every shard wrote on another"));
                    }
                }
                Err(error) => {
                    self.pipeline.withdraw();
                    self.uncertain |= !is_definite(&error) && !error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::SpanBusy));
                    let retry = is_stale(&error) && readmissions < READMISSIONS && match self.catch_up().await {
                        Ok(()) => !self.fenced(),
                        Err(_) => false,
                    };
                    if !retry {
                        return Err(error);
                    }
                    readmissions += 1;
                    // A re-admitted transaction decides under the committed mask read again (SHARD-v2 §5.1 K9).
                    self.hold_committed().await?;
                }
            }
        }
    }

    pub(super) async fn transact_erase_cross(
        &mut self, work: CrossWork<'_, '_>, participants: BTreeSet<ShardId>, erase: EraseWork<'_>,
    ) -> Result<EraseCross> {
        self.hold_family().await?;
        if let Some(ready) = work.write() {
            self.hold_quota_for([&*ready.transact]).await?;
        }
        let mut alone = Joined { writes: &[], replies: Vec::new() };
        match self.cross_attempt(work, &participants, &mut alone, Some(erase)).await {
            Ok(Attempted::Committed(receipt)) => Ok(EraseCross::Done(receipt)),
            Ok(Attempted::Answered(reply)) => reply.map(EraseCross::Done),
            Ok(Attempted::EraseDeferred(deferred)) => Ok(EraseCross::Deferred(deferred)),
            Ok(Attempted::Missed(parties)) => Ok(EraseCross::Replan(parties)),
            Ok(Attempted::Withdrawn) => Ok(EraseCross::Replan(BTreeSet::new())),
            Err(error) => {
                self.pipeline.withdraw();
                self.uncertain |= !is_definite(&error)
                    && !crate::is_moved(&error)
                    && error.code != rtdb_fold_persisted::errors::UNIT_ERASING
                    && error.code != crate::errors::PLACE_DRAINING;
                Err(error)
            }
        }
    }

    /// Runs `ready`, a cross-shard transaction, and the writes `neighbours` queued ahead of it, and answers each in order
    /// (SHARD-v2 §4 X4, R56). The writes share the transaction's grant and its append ([`Joined`]); a refusal stays per
    /// request. Where they cannot share it (none queued, a write that may gate, an unsettled outcome, a transaction that
    /// cannot be admitted), they run as the batch they were and the transaction alone, as before.
    pub(super) async fn transact_cross_after(
        &mut self, neighbours: &[Ready<'_>], ready: &Ready<'_>, participants: BTreeSet<ShardId>,
    ) -> Vec<Result<Receipt>> {
        // The spend of `U` of the transaction and the writes that may share its append is held in this owner's block first (SHARD-v2 R59).
        if let Err(error) = self.hold_quota_for(neighbours.iter().map(|neighbour| &*neighbour.transact).chain([&*ready.transact])).await {
            let mut results = vec![Err(error.clone()); neighbours.len()];
            results.push(Err(error));
            return results;
        }
        let mut replies = self.transact_cross_after_once(neighbours, ready, participants).await;
        // A neighbour decided in the shared append whose spend of an escrowed bound moved a row another shard holds runs again
        // as an `Xact` with it (SHARD-v2 R59); the transaction's own reply is its own.
        let decided = replies.len().min(neighbours.len());
        self.replan_bound_spends(neighbours, &mut replies[..decided]).await;
        replies
    }

    async fn transact_cross_after_once(
        &mut self, neighbours: &[Ready<'_>], ready: &Ready<'_>, participants: BTreeSet<ShardId>,
    ) -> Vec<Result<Receipt>> {
        let gates = neighbours.iter().any(|neighbour| self.shard == ShardId::HOME && may_gate(&neighbour.transact));
        let shared = !neighbours.is_empty() && !gates && !self.uncertain
            && self.hold_family().await.is_ok() && self.admit_cross(&ready.transact).await.is_ok();
        if !shared {
            let mut replies = if neighbours.is_empty() { Vec::new() } else { self.transact_batch(neighbours).await };
            replies.push(self.transact_cross(ready, participants).await);
            return replies;
        }
        let mut joined = Joined { writes: neighbours, replies: Vec::new() };
        match self.cross_attempt(CrossWork::Write(ready), &participants, &mut joined, None).await {
            Ok(Attempted::EraseDeferred(_)) => unreachable!("ordinary grants carry no erase turn"),
            Ok(Attempted::Committed(receipt)) => {
                joined.replies.push(Ok(receipt));
                joined.replies
            }
            Ok(Attempted::Answered(reply)) => {
                joined.replies.push(reply);
                joined.replies
            }
            // SHARD-v2 §5.1 K10: a write ahead of it was refused at the append and the writes above it withdrawn; those run again,
            // then the transaction, which read them, runs again as it would alone.
            Ok(Attempted::Withdrawn) => {
                let mut replies = joined.replies;
                self.rerun_cascaded(neighbours, &mut replies).await;
                replies.push(self.transact_cross(ready, participants).await);
                replies
            }
            // The writes landed with the transaction's `Refuse`; it retries naming the shards its decision wrote.
            Ok(Attempted::Missed(wrote)) => {
                let mut replies = joined.replies;
                let mut participants = participants;
                participants.extend(wrote);
                replies.push(self.transact_cross_from(CrossWork::Write(ready), participants, 1).await);
                replies
            }
            Err(error) => {
                self.pipeline.withdraw();
                self.uncertain |= !is_definite(&error);
                if !is_definite(&error) {
                    // Whether the append landed is unknown, for the writes as for the transaction.
                    let mut results = vec![Err(error.clone()); neighbours.len()];
            results.push(Err(error));
            return results;
                }
                // Refused definitely: nothing of the append landed and their versions were released. The writes run as
                // the batch they were, then the transaction retries as it would alone.
                let mut replies = self.transact_batch(neighbours).await;
                let retry = is_stale(&error) && match self.catch_up().await {
                    Ok(()) => !self.fenced(),
                    Err(_) => false,
                };
                replies.push(if retry { self.transact_cross(ready, participants).await } else { Err(error) });
                replies
            }
        }
    }

    /// Admission of a cross-shard transaction (§3 step 2): its anchor is this shard's, it is row work, it takes no
    /// terminal, and its bytes fit this shard's `U`. Its rows on other shards are the transaction's, not misroutes.
    async fn admit_cross(&self, request: &GuardedWrite) -> Result<Admission> {
        // R84 §3.1: only home's ordered global can write a tenure fence register.
        if request.adapter_submit().is_some_and(|(_, submit)| submit.sets_global()) {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "A named global mutation must be decided by Home"));
        }
        if request.adapter_submit().is_some_and(|(_, submit)| submit.has_fence_writes()) {
            return Err(super::typed_global_mixed());
        }
        if request.validates_only() {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "A shard writer runs no validation; it answers at a read"));
        }
        let placement = self.head().meta.shard_placement();
        let owner = placement.owner(request.anchor.anchor_cell());
        if owner.shard != self.shard {
            return Err(moved(placement.version(), owner.shard));
        }
        if let Some((_, submit)) = request.adapter_submit().filter(|(_, submit)| submit.sweep_entries().is_none()) {
            // A typed submission is a cross-shard transaction wherever its rows lie, unless it is a global record (a
            // definition, a drop, or an erase by unit the database does not scope), which writes no place another shard owns
            // (SHARD-v2 §5, §5.1 K1, R71).
            let reach = rtdb_tx::typed::spread::reach(self.head().snapshot(), submit);
            if !reach.is_home() {
                reach.anchor(placement).ok_or_else(super::typed_global_mixed)?;
            }
        } else if home_only(request) {
            return Err(Anomaly::from_code(crate::errors::SHARD_CROSS_SHARD,
                "A definition, custody change or other operation only home runs is a global record, never a cross-shard transaction"));
        }
        // A system `Xact` moves this owner's block of `U` itself, so it is admitted outside it (SHARD-v2 R59).
        if super::system::is_system(request) {
            return self.unpublished.admit_system(request.admission_bytes()?);
        }
        // SHARD-v2 §6 lifts SHARD-v1's A3: a timed write is admitted across shards, its window judged once at the
        // coordinator ([`ShardWriter::cross_attempt`]).
        let max_l0 = {
            let head = self.pipeline.durable().head();
            request.tables().iter().map(|table| head.catalog().l0_count(table)).max().unwrap_or(0)
        };
        self.admit_quota(request.admission_bytes()?, max_l0, super::erases(request)).await
    }

    /// Admission of `work` (§3 step 2): a write's by [`Self::admit_cross`], a router change's by the router port's own fences
    /// ([`Self::admit_router`]): the planned ledgers, the coordinator's authority over the place, and its quota.
    async fn admit_work(&mut self, work: CrossWork<'_, '_>) -> Result<Admission> {
        match work {
            CrossWork::Write(ready) | CrossWork::Scoped { ready, .. } => self.admit_cross(&ready.transact).await,
            CrossWork::Router { kernel, planned, .. } => self.admit_router(planned, kernel).await,
        }
    }

    /// One attempt (SHARD-v2 §4 X1 to X8): the grant, the decision at `(v, t)` reading every shard at `v − 1`, the shares,
    /// the wait for every participant's answer, the `Xact`, and this shard's own share folded from it. Once the grant
    /// is made, every way out appends an `Xact`, a `Refuse` where the transaction does not commit (X3).
    ///
    /// `joined` holds the writes that share the append ([`Joined`]): on `Ok` their answers are in it, and on `Err` none of
    /// them landed (unless the error leaves the outcome unknown, [`is_definite`]).
    /// The cursor advances of `work`'s reaction edit whose pending firing a held participant's custody slot holds (SHARD-v2
    /// R73 at N > 1): the guard of an advance is judged by the one custody slot holding its firing, which a participant's copy
    /// consumes ([`rtdb_history::row_deadline::Slots::cover_reaction`] of a slot holding the firing is its consumption), so
    /// this coordinator's own append covers its own slot of each named here instead of guarding it. Read only once every
    /// participant answered its hold: no participant appends between its `v - 1` and its copy, and a pool fire never ends a
    /// pending firing, so what is read here is what each copy projects over. An advance whose firing this coordinator's own
    /// slot holds, or no participant's, keeps its guard at the coordinator, which refuses a stale one before the `Xact`
    /// commits. A port that cannot read this coordinator's own custody reads no other either: every guard stays here (fails
    /// closed). Participants whose streams lie in this coordinator's database share its slot and are not read again.
    async fn guarded_elsewhere(&self, work: CrossWork<'_, '_>, participants: &BTreeSet<ShardId>) -> Result<GuardedElsewhere> {
        let mut guarded = GuardedElsewhere::default();
        let Some(ready) = work.write() else { return Ok(guarded) };
        let Some((_, submit)) = ready.transact.adapter_submit() else { return Ok(guarded) };
        let advances: Vec<CursorFiring> = submit.all_ops().filter_map(|op| match op {
            rtdb_typed::submit::Mutation::Reaction(rtdb_typed::submit::reaction::ReactionMutation::Advance { interest, place, event, .. }) =>
                Some(CursorFiring { interest: *interest, place: place.clone(), event: *event }),
            _ => None,
        }).collect();
        if advances.is_empty() {
            return Ok(guarded);
        }
        let placement = self.head().meta.shard_placement().clone();
        let custodian = |shard: ShardId| placement.stream_of(shard).map(|own| own.database());
        let own = custodian(self.shard);
        let others: BTreeSet<Option<uuid::Uuid>> = participants.iter().map(|shard| custodian(*shard)).filter(|held| *held != own).collect();
        for advance in advances {
            match self.port.custody_firing(own, advance.interest, &advance.place).await {
                Ok(Some(event)) if event == advance.event => continue,
                Ok(_) => {}
                Err(_) => return Ok(GuardedElsewhere::default()),
            }
            for held in &others {
                if self.port.custody_firing(*held, advance.interest, &advance.place).await? == Some(advance.event) {
                    guarded.insert(advance.clone());
                    break;
                }
            }
        }
        Ok(guarded)
    }

    async fn cross_attempt(
        &mut self, work: CrossWork<'_, '_>, participants: &BTreeSet<ShardId>, joined: &mut Joined<'_, '_>, erase: Option<EraseWork<'_>>,
    ) -> Result<Attempted> {
        self.settle().await?;
        // The family mask this attempt's decisions read: the fold set the append checks against (SHARD-v2 §5.1 K9).
        let decided_under = Arc::clone(&self.erasures);
        let mut admission = self.admit_work(work).await?;
        // SHARD-v2 R45: a constraint domain the writer does not clear is refused before any participant is held (X1) and
        // before any owner's partial or claim is read.
        if let Some(ready) = work.write() {
            ready.transact.require_constraint_domains(&self.head().meta, ready.visibility)?;
        }
        let floor = (self.clock)();
        if let Some(ready) = work.write() {
            ready.kind.check_grant(floor)?;
        }
        let mut planned: Vec<Option<Planned>> = joined.writes.iter().map(|_| None).collect();
        let mut admitted = Vec::new();
        for (index, write) in joined.writes.iter().enumerate() {
            match self.admit_ready(write).await {
                Ok((admission, floor)) => admitted.push(Admitted { index, admission, floor }),
                Err(error) => planned[index] = Some(Planned::Reply(Err(error))),
            }
        }
        let claims: Vec<Claim> = work.claims().into_iter()
            .chain(admitted.iter().flat_map(|admitted| joined.writes[admitted.index].transact.claims().cloned())).collect();
        let opened = self.claims.open(claims).await;
        let transaction = work.transaction()?;
        let _requested = self.progress.request();
        let ask = work.ask(floor);
        let request = XactAsk {
            vector_seen: 0,
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: Version(self.pipeline.durable().cut().basis.position()), ask,
            joined: admitted.iter().map(|admitted| Ask::of(&joined.writes[admitted.index].transact, admitted.floor, false)).collect(),
            transaction, participants: participants.clone(),
            scoped: work.scoped().cloned(),
            span: work.write().and_then(|ready| ready.transact.span_grant()),
        };
        let granted = if let Some(erase) = erase {
            match self.port.grant_erase_xact(crate::EraseXactAsk {
                xact: request, run: erase.run, turn: erase.turn, units: erase.units.to_vec(), frozen: erase.frozen,
            }).await? {
                crate::EraseGrant::Framed(granted) => granted,
                crate::EraseGrant::Deferred { disposition, joined: plain } => {
                    debug_assert!(joined.writes.is_empty() && plain.grants.is_empty(), "erase neighbours are sent as their own batch");
                    self.take_granted(&plain).await?;
                    return Ok(Attempted::EraseDeferred(disposition));
                }
            }
        } else {
            self.port.grant_xact(request).await?
        };
        // Every exit from here appends a `Refuse` where it does not commit (X3): a participant stays held until its copy
        // lands.
        if let Err(error) = self.take_granted(&granted).await {
            return Err(self.refuse_granted(&granted, transaction, participants, error).await);
        }
        // The writes' grants come first, the transaction's framed one last.
        let grant = match granted.grants.last().copied() {
            Some(grant) => grant,
            // No grant names no transaction: home granted nothing to decide.
            None => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant answers every ask")),
        };
        if let Err(error) = self.check_grant(&grant) {
            return Err(self.refuse_granted(&granted, transaction, participants, error).await);
        }
        let v = grant.version;
        let Some(xact_at) = grant.terminal else {
            let error = Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A cross-shard grant is framed");
            return Err(self.refuse_granted(&granted, transaction, participants, error).await);
        };

        // The writes ahead of it decide first, at their own versions below `v`, on the head the transaction then decides at.
        let (frames, released) = if admitted.is_empty() { (Vec::new(), Vec::new()) } else {
            let ahead = Granted { grants: granted.grants[..granted.grants.len() - 1].to_vec(), globals: Vec::new(), stream: Vec::new(), erased_through: granted.erased_through, vector: None };
            match self.decide_granted(joined.writes, admitted, ahead, &*opened, &mut planned).await {
                Ok(decided) => decided,
                Err(error) => return Err(self.refuse_granted(&granted, transaction, participants, error).await),
            }
        };
        let ahead: Vec<Version> = frames.iter().map(|frame| frame.version).chain(released.iter().copied()).collect();
        // R55: the sequencer judged the granted instant against the submission's window. A plain write whose window ended
        // before the line's time has no instant possible: it is refused by kind without reading any peer, and its `Xact` is
        // a `Refuse`. A typed submission's refusal is a receipt its decision gives, so it is decided as any other.
        let binding = work.write().is_some_and(|ready| has_bindings(&ready.transact));
        let binding_until = tokio::time::Instant::now() + SLOT_WINDOW_MAX;
        let decide = async {
            if grant.fit == WindowFit::Late && work.late_by_kind() {
                Ok(Decided::Answered(Err(Anomaly::from_code(rtdb_tx::errors::WINDOW_EXPIRED, "The transaction window has expired"))))
            } else {
                match work {
                    CrossWork::Write(ready) | CrossWork::Scoped { ready, .. } => self.decide_cross(ready, grant, &mut admission, floor, &*opened, participants, work.scoped_attempt()).await,
                    CrossWork::Router { kernel, .. } => self.decide_router_cross(kernel, grant, &mut admission, participants, work.scoped_attempt()).await,
                }
            }
        };
        let decided = if binding {
            tokio::time::timeout_at(binding_until, decide).await.unwrap_or_else(|_| Err(binding_incomplete()))
        } else {
            decide.await
        };
        // SHARD-v2 §5.1 K6: a scoped erase closes its units at every participant, in each one's share, at `v`.
        let decided = match (decided, work.scoped()) {
            // A recorded refusal closes nothing: its share is the receipt alone (R65).
            (Ok(Decided::Writes { shares, receipt }), Some(scoped)) if !rtdb_tx::transact::recorded_total_bound_refusal(&receipt) => {
                self.close_shares(shares, participants, &scoped.scope.digests().collect::<Vec<_>>()).map(|shares| Decided::Writes { shares, receipt })
            }
            (decided, _) => decided,
        };
        // The decision staged nothing this shard keeps: its own share comes back from its `Xact`. The writes below `v` stay.
        self.pipeline.withdraw_from(v.0);
        // X1, X2, X8: the `Xact` waits for every participant's answer; one that never answers makes it a `Refuse`.
        let answered = if binding {
            tokio::time::timeout_at(binding_until, self.port.xact_ready(v)).await
                .map_err(|_| binding_incomplete()).and_then(|answer| answer.map_err(|_| binding_incomplete()))
        } else {
            match tokio::time::timeout(SLOT_WINDOW_MAX, self.port.xact_ready(v)).await {
                Ok(answered) => answered,
                Err(_) => Err(stale("A participant did not answer the hold within slot_window_max")),
            }
        };

        // SHARD-v2 §6: the upper bound of a timed write's window, judged once here on home's witnessed upper bound.
        let timed = match work.before() {
            Some(before) if before <= grant.commit_ts => Err(late()),
            _ => Ok(()),
        };
        // SHARD-v2 §5.1 K9, K10: the fold set at the append, read once the participants answered, right before the `Xact`. A write
        // ahead of the transaction that lands a unit closed since its decision is refused, the writes above it are withdrawn,
        // and the transaction, decided over them, refuses and runs again; a transaction that itself lands such a unit refuses
        // it. A fold set that cannot be read appends none of the writes and refuses the transaction, retryably.
        let (frames, released, decided) = match self.folds_at_append(&decided_under, granted.erased_through).await {
            Ok(None) => (frames, released, decided),
            Ok(Some(folds)) => {
                let (frames, released, withdrawn) = match self.cascade(&folds, frames, released, &mut planned) {
                    Ok(cascaded) => cascaded,
                    Err(error) => return Err(self.refuse_granted(&granted, transaction, participants, error).await),
                };
                let decided = match decided {
                    _ if withdrawn => Ok(Decided::Withdrawn),
                    Ok(Decided::Writes { shares, receipt }) => {
                        let request = work.write().map(|ready| &*ready.transact);
                        match folds.closed_in_xact(&shares, request) {
                            Ok(Some(unit)) => {
                                let error = if request.is_some_and(|request| super::fold_set::is_binding_proposal(request, &unit)) {
                                    rtdb_tx::errors::binding_closure(&unit)
                                } else {
                                    super::fold_set::erased_since_decision(&unit)
                                };
                                Ok(Decided::Answered(Err(error)))
                            }
                            Ok(None) => Ok(Decided::Writes { shares, receipt }),
                            Err(error) => Err(error),
                        }
                    }
                    decided => decided,
                };
                (frames, released, decided)
            }
            Err(error) => {
                let first = frames.first().map(|frame| frame.version);
                if let Some(first) = first {
                    self.pipeline.withdraw_from(first.0);
                }
                let mut released = released;
                released.extend(frames.iter().map(|frame| frame.version));
                for slot in planned.iter_mut() {
                    if matches!(slot, Some(Planned::Frame { .. })) {
                        *slot = Some(Planned::Reply(Err(stale("The fold set at the append could not be read"))));
                    }
                }
                (Vec::new(), released, Err(stale(&format!("The fold set at the append could not be read: {}", error.message.as_deref().unwrap_or_default()))))
            }
        };
        // SHARD-v2 R73: the guard of each cursor advance lies with the one custody slot that holds its pending firing, read
        // once every participant answered its hold, so no participant's slot changes before its copy lands. A firing a
        // participant holds is consumed by its copy, and this coordinator's own append covers its own slot.
        let (decided, guarded) = match decided {
            Ok(Decided::Writes { shares, receipt }) if answered.is_ok() => match self.guarded_elsewhere(work, participants).await {
                Ok(guarded) => (Ok(Decided::Writes { shares, receipt }), guarded),
                Err(error) => (Ok(Decided::Answered(Err(error))), GuardedElsewhere::default()),
            },
            decided => (decided, GuardedElsewhere::default()),
        };
        let decided = if binding && answered.is_err() { Ok(Decided::Answered(Err(binding_incomplete()))) } else { decided };
        let (outcome, shares, attempted) = match decided {
            Ok(Decided::Withdrawn) => (XactOutcome::Refuse, Vec::new(), Ok(Attempted::Withdrawn)),
            Ok(Decided::Writes { shares, receipt }) => match (answered, timed) {
                (Ok(()), Ok(())) => (XactOutcome::Commit, shares, Ok(Attempted::Committed(receipt))),
                (Err(error), _) => (XactOutcome::Refuse, Vec::new(), Err(error)),
                (Ok(()), Err(error)) => (XactOutcome::Refuse, Vec::new(), Ok(Attempted::Answered(Err(error)))),
            },
            Ok(Decided::Answered(reply)) => (XactOutcome::Refuse, Vec::new(), Ok(Attempted::Answered(reply))),
            Ok(Decided::Missed(wrote)) => (XactOutcome::Refuse, Vec::new(), Ok(Attempted::Missed(wrote))),
            Err(error) => (XactOutcome::Refuse, Vec::new(), Err(error)),
        };
        let committing = outcome == XactOutcome::Commit;
        let record = xact_record(v, transaction, self.shard, outcome, &shares, participants, work.scoped().filter(|_| committing));
        let landed = record.clone();
        let before = self.stream_applied();
        // The upper bound is enforced again on the keeper witness of the append (SHARD-v2 §6): a late `Xact` lands
        // nothing, and the `Refuse` that follows is not bound.
        let terms = AppendTerms { admit_before: if committing { work.before() } else { None } };
        // The earliest automatic expiry the writes below `v` arm (SHARD-v2 R69); the `Xact`'s own share publishes its own as it folds.
        let armed = frames.iter().filter_map(|frame| frame.expiries.earliest_armed()).map(Timestamp).min();
        // The writes below `v` and the `Xact` are one append: nothing of this stream lies above `v` before the `Xact` (X4).
        let mut frames = frames;
        frames.push(ShardFrame::record(xact_at, record).with_guarded(if committing { guarded } else { GuardedElsewhere::default() }));
        let batch = FrameBatch { terms, shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames, released };
        let mut receipts = Vec::new();
        let mut terminal_error = None;
        match self.port.submit(batch).await {
            // The writes landed with the `Xact`: acknowledged first, below the `Xact`'s own share folded next.
            Ok(Some(bound)) => {
                if !joined.writes.is_empty() {
                    match self.pipeline.acknowledge(bound.through.0) {
                        Ok(acknowledged) => receipts = acknowledged,
                        Err(error) => {
                            tracing::warn!(code = %error.code, shard = self.shard.0, "A coordinator did not acknowledge the writes sharing its Xact");
                            self.uncertain = true;
                            terminal_error = Some(error);
                        }
                    }
                }
                if committing {
                    self.fold_own_xact(bound.through, bound.lsn, &landed).await;
                } else {
                    self.note_frame(bound.through, bound.lsn);
                    if !joined.writes.is_empty() {
                        self.settle_live();
                    }
                }
                self.arm_appended(armed);
            }
            Ok(None) => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home appended no Xact")),
            Err(error) if is_definite(&error) => {
                // Refused: nothing of it landed. A committed one refused is appended as a `Refuse`, so the transaction
                // ends now rather than at the coordinator's fence; a fenced coordinator's transaction its fence voided
                // already.
                if committing {
                    let refuse = xact_record(v, transaction, self.shard, XactOutcome::Refuse, &[], participants, None);
                    let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
                        frames: vec![ShardFrame::record(xact_at, refuse)], released: ahead,
                    };
                    drop(self.port.submit(batch).await);
                } else if !ahead.is_empty() {
                    // The writes' versions are released, so home's completeness does not wait on them; they run again.
                    let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
                        frames: Vec::new(), released: ahead,
                    };
                    drop(self.port.submit(batch).await);
                }
                return Err(error);
            }
            Err(error) => {
                // The outcome is unknown: home fences this writer's epoch, the coordinator's installed end, and reads
                // its stream back, so the transaction's end is definite (X7).
                let Ok(landed) = self.reopen_lost(before).await else { return Err(error) };
                let end = self.port.xact_end(v).await?;
                // What landed of the writes sharing the append is what the reopen recovered.
                joined.replies = replies_of(planned, joined.writes, landed, Some(error.clone()))
                    .unwrap_or_else(|error| joined.writes.iter().map(|_| Err(error.clone())).collect());
                return match (end, attempted) {
                    (XactEnd::Commit, Ok(Attempted::Committed(receipt))) => {
                        self.fold_own_share().await;
                        Ok(Attempted::Committed(receipt))
                    }
                    (XactEnd::Commit, _) => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A transaction this coordinator refused committed")),
                    (XactEnd::Refuse | XactEnd::Void, Ok(Attempted::Committed(_))) => {
                        Err(stale("The cross-shard transaction's Xact did not land before its coordinator's fence"))
                    }
                    (XactEnd::Refuse | XactEnd::Void, attempted) => attempted,
                };
            }
        }
        if committing {
            self.fold_own_share().await;
        }
        joined.replies = replies_of(planned, joined.writes, receipts, terminal_error)
            .unwrap_or_else(|error| joined.writes.iter().map(|_| Err(error.clone())).collect());
        attempted
    }

    /// Appends a `Refuse` `Xact` for the transaction of `granted` before an exit that decided nothing returns `cause`
    /// (SHARD-v2 §4 X3: every exit after the grant ends it), so no participant stays held until a fence or a reseat. A
    /// transaction ends once: this runs only on those exits, before any decision, and the success path appends through
    /// `cross_attempt`'s own `Xact`. An `Xact` that does not land is reported and leaves the writer uncertain, so its
    /// next request catches up; home's installed end (X7) stays the backstop. The frame is not noted: a failed fold must
    /// not be skipped.
    async fn refuse_granted(&mut self, granted: &Granted, transaction: [u8; 32], participants: &BTreeSet<ShardId>, cause: Anomaly) -> Anomaly {
        let Some(grant) = granted.grants.last().copied() else { return cause };
        let v = grant.version;
        // A framed grant is `(v, v + 1)`: its terminal is the transaction's `Xact`'s. The grants before it are the writes
        // that were to share its append: they are released.
        let xact_at = grant.terminal.unwrap_or(Version(v.0 + 1));
        let released = granted.grants[..granted.grants.len() - 1].iter()
            .flat_map(|ahead| std::iter::once(ahead.version).chain(ahead.terminal)).collect();
        let refuse = xact_record(v, transaction, self.shard, XactOutcome::Refuse, &[], participants, None);
        let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
            frames: vec![ShardFrame::record(xact_at, refuse)], released,
        };
        match self.port.submit(batch).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                tracing::warn!(shard = self.shard.0, v = v.0, "Home appended no refusing Xact of an abandoned transaction");
                self.uncertain = true;
            }
            Err(error) => {
                tracing::warn!(code = %error.code, shard = self.shard.0, v = v.0, "A refusing Xact of an abandoned transaction did not land");
                self.uncertain |= !is_definite(&error);
            }
        }
        cause
    }

    /// Folds this shard's own share from its `Xact`, which landed at `at` and `lsn` (SHARD-v2 §4 X3): a committed `Xact`
    /// is the coordinator's own copy, folded at `v` before the frame at `v + 1` is noted, so its receipt row is in this
    /// writer's state when the transaction is answered. A fold that fails leaves the frame unnoted: the next catch-up
    /// reads it back from home and folds it, and the writer is uncertain until then.
    async fn fold_own_xact(&mut self, at: Version, lsn: logkeeper_contract::Lsn, record: &Record) {
        self.pipeline.withdraw();
        let folded = match stream_record(at, record, &rtdb_history::Entry::default(), self.head(), self.shard) {
            // The coordinator's own share is folded after its append, never staged under it: its automatic-expiry delta is
            // published as it folds, as a participant's copy is (SHARD-v2 R69), and so are the rows its closure ends (R73).
            Ok(Some((v, share))) => match self.note_closure(v, &share).await {
                Ok(()) => match self.pipeline.durable_mut().apply_prefetched_staged(&self.buffers, v.0, share).await {
                    Ok(applied) => {
                        self.note_folded(&applied);
                        self.arm_applied_scope_jobs(&applied).await;
                        Ok(())
                    }
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            },
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        };
        match folded {
            Ok(()) => {
                self.note_frame(at, lsn);
                self.settle_live();
                // A publication that fails is kept, and goes first before this owner's next decision.
                if let Err(error) = self.publish_folded_expiries().await {
                    tracing::warn!(code = %error.code, shard = self.shard.0, "A coordinator did not publish its own Xact share's automatic expiries yet");
                }
            }
            Err(error) => {
                tracing::warn!(code = %error.code, shard = self.shard.0, "A coordinator did not fold its own Xact");
                self.uncertain = true;
            }
        }
    }

    /// Catches this writer up after its `Xact` landed, so the shares and globals home forwarded since are folded too
    /// before the transaction is answered. A catch-up that fails is left to the next one: the `Xact` committed the
    /// transaction already.
    async fn fold_own_share(&mut self) {
        if let Err(error) = self.catch_up().await {
            tracing::warn!(code = %error.code, shard = self.shard.0, "A coordinator did not fold its own share");
        }
    }

    /// Decides `ready` at `grant` (§6.3 steps 3, 4), reading every other shard at `v − 1`, and splits a decision that
    /// appends into each participant's share by the places its rows lie at, by this writer's placement map. A write on
    /// a shard outside `participants` is a miss. The transaction's receipt row is in the share of the shard owning its
    /// anchor, this one, which always has a share.
    async fn decide_cross(
        &mut self, ready: &Ready<'_>, grant: crate::ShardGrant, admission: &mut Admission, floor: Timestamp,
        opened: &dyn ClaimVerifier, participants: &BTreeSet<ShardId>, scoped_attempt: Option<FreezeAttempt>,
    ) -> Result<Decided> {
        let request: &GuardedWrite = &ready.transact;
        let buffers = Arc::clone(&self.buffers);
        let claims: &dyn ClaimVerifier = opened;
        let memory = Arc::clone(self.pipeline.durable().memory());
        let peers = peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, memory, participants.clone());
        let request = match self.bind_tenure_fences(request, grant) {
            Ok(request) => request,
            Err(error) => return Ok(Decided::Answered(Err(error))),
        };
        let request = request.as_ref();
        let frame = grant.frame();
        let floor = floor.max(grant.witnessed_lo);
        // As a single shard's decision: `not_before` is judged on the keepers' witnessed lower bound (Pass E-window).
        let floor = if request.window.not_before.is_some() { grant.witnessed_lo } else { floor };
        // SHARD-v2 R40: the candidate of a decision that carries a reservation turn, over every owner's rows at `v - 1`.
        let ordered = request.turn().is_some();
        let mut candidate = None;
        let typed_places = self.typed_places;
        let decided = resolve_across(&mut self.pipeline, &buffers, peers, self.shard, request, admission, typed_places,
            |pipeline, reads: &ReadSet, request, answers| {
                let base = if ordered { Some(pipeline.read_head(request)?) } else { None };
                let kernel = Request::Write(Box::new(request.clone()));
                let write = rtdb_tx::decide::WriteContext::new(FEATURES, claims, None)
                    .with_visibility(ready.visibility).with_typed_places(typed_places).with_binding_xact(self.shard, participants);
                let write = match answers {
                    Some(answers) => write.with_answer_replays(answers),
                    None => write,
                };
                let context = rtdb_tx::decide::DecisionContext::for_write(frame, floor, write).with_scoped_attempt(scoped_attempt);
                let decided = rtdb_writer::writer::into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?)?;
                if let (Some(base), Decision::Append { position, .. }) = (&base, &decided) {
                    candidate = Some(super::turns::candidate(pipeline, reads, base, *position)?);
                }
                Ok(decided)
            }).await;
        // The one FIFO order of home's book binds every owner of the turn's footprint (SHARD-v2 R40): a deferred or lapsed
        // attempt is answered before any share exists, so its `Xact` is a `Refuse` and no participant holds an effect.
        if let (Ok(Decision::Append { .. }), Some(candidate)) = (&decided, candidate.as_ref())
            && let Err(error) = self.order_turn(request, candidate, floor).await
        {
            return Ok(Decided::Answered(Err(error)));
        }
        // SHARD-v2 R59: a reclaim reads every owner's block of a bound at one cut, each at its own shard, so an owner that is no
        // participant is a miss, as a write on a shard the grant did not name is, and the retry names every shard.
        if let Err(error) = &decided && error.code == rtdb_tx::errors::BOUND_ELSEWHERE {
            let placement = self.head().meta.shard_placement();
            let owners: BTreeSet<ShardId> = placement.shards().chain([ShardId::HOME]).filter(|shard| !participants.contains(shard)).collect();
            if !owners.is_empty() {
                return Ok(Decided::Missed(owners));
            }
        }
        let tx = match decided_transaction(decided, grant.version)? {
            Ok(tx) => tx,
            Err(answered) => return Ok(answered),
        };
        let head = self.head().clone();
        // A refused decision aborts (§6.3 step 4): its `Xact` is a `Refuse` and every participant copies the refusal, so
        // no share, not even its receipt row, lands. The refusal is the answer. One refusal commits: a validated SQL
        // stage-only record (SHARD-v2 ix-stage), global metadata that every owner folds on the decision's pinned basis,
        // though its release answers the retryable `rtdb.sql/index-building` and holds the effects and the terminal
        // receipt until a retry's coverage read activates.
        let refused = matches!(tx.receipt().outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { .. });
        let stage = refused && tx.is_sql_stage(&head.meta)?;
        // SHARD-v2 R65: a recorded refusal of a total bound is the one other refusal that lands. It is a terminal typed receipt, shown
        // only to a cleared caller, so the owner of its anchor appends the refusal-only share and no mutation effect lands anywhere;
        // a retry, after a handoff too, reads that receipt with the admitted token it was decided under.
        let recorded = refused && tx.is_recorded_total_bound_refusal();
        if refused && !stage && !recorded {
            return Ok(Decided::Answered(Ok(tx.receipt().clone())));
        }
        // SHARD-v2 R37: a publication across owners installs each owner's staged parts at this one grant. Each owner's settlement
        // is judged at its own state at `v - 1`: its staging root is the one the settlement was prepared over, and no unit its
        // parts carry was closed since they were staged (R56 K9, K10). Any refusal refuses the whole decision.
        // A denied Publish installs no owner's staging settlement (R65): its parts stay staged for the retry.
        let settlements = if recorded { Default::default() } else { request.owner_settlements().cloned().unwrap_or_default() };
        if !settlements.is_empty() {
            let owners = peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, Arc::clone(self.pipeline.durable().memory()), participants.clone());
            if let Err(error) = self.judge_settlements(&settlements, request, owners.as_ref(), &buffers).await {
                return Ok(Decided::Answered(Err(error)));
            }
        }
        let mut settling: BTreeSet<ShardId> = settlements.keys().copied().collect();
        let placement = head.meta.shard_placement();
        for effect in tx.effects() {
            if let Effect::BindingPremise { point, decision, .. } = effect {
                let before = grant.version.0.saturating_sub(1);
                settling.insert(placement.owner_at(rtdb_value::cell::Cell::At(point.cell), before)?.shard);
                settling.insert(placement.unit_anchor_owner_at(decision.unit().anchor(), before)?.shard);
            }
        }
        let shares = match self.owner_shares(&head, &tx, stage, participants, &settling)? {
            Ok(shares) => shares,
            Err(missed) => return Ok(missed),
        };
        // Each owner's share settles its own staging root, or none where it holds no part (SHARD-v2 R37).
        let shares = shares.into_iter()
            .map(|(shard, share)| (shard, if settlements.is_empty() { share } else {
                share.with_owner_staging(settlements.get(&shard).map(|settlement| settlement.edit.clone()))
            }))
            .collect();
        let owners = peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, Arc::clone(self.pipeline.durable().memory()), participants.clone());
        let shares = self.with_owner_corrections(shares, owners.as_ref(), &buffers).await?;
        self.encoded(shares, &tx, participants)
    }

    /// Decides `kernel`, a router change of a place several shards own, at `grant` (SHARD-v2 R57 §3), and splits the decision
    /// into one share per owner of the place: every owner keeps its copy of the generation's rows
    /// ([`rtdb_tx::transact::ResolvedTransact::retaining_places_and_routers`]), so the stage, activation or taint lands on every
    /// owner at the one version `v` of the `Xact`, or on none. The decision reads this shard's own copy of the generation,
    /// which every owner holds alike, since every earlier change of it was the same `Xact`.
    async fn decide_router_cross(
        &mut self, kernel: &Request, grant: crate::ShardGrant, admission: &mut Admission, participants: &BTreeSet<ShardId>,
        scoped_attempt: Option<FreezeAttempt>,
    ) -> Result<Decided> {
        let buffers = Arc::clone(&self.buffers);
        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(grant.frame(), grant.witnessed_lo, Timestamp::MIN, &claims)
            .with_scoped_attempt(scoped_attempt);
        // The router tables are this shard's own copies, read on its own head as a single owner's change reads them, never
        // another shard's at `v − 1`. An anchor change reads each anchor at its owner at `v − 1` (SHARD-v2 §5.1 K4).
        let memory = Arc::clone(self.pipeline.durable().memory());
        let anchors = matches!(kernel, Request::Anchors(_) | Request::Resolve(_))
            .then(|| peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, memory, participants.clone()))
            .flatten();
        let decided = resolve_kernel_across(&mut self.pipeline, &buffers, anchors, self.shard, kernel, admission,
            |pipeline, reads: &ReadSet| rtdb_writer::writer::into_tx_decision(pipeline.decide_kernel(kernel, reads, context)?)).await;
        let tx = match decided_transaction(decided, grant.version)? {
            Ok(tx) => tx,
            Err(answered) => return Ok(answered),
        };
        let head = self.head().clone();
        self.shares_of(head, &tx, false, participants)
    }

    /// Splits `tx`, decided at this coordinator, into each participant's share by the cells its rows lie at and the places its
    /// router rows are copied to, by `head`'s placement map. A write on a shard outside `participants` is a miss. The
    /// coordinator always has a share. A `stage` is metadata every shard folds, so each is a share's shard.
    fn shares_of(
        &self, head: HeadState, tx: &rtdb_tx::transact::ResolvedTransact, stage: bool, participants: &BTreeSet<ShardId>,
    ) -> Result<Decided> {
        match self.owner_shares(&head, tx, stage, participants, &BTreeSet::new())? {
            Ok(shares) => self.encoded(shares, tx, participants),
            Err(missed) => Ok(missed),
        }
    }

    /// Each participant's share of `tx` as a record, or, as `Err`, the miss a write on a shard outside `participants` is. A shard
    /// in `settling` settles staged parts of the publication `tx` decides (SHARD-v2 R37), so it has a share whatever it writes.
    fn owner_shares(
        &self, head: &HeadState, tx: &rtdb_tx::transact::ResolvedTransact, stage: bool, participants: &BTreeSet<ShardId>,
        settling: &BTreeSet<ShardId>,
    ) -> Result<std::result::Result<Vec<(ShardId, rtdb_tx::transact::ResolvedTransact)>, Decided>> {
        let placement = head.meta.shard_placement().clone();
        let every: BTreeSet<ShardId> = placement.shards().chain([ShardId::HOME, self.shard]).chain(participants.iter().copied()).collect();
        // A reaction edit is every participant's to apply to its own custody root, whatever rows it writes (SHARD-v2 R73).
        let reacts = tx.canonical_request().map(|request| request.decode()).transpose()?
            .is_some_and(|request| request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits()));
        let mut shares = Vec::new();
        let mut missed = BTreeSet::new();
        for shard in every {
            let share = tx.retaining_places_and_routers(head, &rtdb_tx::transact::OwnedBy { placement: &placement, shard }, self.typed_places)?;
            let writes = stage || settling.contains(&shard) || (reacts && participants.contains(&shard))
                || share.effects().iter().any(|effect| !matches!(effect, Effect::Place { .. }));
            if !writes && shard != self.shard {
                continue;
            }
            if !participants.contains(&shard) {
                missed.insert(shard);
                continue;
            }
            shares.push((shard, share));
        }
        if !missed.is_empty() {
            return Ok(Err(Decided::Missed(missed)));
        }
        Ok(Ok(shares))
    }

    /// Judges each owner's settlement of a publication across owners at that owner's state at the granted predecessor
    /// ([`crate::staging::judge_owner_settlement`]): this coordinator's own at its head, every other's through the peers.
    async fn judge_settlements(
        &self, settlements: &BTreeMap<ShardId, rtdb_tx::transact::OwnerSettlement>, request: &GuardedWrite, peers: Option<&PeerContext<'_>>,
        buffers: &Arc<BufferPool>,
    ) -> Result<()> {
        let clearance = request.reader_scope_token();
        for (shard, settlement) in settlements {
            let state = if *shard == self.shard {
                TransactState::new(self.head().clone(), Arc::clone(self.pipeline.durable().memory()))
            } else {
                let Some(peers) = peers else { return Err(not_running(*shard)) };
                peers.state_at(*shard, buffers).await?.0
            };
            crate::staging::judge_owner_settlement(state.head(), settlement, clearance)?;
        }
        Ok(())
    }

    /// The decision `shares` encoded, each an `Xact` share (SHARD-v2 §4 X3).
    fn encoded(
        &self, shares: Vec<(ShardId, rtdb_tx::transact::ResolvedTransact)>, tx: &rtdb_tx::transact::ResolvedTransact,
        participants: &BTreeSet<ShardId>,
    ) -> Result<Decided> {
        let mut receipt = tx.receipt().clone();
        if matches!(receipt.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. })) {
            receipt.xact_opening = Some(rtdb_history::certificate::XactOpening {
                version: receipt.basis.position(), coordinator: self.shard.0,
                participants: participants.iter().map(|shard| shard.0).collect(),
            });
        }
        let shares = shares.into_iter().map(|(shard, share)| {
            let share = share.with_xact_opening(receipt.xact_opening.clone());
            TransactionRecord::Tx(share).to_share(shard)
        }).collect::<Result<Vec<_>>>()?;
        Ok(Decided::Writes { shares, receipt })
    }

    /// Attaches each owner's authored text-erase corrections to that owner's share (SHARD-v2 R51). Only the owner's head holds
    /// its epochs, so each is authored over that owner's state exactly at the decision's predecessor `v - 1`
    /// ([`TransactState::author_owner_text_erase`]; this shard's own at its head, every other's through the peers), and rides
    /// in the owner's share, which applies it once per (decision, owner) ([`rtdb_fold_persisted::head::DbHead::settle_owner_corrections`]).
    /// A share with no erase, or whose owner has no text sources to correct, carries none. Inert at N = 1: the decision is
    /// not cross-shard there, and a database without placement authors no owner correction.
    async fn with_owner_corrections(
        &self, shares: Vec<(ShardId, rtdb_tx::transact::ResolvedTransact)>, peers: Option<&PeerContext<'_>>, buffers: &Arc<BufferPool>,
    ) -> Result<Vec<(ShardId, rtdb_tx::transact::ResolvedTransact)>> {
        if self.head().meta.shard_placement().is_absent() {
            return Ok(shares);
        }
        let mut attached = Vec::with_capacity(shares.len());
        for (shard, share) in shares {
            if !share.effects().iter().any(Effect::is_erase) {
                attached.push((shard, share));
                continue;
            }
            let state = if shard == self.shard {
                TransactState::new(self.head().clone(), Arc::clone(self.pipeline.durable().memory()))
            } else {
                let Some(peers) = peers else { return Err(not_running(shard)) };
                peers.state_at(shard, buffers).await?.0
            };
            let evidence = state.author_owner_text_erase(buffers, shard, &share).await?.filter(|evidence| evidence.has_sources());
            attached.push((shard, match evidence {
                Some(evidence) => share.with_owner_text_erase(evidence)?,
                None => share,
            }));
        }
        Ok(attached)
    }
}

/// The transaction a cross-shard decision granted at `at` appends, or, as `Err`, what the transaction answers instead: a retry's
/// receipt, a pending window or a refusal.
fn decided_transaction(decided: Result<Decision>, at: Version) -> Result<std::result::Result<rtdb_tx::transact::ResolvedTransact, Decided>> {
    let entry = match decided {
        Ok(Decision::Append { position, entry }) => {
            if position != at.0 {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision appends at the version it was granted"));
            }
            entry
        }
        Ok(Decision::Answer(receipt)) => return Ok(Err(Decided::Answered(Ok(receipt)))),
        Ok(Decision::NotYet { retry_after }) => return Ok(Err(Decided::Answered(Err(rtdb_tx::decide::window_pending(retry_after))))),
        Ok(Decision::NeedReads(_)) => {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision asked for reads after its read rounds ended"));
        }
        Err(error) => return Ok(Err(Decided::Answered(Err(error)))),
    };
    let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&entry)? else {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decided append holds a transaction"));
    };
    Ok(Ok(tx))
}

/// The `Xact` of the transaction at `v` (SHARD-v2 §4 X3): its outcome and, for every participant, its share (an empty
/// payload where it writes nothing, and for every participant of a `Refuse`).
fn xact_record(
    v: Version, transaction: [u8; 32], coordinator: ShardId, outcome: XactOutcome, shares: &[Share], participants: &BTreeSet<ShardId>,
    scoped: Option<&ScopedAsk>,
) -> Record {
    let writes = participants.iter().map(|&shard| {
        shares.iter().find(|share| share.shard == shard).cloned()
            .unwrap_or_else(|| Share { shard, payload: Vec::new(), sections: Vec::new() })
    }).collect();
    // A committed scoped erase's `Xact` carries its scope (SHARD-v2 §5.1 K5); a `Refuse` carries none.
    Record::Shard(ShardRecord::Xact { v: v.0, transaction, coordinator, outcome, writes, scoped: scoped.map(|scoped| scoped.scope.clone()) })
}

/// The transaction an `Xact` names: a digest of its request's key, which a retry under the same key names again.
fn transaction_id(request: &GuardedWrite) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/shard/xact/v2");
    digest.update(&request.key);
    digest.finalize().into()
}
