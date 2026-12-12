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
//! A mixed R114 definition, drop or named global is an ordered Xact at Home.
//! An erase by unit in a database that scopes its erases is one scoped `Xact`
//! carrying every leg beside it (SHARD-v2 §5.1, R71; [`super::scoped`]). At N = 1 no writer has peers, every key is its own,
//! and none of this runs.

use super::scoped::ScopedDecision;

#[path = "../../multi/writer/cross_attempt.rs"]
mod cross_attempt;
pub(in crate) use cross_attempt::XactParties;
use rtdb_format::log_record::shard::FreezeAttempt;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::log_record::{Record, shard::{HolderSlots, Share, ShareKind, ShardId, ShardRecord, XactOutcome}};
use rtdb_fold_persisted::{catalog::Admission, head::HeadState, history::PlaceOwner, persisted::{ReadKey, ReadSet, prefetch}};
use rtdb_keys::claims::{Claim, ClaimVerifier};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_tx::request::Request;
use rtdb_tx::transact::{AnswerOwner, Decision, Effect, Receipt, GuardRound, GuardedWrite, TransactState, TransactionRecord, answer_replay::AnswerReplays};
use rtdb_writer::speculation::SpeculativeHead;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, coord::Version, coord::Cut as Basis, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use rtdb_writer::writer::{FEATURES, resolve_prefetched, resolve_rounds};
use rtdb_writer::writer::row_deadlines::{CursorFiring, GuardedElsewhere};
use crate::claims::SHARD_CROSS_SHARD;
use crate::{Ask, FrameBatch, Granted, ScopedAsk, is_definite, is_stale, moved, stale};
use crate::multi::erase_turn::EraseWork;
use crate::owner::reads::{fresh::retired_below, peers::{PeerContext, PeerReads, not_running, peer_context}};
use super::entry::{Kind, Ready};
use super::{READMISSIONS, ShardWriter, global_xact, home_only, may_gate, row_cells, stream_record};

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

pub(crate) fn binding_incomplete() -> Anomaly {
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
        ReadKey::BindingPremise { carrier, .. } | ReadKey::Marker { cell: carrier, .. } => Some(*carrier),
        ReadKey::Anchor { unit } => Some(unit.cell()),
        _ => None,
    }
}

fn binding_moved() -> Anomaly {
    Anomaly::from_code(crate::errors::BINDING_MOVED, "The binding predecessor needs the current owner tenure")
}

fn require_binding_owner(expected: PlaceOwner, source: PlaceOwner, shard: ShardId, epoch: u64, newer_map: bool) -> Result<()> {
    if (newer_map && source != expected) || expected.epoch.is_some_and(|expected| epoch > expected) {
        return Err(binding_moved());
    }
    if expected.shard != shard || source != expected || expected.epoch.is_some_and(|expected| epoch != expected) {
        return Err(binding_incomplete());
    }
    Ok(())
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
            rtdb_fold_persisted::persisted::recorded_time(head, buffers, version).await?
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
    let binding = has_bindings(&ordered.request);
    resolve_keys_across(pipeline, buffers, peers.as_ref(), own, head, keys, Some(ordered), binding, admission, |pipeline, reads, ordered| {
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
    pipeline: &mut SpeculativeHead, buffers: &Arc<BufferPool>, peers: Option<&PeerContext<'_>>, own: ShardId, kernel: &Request,
    admission: &mut Admission, mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let (head, keys) = pipeline.read_keys_for(kernel, None)?;
    match peers {
        Some(peers) => resolve_keys_across(pipeline, buffers, Some(peers), own, head, keys, None,
            matches!(kernel, Request::Anchors(commit) if commit.stage_bindings().is_some()), admission,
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
    head: HeadState, mut keys: BTreeSet<ReadKey>, mut ordered: Option<OrderedGuards>, binding: bool, admission: &mut Admission,
    mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet, Option<&OrderedGuards>) -> Result<Decision>,
) -> Result<Decision> {
    // The coordinator folded every raise below its grant (A13): a decision whose `v - 1` lies below the floor is refused.
    if let Some(peers) = peers { retired_below(head.meta.raised_floor(), peers.before)?; }
    let cut = head.cut();
    let mut reads: Option<ReadSet> = None;
    let mut foreign: BTreeMap<ShardId, (TransactState, Cut, Option<u64>)> = BTreeMap::new();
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
                    let prefix = if binding {
                        tokio::time::timeout(SLOT_WINDOW_MAX, async {
                            peers.peers.refresh_binding_peer(shard).await.map_err(|_| binding_incomplete())?;
                            let reader = peers.peers.peer(shard).ok_or_else(binding_incomplete)?;
                            let epoch = reader.epoch();
                            let (state, at) = peers.state_at_from(&reader, buffers).await.map_err(|_| binding_incomplete())?;
                            if reader.epoch() != epoch {
                                return Err(binding_moved());
                            }
                            Ok((state, at, Some(epoch)))
                        }).await.map_err(|_| binding_incomplete())??
                    } else {
                        let (state, at) = peers.state_at(shard, buffers).await?;
                        (state, at, None)
                    };
                    foreign.insert(shard, prefix);
                }
                if let Some((state, at, epoch)) = foreign.get(&shard) {
                    if let Some(epoch) = *epoch {
                        let map = head.meta.shard_placement();
                        let source = state.head().meta.shard_placement();
                        for cell in keys.iter().filter_map(binding_read_cell) {
                            let expected = map.owner_at(cell, peers.before.0).map_err(|_| binding_incomplete())?;
                            let actual = source.owner_at(cell, peers.before.0).map_err(|_| binding_incomplete())?;
                            require_binding_owner(expected, actual, shard, epoch, source.version() > map.version())?;
                            if state.cut().basis.position() > peers.before.0 {
                                return Err(binding_incomplete());
                            }
                        }
                    }
                    if !binding && !peers.local.contains(&shard) {
                        cross_attempt::check_remote_points(&head, state.head(), shard, peers.before, &keys)?;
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
                        foreign.get(shard).map(|(state, _, _)| state.head().meta.shard_placement()).ok_or_else(|| not_running(*shard))?
                    };
                    answers.push(crate::placement::tiling::Answer::named_by(named, *shard, peers.before)?);
                }
                crate::placement::tiling::require_tiling(head.meta.shard_placement(), peers.before, &rtdb_value::cell::CellRange::ALL, &answers)?;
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

    /// The capture the run's hold instance took in its turn (§2.10-H.15.5) and the family places `Fam` it holds, which its
    /// decision carries.
    fn hold_capture(&self) -> Option<(&'r super::hold::HoldSnapshot, &'r BTreeSet<rtdb_value::id::Place>)> {
        self.scoped_decision().and_then(|scoped| scoped.hold.as_ref().map(|hold| (hold, &scoped.ask.places)))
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
            Self::Write(ready) => Ask::of(&ready.transact, floor, global_xact(&ready.transact)),
            Self::Scoped { ready, .. } => Ask::of(&ready.transact, floor, false),
            Self::Router { .. } => Ask {
                floor, time: rtdb_tx::system_time::TimeReq::Observed(floor.0),
                window: rtdb_tx::time_window::TimeWindow { not_before: None, before: self.before() },
                global: false,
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
            Self::Router { .. } => self.stage_install().and_then(|install| install.lease_cutoff()),
        }
    }

    fn stage_bindings(&self) -> Option<&rtdb_tx::anchors::StageBindings> {
        match self {
            Self::Router { kernel: Request::Anchors(commit), .. } => commit.stage_bindings(),
            _ => None,
        }
    }

    fn stage_install(&self) -> Option<&rtdb_tx::anchors::StageInstall> {
        match self {
            Self::Router { kernel: Request::Anchors(rtdb_tx::anchors::AnchorCommit::InstallStage(install)), .. } => Some(install),
            _ => None,
        }
    }

    /// Whether a grant past its window refuses it by kind, without a decision (R55): a plain write's.
    fn late_by_kind(&self) -> bool {
        matches!(self, Self::Write(ready) | Self::Scoped { ready, .. } if ready.transact.adapter_submit().is_none())
    }
}

/// How one attempt at a cross-shard transaction ended.
enum Attempted {
    Deferred,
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
pub(super) struct Joined<'a, 'b> {
    pub(super) writes: &'a [Ready<'b>],
    pub(super) replies: Vec<Result<Receipt>>,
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

    /// The reader this writer, as a scoped coordinator, captures a legal hold's descendants through (§2.10-H.2.1, H.15.9).
    pub(crate) fn capture_holds(&mut self, capture: Option<Arc<dyn crate::HoldCapturePort>>) { self.hold_capture = capture; }

    /// The shards a cross-shard transaction of `ready` holds as participants (SHARD-v2 §4 X1): this writer and every shard
    /// owning a place of a row it writes, by this writer's placement map. A shard the transaction only reads is no
    /// participant (R56): it is validated at the granted version through [`PeerContext::state_at`], at `v − 1` on its
    /// durable prefix (X2), and takes no hold, no copy and no entry in a Mark. The argument is in [`PeerContext::state_at`]. `None` while it writes only this shard's
    /// places, or this writer has no peers to read the others through, or it is not plain row work.
    pub(super) fn cross_participants(&self, ready: &Ready<'_>, claimed: &BTreeSet<ShardId>) -> Option<XactParties> {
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
        // A guard over a split place reads every owner of it (SHARD-v2 R57 §5).
        let mut guards = claimed.clone();
        if ready.transact.span_grant().is_some() {
            guards.extend(super::custody_owners(placement));
        }
        // A publication across owners settles every owner that holds a part of it, in its share (SHARD-v2 R37, R57 §7).
        if let Some(settlements) = ready.transact.owner_settlements() {
            shards.extend(settlements.keys().copied());
        }
        // A reaction edit reaches every custody owner in its share (SHARD-v2 R73, R57 §1): every owner holds the enrollments
        // and their stock, so an enrollment or a withdrawal edits each custody root, and a logical cursor's covered cells are
        // those of its member place, whose custody slots any owner of a cell of the place holds. An advance names no table to
        // locate its place by, so every owner is asked; one holding no slot of the cursor covers nothing. A Publish whose staged
        // parts or terminal carry reaction edits is one such edit, its manifest settled in the same `Xact` (R37, R57 §7).
        if super::reacts(&ready.transact) {
            shards.extend(super::custody_owners(placement));
        }
        let tenancy = placement.has_placed_owners() && ready.transact.seats_tenancy();
        if tenancy {
            if let Some((_, submit)) = ready.transact.adapter_submit() {
                for edit in submit.tenancy_edits() {
                    if let Ok(owners) = self.head().tenancy_owners(edit) {
                        shards.extend(owners);
                    }
                }
            }
        }
        let claims_read_home = self.shard != ShardId::HOME && ready.transact.has_tenancy_claims();
        if !tenancy && !claims_read_home && shards.iter().chain(&guards).all(|shard| *shard == self.shard) {
            return None;
        }
        if global_xact(&ready.transact) {
            shards.extend(super::custody_owners(placement));
        }
        if claims_read_home {
            guards.insert(ShardId::HOME);
        }
        if let Some((_, submit)) = ready.transact.adapter_submit() {
            guards.extend(rtdb_tx::typed::spread::reach(self.head().snapshot(), submit).read_owners(placement));
        }
        Some(self.xact_parties(shards, guards))
    }

    /// Replans an unframed binding discovery as R56 attach work. A freeze releases the grant and
    /// returns to the writer handle's park so the lane can fold copies and run freeze-clear work.
    pub(super) async fn transact_binding(&mut self, ready: &Ready<'_>, claimed: &BTreeSet<ShardId>) -> Result<Receipt> {
        let mut extra = BTreeSet::new();
        let mut plans = BTreeSet::new();
        let mut closures = BTreeSet::new();
        for _ in 0..=BINDING_REPLANS_MAX {
            let placement = self.head().meta.shard_placement().version();
            let mut parties = self.cross_participants(ready, claimed);
            if !extra.is_empty() {
                parties.get_or_insert_with(|| self.xact_parties(BTreeSet::new(), claimed.clone()))
                    .add_holders(extra.iter().copied());
            }
            let result = if let Some(parties) = parties {
                if self.peers.is_none() { return Err(binding_incomplete()); }
                self.transact_cross(ready, parties).await
            } else {
                let mut local = ready.again();
                if let Some(settlement) = ready.transact.owner_settlements().and_then(|owners| owners.get(&self.shard)) {
                    crate::staging::judge_owner_settlement(self.head(), settlement, ready.transact.reader_scope_token())?;
                    local.transact = std::borrow::Cow::Owned(ready.transact.as_ref().clone().settle_at_owner(self.shard)?);
                }
                self.transact_batch(&[local]).await.pop().expect("one binding reply")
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
                Err(error) if error.code == crate::errors::BINDING_MOVED => {
                    self.catch_up().await.map_err(binding_error)?;
                    if self.head().meta.shard_placement().version() <= placement {
                        return Err(binding_incomplete());
                    }
                    extra.clear();
                }
                Err(error) if error.code == rtdb_tx::errors::BINDING_CLOSURE => {
                    let Some(digest) = error.context.get("unit-digest").and_then(|digest| digest.as_str()) else {
                        return Err(binding_incomplete());
                    };
                    if !closures.insert(digest.to_owned()) {
                        return Err(binding_incomplete());
                    }
                    self.catch_up().await.map_err(binding_error)?;
                    if self.head().meta.shard_placement().version() > placement {
                        extra.clear();
                    }
                }
                result => return result.map_err(binding_error),
            }
        }
        Err(binding_incomplete())
    }

    /// Runs `ready`, which writes on the shards `participants` beside this one, as a cross-shard transaction (SHARD-v2
    /// §4) and answers it. A definite `Stale` re-admits it after catching up, as a batch's does; a write miss retries
    /// it naming the shards its decision wrote, and every shard after two misses.
    pub(super) async fn transact_cross(&mut self, ready: &Ready<'_>, parties: XactParties) -> Result<Receipt> {
        self.transact_cross_from(CrossWork::Write(ready), parties, 0).await
    }

    /// [`Self::transact_cross`] after `misses` write misses already (§6.3 step 4).
    pub(super) async fn transact_cross_from(&mut self, work: CrossWork<'_, '_>, mut parties: XactParties, misses: usize) -> Result<Receipt> {
        self.hold_family().await?;
        // A write's spend of `U` is held in this owner's block before it is admitted (SHARD-v2 R59); a router change holds its own.
        if let Some(ready) = work.write() {
            self.hold_quota_for([&*ready.transact]).await?;
        }
        let mut readmissions = 0;
        let mut misses = misses;
        let mut alone = Joined { writes: &[], replies: Vec::new() };
        loop {
            if work.write().is_some_and(|ready| global_xact(&ready.transact)) {
                parties.add_holders(super::custody_owners(self.head().meta.shard_placement()));
            }
            if work.write().and_then(|ready| ready.transact.span_grant()).is_some() {
                parties.add_guards(super::custody_owners(self.head().meta.shard_placement()));
            }
            match self.cross_attempt(work, &parties, &mut alone).await {
                Ok(Attempted::Deferred) => unreachable!("ordinary grants carry no erase turn"),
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
                    parties.add_holders(wrote);
                    if misses >= MISSES_BEFORE_ALL {
                        let placement = self.head().meta.shard_placement();
                        parties.add_holders(placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty())
                            .chain([ShardId::HOME]));
                    }
                    if misses > MISSES_BEFORE_ALL {
                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A cross-shard transaction granted every shard wrote on another"));
                    }
                }
                Err(error) => {
                    self.pipeline.withdraw();
                    self.uncertain |= !is_definite(&error) && !crate::errors::is_take_deferred(&error)
                        && !error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::SpanBusy));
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

    /// Runs `ready`, a cross-shard transaction, and the writes `neighbours` queued ahead of it, and answers each in order
    /// (SHARD-v2 §4 X4, R56). The writes share the transaction's grant and its append ([`Joined`]); a refusal stays per
    /// request. Where they cannot share it (none queued, a write that may gate, an unsettled outcome, a transaction that
    /// cannot be admitted), they run as the batch they were and the transaction alone, as before.
    pub(super) async fn transact_cross_after(
        &mut self, neighbours: &[Ready<'_>], ready: &Ready<'_>, parties: XactParties,
    ) -> Vec<Result<Receipt>> {
        // The spend of `U` of the transaction and the writes that may share its append is held in this owner's block first (SHARD-v2 R59).
        if let Err(error) = self.hold_quota_for(neighbours.iter().map(|neighbour| &*neighbour.transact).chain([&*ready.transact])).await {
            let mut results = vec![Err(error.clone()); neighbours.len()];
            results.push(Err(error));
            return results;
        }
        let mut replies = self.transact_cross_after_once(neighbours, ready, parties).await;
        // A neighbour decided in the shared append whose spend of an escrowed bound moved a row another shard holds runs again
        // as an `Xact` with it (SHARD-v2 R59); the transaction's own reply is its own.
        let decided = replies.len().min(neighbours.len());
        self.replan_bound_spends(neighbours, &mut replies[..decided]).await;
        replies
    }

    async fn transact_cross_after_once(
        &mut self, neighbours: &[Ready<'_>], ready: &Ready<'_>, mut parties: XactParties,
    ) -> Vec<Result<Receipt>> {
        let gates = neighbours.iter().any(|neighbour| self.shard == ShardId::HOME && may_gate(&neighbour.transact));
        let shared = !neighbours.is_empty() && !gates && !self.uncertain
            && self.hold_family().await.is_ok() && self.admit_cross(&ready.transact).await.is_ok();
        if !shared {
            let mut replies = if neighbours.is_empty() { Vec::new() } else { self.transact_batch(neighbours).await };
            replies.push(self.transact_cross(ready, parties).await);
            return replies;
        }
        let mut joined = Joined { writes: neighbours, replies: Vec::new() };
        match self.cross_attempt(CrossWork::Write(ready), &parties, &mut joined).await {
            Ok(Attempted::Deferred) => unreachable!("ordinary grants carry no erase turn"),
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
                replies.push(self.transact_cross(ready, parties).await);
                replies
            }
            // The writes landed with the transaction's `Refuse`; it retries naming the shards its decision wrote.
            Ok(Attempted::Missed(wrote)) => {
                let mut replies = joined.replies;
                parties.add_holders(wrote);
                replies.push(self.transact_cross_from(CrossWork::Write(ready), parties, 1).await);
                replies
            }
            Err(error) if crate::errors::is_take_deferred(&error) => vec![Err(error); neighbours.len() + 1],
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
                replies.push(if retry { self.transact_cross(ready, parties).await } else { Err(error) });
                replies
            }
        }
    }

    /// Admission of a cross-shard transaction (§3 step 2): its anchor is this shard's, it is row work, it takes no
    /// terminal, and its bytes fit this shard's `U`. Its rows on other shards are the transaction's, not misroutes.
    async fn admit_cross(&self, request: &GuardedWrite) -> Result<Admission> {
        // R84 §3.1: moving tenure-fence writes to R114 awaits the owner decision.
        if request.adapter_submit().is_some_and(|(_, submit)| submit.has_fence_writes()) {
            return Err(super::typed_global_mixed());
        }
        if request.validates_only() {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "A shard writer runs no validation; it answers at a read"));
        }
        let placement = self.head().meta.shard_placement();
        let owner = placement.owner(request.anchor.anchor_cell());
        if owner.shard != self.shard {
            return Err(moved(Version(placement.version()), owner.shard));
        }
        if let Some((_, submit)) = request.adapter_submit().filter(|(_, submit)| submit.sweep_entries().is_none()) {
            use rtdb_tx::typed::spread;
            if spread::has_mixed_global(submit) && !spread::can_commit_global(submit) {
                return Err(super::typed_global_mixed());
            }
            let reach = spread::reach(self.head().snapshot(), submit);
            if !reach.is_home() {
                let anchor = reach.anchor(placement).ok_or_else(super::typed_global_mixed)?;
                if global_xact(request) && !request.anchor.is_home() {
                    return Err(moved(Version(placement.version()), placement.owner(anchor.anchor_cell()).shard));
                }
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
    async fn admit_work(&mut self, work: CrossWork<'_, '_>, erase: Option<EraseWork<'_>>) -> Result<Admission> {
        match work {
            CrossWork::Write(ready) | CrossWork::Scoped { ready, .. } => self.admit_cross(&ready.transact).await,
            CrossWork::Router { kernel, planned, .. } if erase.is_some_and(|erase| erase.hold.is_some()) =>
                self.admit_router_under_masks(planned, kernel).await,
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
    #[allow(clippy::too_many_arguments)]
    async fn decide_cross(
        &mut self, ready: &Ready<'_>, grant: crate::ShardGrant, admission: &mut Admission, floor: Timestamp,
        opened: &dyn ClaimVerifier, participants: &BTreeSet<ShardId>, guards: &BTreeSet<ShardId>, scoped_attempt: Option<FreezeAttempt>,
        hold: Option<(&super::hold::HoldSnapshot, &BTreeSet<rtdb_value::id::Place>)>, roles: &ShareRoles<'_>,
    ) -> Result<Decided> {
        let request: &GuardedWrite = &ready.transact;
        let buffers = Arc::clone(&self.buffers);
        let claims: &dyn ClaimVerifier = opened;
        let memory = Arc::clone(self.pipeline.durable().memory());
        let peer_reads = self.peers.clone();
        let port = Arc::clone(&self.port);
        let peers = peer_context(peer_reads.as_ref(), &port, self.shard, grant.version, memory, participants.clone());
        // §2.10-H.2.2, H.2.4: a hold's copies are its instance's descendant, undone and giver captures, taken in the turn, and the
        // issuer's live owners read here at `v − 1`. A hold decided without its instance's captures would mask what it never copied.
        let captured;
        let request = match (request.hold_units(), hold) {
            (Some(units), Some((held, places))) if scoped_attempt.is_some() => {
                let mut versions = held.copies.clone();
                let own = self.pipeline.read_head(request)?;
                self.capture_hold_at_grant(&own, grant.version, peers.as_ref(), &units, places, held.givers_through, admission, &mut versions).await?;
                // §2.10-H.19 G9: every participant's decided erase state at `v − 1`, and the fresh family closure.
                let mut heads = vec![own];
                if let Some(peers) = peers.as_ref() {
                    for owner in participants.iter().chain(guards).filter(|owner| **owner != self.shard) {
                        heads.push(peers.state_at(*owner, &buffers).await?.0.head().clone());
                    }
                }
                self.exclude_closed_before(&heads, &mut versions);
                self.inline_delta(held, &mut versions)?;
                captured = request.clone().with_hold_family(versions);
                &captured
            }
            (Some(_), _) => return Err(rtdb_unit_store::crypt::lineage::hold_fence::fenced()),
            (None, _) => request,
        };
        let tenancy;
        let request = if self.shard != ShardId::HOME && request.reads_tenancy(self.head()) {
            let peers = peers.as_ref().ok_or_else(binding_incomplete)?;
            let (home, before) = peers.state_at(ShardId::HOME, &buffers).await?;
            tenancy = request.clone().with_tenancy_predecessor(home.head().clone(), before.basis)?;
            &tenancy
        } else {
            request
        };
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
                    .with_visibility(ready.visibility).with_typed_places(typed_places).with_binding_xact(self.shard, participants)
                    .with_counter_epoch(rtdb_value::coord::WriterEpoch(self.epoch));
                let write = match answers {
                    Some(answers) => write.with_answer_replays(answers),
                    None => write,
                };
                let context = rtdb_tx::decide::DecisionContext::for_write(frame, floor, write).with_scoped_attempt(scoped_attempt);
                let decided = rtdb_writer::writer::into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?)?;
                if let (Some(base), Decision::Append { position, .. }) = (&base, &decided) {
                    candidate = Some(super::turns::candidate(pipeline, reads, base, Version(*position))?);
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
        let refused = matches!(tx.receipt().outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { .. });
        let index_metadata = tx.metadata().defines().iter().any(|(table, next)| {
            head.meta.table(table).map_or_else(
                || !next.staged_side_indexes.is_empty() || !next.side_indexes.is_empty(),
                |before| before.staged_side_indexes != next.staged_side_indexes || before.side_indexes != next.side_indexes,
            )
        });
        // SHARD-v2 R65: a recorded refusal of a total bound is the one refusal that lands. It is a terminal typed receipt, shown
        // only to a cleared caller, so the owner of its anchor appends the refusal-only share and no mutation effect lands anywhere;
        // a retry, after a handoff too, reads that receipt with the admitted token it was decided under.
        let recorded = refused && tx.is_recorded_total_bound_refusal();
        if refused && !recorded {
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
        let global = global_xact(request) && tx.carries_r114_global();
        let shares = match self.owner_shares(&head, &tx, index_metadata, global, participants, &settling)? {
            Ok(shares) => shares,
            Err(missed) => return Ok(missed),
        };
        // Each owner's share settles its own staging root, or none where it holds no part (SHARD-v2 R37).
        let shares = shares.into_iter()
            .map(|(shard, share)| (shard, if !settlements.is_empty() {
                share.with_owner_staging(settlements.get(&shard).map(|settlement| settlement.edit.clone()))
            } else if global && shard != ShardId::HOME {
                share.with_owner_staging(None)
            } else {
                share
            }))
            .collect();
        let owners = peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, Arc::clone(self.pipeline.durable().memory()), participants.clone());
        let shares = self.with_owner_corrections(shares, owners.as_ref(), &buffers).await?;
        self.encoded(shares, &tx, participants, roles)
    }

    /// Decides `kernel`, a router change of a place several shards own, at `grant` (SHARD-v2 R57 §3), and splits the decision
    /// into one share per owner of the place: every owner keeps its copy of the generation's rows
    /// ([`rtdb_tx::transact::ResolvedTransact::retaining_places_and_routers`]), so the stage, activation or taint lands on every
    /// owner at the one version `v` of the `Xact`, or on none. The decision reads this shard's own copy of the generation,
    /// which every owner holds alike, since every earlier change of it was the same `Xact`.
    async fn decide_router_cross(
        &mut self, kernel: &Request, grant: crate::ShardGrant, admission: &mut Admission, participants: &BTreeSet<ShardId>,
        scoped_attempt: Option<FreezeAttempt>, roles: &ShareRoles<'_>,
    ) -> Result<Decided> {
        let buffers = Arc::clone(&self.buffers);
        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(grant.frame(), grant.witnessed_lo, Timestamp::MIN, &claims)
            .with_scoped_attempt(scoped_attempt);
        // The router tables are this shard's own copies, read on its own head as a single owner's change reads them, never
        // another shard's at `v − 1`. An anchor change reads each anchor at its owner at `v − 1` (SHARD-v2 §5.1 K4).
        let memory = Arc::clone(self.pipeline.durable().memory());
        let anchors = matches!(kernel, Request::Anchors(_) | Request::Resolve(_) | Request::HoldCopies(_))
            .then(|| peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, memory, participants.clone()))
            .flatten();
        // §2.10-H.19 G9: a pre-copy at its own version `p` excludes every version closed by an issuer erase decided below `p`, read
        // from every participant's decided erase state at `p − 1`, and by an ancestor closure in the fresh family closure.
        let filtered;
        let kernel = match kernel {
            Request::HoldCopies(commit) => {
                let mut heads = vec![self.pipeline.read_keys_for(kernel, None)?.0];
                if let Some(peers) = anchors.as_ref() {
                    for owner in participants.iter().filter(|owner| **owner != self.shard) {
                        let (state, _) = peers.state_at(*owner, &buffers).await?;
                        heads.push(state.head().clone());
                    }
                }
                let mut copies = commit.copies().to_vec();
                self.exclude_closed_before(&heads, &mut copies);
                filtered = Request::HoldCopies(commit.with_copies(copies));
                &filtered
            }
            kernel => kernel,
        };
        let install = match kernel {
            Request::Anchors(rtdb_tx::anchors::AnchorCommit::InstallStage(install)) => Some(install),
            _ => None,
        };
        let decided = resolve_kernel_across(&mut self.pipeline, &buffers, anchors.as_ref(), self.shard, kernel, admission,
            |pipeline, reads: &ReadSet| rtdb_writer::writer::into_tx_decision(pipeline.decide_kernel(kernel, reads, context)?)).await;
        let tx = match decided_transaction(decided, grant.version)? {
            Ok(tx) => tx,
            Err(answered) => return Ok(answered),
        };
        let head = self.head().clone();
        if let Some(install) = install {
            self.check_stage_custodian(install, anchors.as_ref(), &buffers, grant.version).await?;
            let shares = match self.owner_shares(&head, &tx, false, false, participants, &BTreeSet::from([install.owner()]))? {
                Ok(shares) => shares,
                Err(missed) => return Ok(missed),
            };
            let shares = shares.into_iter().map(|(owner, share)| {
                let edit = (owner == install.owner()).then(|| install.edit().clone());
                (owner, share.with_owner_staging(edit))
            }).collect();
            self.encoded(shares, &tx, participants, roles)
        } else {
            self.shares_of(head, &tx, false, participants, roles)
        }
    }

    /// Validates the exact custodian and root at the same predecessor that judges the proposals.
    async fn check_stage_custodian(
        &self, install: &rtdb_tx::anchors::StageInstall, peers: Option<&PeerContext<'_>>,
        buffers: &Arc<BufferPool>, grant: Version,
    ) -> Result<()> {
        let at = grant.0.saturating_sub(1);
        let map = self.head().meta.shard_placement();
        let expected = map.owner_at(install.cell(), at)?;
        if expected.shard != install.owner() {
            return Err(Anomaly::from_code(rtdb_writer::errors::STAGING_ROOT_MOVED, "The part custodian moved"));
        }
        let head = if install.owner() == self.shard {
            self.head().clone()
        } else {
            let peers = peers.ok_or_else(binding_incomplete)?;
            peers.peers.refresh_binding_peer(install.owner()).await.map_err(binding_error)?;
            let reader = peers.peers.peer(install.owner()).ok_or_else(binding_incomplete)?;
            let epoch = reader.epoch();
            let (state, _) = peers.state_at_from(&reader, buffers).await.map_err(binding_error)?;
            let source = state.head().meta.shard_placement();
            require_binding_owner(expected, source.owner_at(install.cell(), at)?, install.owner(), epoch, source.version() > map.version())?;
            if reader.epoch() != epoch || state.cut().basis.position() > at { return Err(binding_incomplete()); }
            state.head().clone()
        };
        if let Some(tenancy) = install.tenancy() {
            let before = rtdb_value::coord::Cut::new(head.cut().basis.database_id(), at);
            tenancy.judge(&head, before)?;
        }
        if head.meta.staging_root() != &install.edit().predecessor {
            return Err(Anomaly::from_code(rtdb_writer::errors::STAGING_ROOT_MOVED, "The part custodian's directory moved"));
        }
        Ok(())
    }

    /// Splits `tx`, decided at this coordinator, into each participant's share by the cells its rows lie at and the places its
    /// router rows are copied to, by `head`'s placement map. A write on a shard outside `participants` is a miss. The
    /// coordinator always has a share. SQL index metadata changes propagate to every owner.
    fn shares_of(
        &self, head: HeadState, tx: &rtdb_tx::transact::ResolvedTransact, index_metadata: bool, participants: &BTreeSet<ShardId>,
        roles: &ShareRoles<'_>,
    ) -> Result<Decided> {
        match self.owner_shares(&head, tx, index_metadata, false, participants, &BTreeSet::new())? {
            Ok(shares) => self.encoded(shares, tx, participants, roles),
            Err(missed) => Ok(missed),
        }
    }

    /// Each participant's share of `tx` as a record, or, as `Err`, the miss a write on a shard outside `participants` is. A shard
    /// in `settling` settles staged parts of the publication `tx` decides (SHARD-v2 R37), so it has a share whatever it writes.
    fn owner_shares(
        &self, head: &HeadState, tx: &rtdb_tx::transact::ResolvedTransact, index_metadata: bool, global: bool,
        participants: &BTreeSet<ShardId>,
        settling: &BTreeSet<ShardId>,
    ) -> Result<std::result::Result<Vec<(ShardId, rtdb_tx::transact::ResolvedTransact)>, Decided>> {
        let placement = head.meta.shard_placement().clone();
        let before = Version(tx.receipt().basis.position().saturating_sub(1));
        let mut tenancy = tx.metadata().tenancy_edits().map(|edits| edits.owner_copies(&placement, before))
            .transpose()?.unwrap_or_default();
        let every: BTreeSet<ShardId> = placement.shards().chain([ShardId::HOME, self.shard]).chain(participants.iter().copied())
            .chain(tenancy.keys().copied()).collect();
        // A reaction edit is every participant's to apply to its own custody root, whatever rows it writes (SHARD-v2 R73).
        let reacts = tx.receipt().adapter.is_some() && tx.canonical_request().map(|request| request.decode()).transpose()?
            .is_some_and(|request| request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits()));
        let mut shares = Vec::new();
        let mut missed = BTreeSet::new();
        for shard in every {
            let share = tx.retaining_places_and_routers(head, &rtdb_tx::transact::OwnedBy { placement: &placement, shard }, self.typed_places)?;
            let edits = tenancy.remove(&shard);
            let writes = index_metadata || (global && participants.contains(&shard)) || settling.contains(&shard)
                || (reacts && participants.contains(&shard))
                || edits.is_some() || share.effects().iter().any(|effect| !matches!(effect, Effect::Place { .. }));
            if !writes && shard != self.shard {
                continue;
            }
            if !participants.contains(&shard) {
                missed.insert(shard);
                continue;
            }
            shares.push((shard, share.with_owner_tenancy(edits).retain_owner_counter_edit(shard)));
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

    /// The decision `shares` encoded, each an `Xact` share (SHARD-v2 §4 X3) under its participant's role (R87 X.37.1).
    fn encoded(
        &self, shares: Vec<(ShardId, rtdb_tx::transact::ResolvedTransact)>, tx: &rtdb_tx::transact::ResolvedTransact,
        participants: &BTreeSet<ShardId>, roles: &ShareRoles<'_>,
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
            TransactionRecord::Tx(share).to_share(shard, roles.kind(shard)?)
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

/// Each participant's role in the `Xact` of one framed grant (R87 X.37.1): the coordinator's own share is its `Coordinator`
/// share, and every other participant is a `Holder` at the slots Home's take reserved for it, which the grant reply carries.
#[derive(Clone, Copy, Debug)]
pub(super) struct ShareRoles<'a> {
    coordinator: ShardId,
    holders: &'a BTreeMap<ShardId, HolderSlots>,
}

impl ShareRoles<'_> {
    /// The kind of `shard`'s share. A participant other than the coordinator without reserved slots has no share an `Xact` can
    /// carry: Home's reply names every holder's slots.
    pub(super) fn kind(&self, shard: ShardId) -> Result<ShareKind> {
        if shard == self.coordinator {
            return Ok(ShareKind::Coordinator);
        }
        self.holders.get(&shard).map(|slots| ShareKind::Holder(*slots)).ok_or_else(|| Anomaly::from_code(
            rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A holder of a framed grant has its slots from Home's take",
        ).with_context("shard", shard.0.into()))
    }

    /// Checks that every participant has a role: without one, no `Xact` of the grant could be written, a `Refuse` included.
    fn cover(&self, participants: &BTreeSet<ShardId>) -> Result<()> {
        participants.iter().try_for_each(|&shard| self.kind(shard).map(drop))
    }
}

/// The `Xact` of the transaction at `v` (SHARD-v2 §4 X3): its outcome and, for every participant, its share under its role
/// (R87 X.37.1: an empty payload where it writes nothing, and for every participant of a `Refuse`).
fn xact_record(
    v: Version, transaction: [u8; 32], outcome: XactOutcome, shares: &[Share], participants: &BTreeSet<ShardId>,
    roles: &ShareRoles<'_>, scoped: Option<&ScopedAsk>,
) -> Result<Record> {
    let writes = participants.iter().map(|&shard| {
        let kind = roles.kind(shard)?;
        Ok(match shares.iter().find(|share| share.shard == shard) {
            Some(share) if share.kind == kind => share.clone(),
            Some(_) => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                "A decided share carries its participant's role in the grant")),
            None => Share { kind, hold: None, shard, payload: Vec::new(), sections: Vec::new() },
        })
    }).collect::<Result<_>>()?;
    // A committed scoped erase's `Xact` carries its scope (SHARD-v2 §5.1 K5); a `Refuse` carries none.
    Ok(Record::Shard(ShardRecord::Xact {
        v: v.0, transaction, coordinator: roles.coordinator, outcome, writes, scoped: scoped.map(|scoped| scoped.scope.clone()),
    }))
}

/// The transaction an `Xact` names: a digest of its request's key, which a retry under the same key names again.
fn transaction_id(request: &GuardedWrite) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/shard/xact/v2");
    digest.update(&request.key);
    digest.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_partb_replans_only_with_newer_owner_or_tenure_evidence() {
        let owner = PlaceOwner { shard: ShardId(2), epoch: Some(5) };
        let newer = PlaceOwner { shard: ShardId(3), epoch: Some(1) };
        require_binding_owner(owner, owner, owner.shard, 5, false).unwrap();
        assert_eq!(require_binding_owner(owner, owner, owner.shard, 4, false).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        assert_eq!(require_binding_owner(owner, owner, owner.shard, 6, false).unwrap_err().code, crate::errors::BINDING_MOVED);
        assert_eq!(require_binding_owner(owner, newer, owner.shard, 5, false).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        assert_eq!(require_binding_owner(owner, newer, owner.shard, 5, true).unwrap_err().code, crate::errors::BINDING_MOVED);
    }

    #[test]
    fn binding_partb_decodes_the_home_anchor_separately_from_the_numeric_cell() {
        use rtdb_value::{cell::Cell, unit_digest::HOME_UNIT_PREFIX};

        let unit = rtdb_typed::erase::binding::BoundUnit::new_dated(HOME_UNIT_PREFIX, 0, [1; 10]).unwrap();
        let point = rtdb_typed::erase::binding::BindingPoint { cell: HOME_UNIT_PREFIX, subject: [2; 32] };
        assert_eq!(binding_read_cell(&ReadKey::Anchor { unit: unit.anchor() }), Some(Cell::Home));
        assert_eq!(binding_read_cell(&ReadKey::BindingPremise { point, carrier: Cell::At(point.cell) }), Some(Cell::At(HOME_UNIT_PREFIX)));
    }
}
