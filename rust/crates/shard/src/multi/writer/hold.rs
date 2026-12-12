//! A scoped coordinator's legal hold (§2.10-H.2, as amended through H.19): the fence instance's whole life runs inside the erase's
//! turn on its coordinator, never on the front.
//!
//! 1. **Turn first (H.2.2, HC1).** [`ShardWriter::open_hold`] adds the run's hold instance to the family's one slot only inside a
//!    Turn, after its attempt's freeze landed, naming the coordinator and the ticket. Hold erases of one issuer meet in Home's FIFO
//!    as the virtual party `HOLD(lineage)` (H.15.3); across issuers the slot's `hold_queue` orders them (H.19 U6).
//! 2. **Capture (H.2.2, H.15.5).** The instance's descendants and the issuer's undone intervals are captured through the lane's
//!    [`crate::HoldCapturePort`], and the copies are bound to that instance: any close discards them.
//! 3. **The CAS binding (H.2.3, HC2).** Once Home granted `v`, [`ShardWriter::grant_hold`] moves the instance `Captured → Granted{v}`
//!    by one CAS of its own full identity before any X2 read; a lost CAS refuses `v` at once.
//! 4. **Closes.** Every non-grant exit of the turn removes the instance while it is below `Granted` ([`ShardWriter::close_hold`]); a
//!    park holds no fence (E5). A `Granted{v}` instance stands until `v` is decided: a committed one becomes the publication of
//!    its mark by one CAS (H.19 G4), here or by Home's `HoldFenceClose` due, which is also the only remover of a refused one.
//! 5. **Receipt dedupe without `rest()` (H.2.8).** A retried hold erase answers from the receipt on this coordinator's durable head
//!    before it asks a turn, and waits within its turn while an earlier attempt's `Granted{v}` is undecided.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::id::Place;

use rtdb_fold_persisted::{catalog::Admission, head::HeadState};
use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_tx::{hold_copies::{HeldBy, HoldCopyCommit}, request::Request, transact::{Receipt, Resolved, TransactState, read_until}};
use rtdb_typed::{model::TableName, submit::{CopyPresence, FamilyHoldVersion, Mutation, VersionAt}};
use rtdb_unit_store::crypt::lineage::hold_fence::{self, FencePhase, HoldFence, HoldOpen, SlotRecord, hold_poll};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, unit_digest::UnitDigest};
use rtdb_writer::erasure::capture_blocked;
use tokio::time::Instant;

use crate::{EraseTurn, HoldCapturePort, HoldSlot};
use crate::owner::reads::peers::PeerContext;
use super::{SLOT_WINDOW_MAX, ShardWriter, cross, entry::Ready};

/// `TURN_CAP` (§2.10-E): the longest a turn holds, which bounds every wait a hold create makes inside one.
const TURN_CAP: Duration = SLOT_WINDOW_MAX.saturating_mul(2);

/// The consecutive turns whose capture could not complete after which `hold-capture-blocked` is raised (§2.10-H.2.6), and the
/// rounds an oversized inline delta is refused before it is raised with cause `CaptureTooLarge` (§2.10-H.15.7, H.15.11).
const BLOCKED_ALERT_AFTER: u32 = 3;

/// The segment log's append bound (`SegmentLog`'s 4 MiB group limit): no record is larger, whatever its seat names.
const SEGMENT_APPEND_BYTES: usize = 4 * 1024 * 1024;

/// `HOLD_INLINE_BYTES` (§2.10-H.15.7, H.15.11): half of the segment log's record limit, read at the run's start: the seat's
/// `max_record_bytes` within the append bound, or the append bound while the log names none. The inline copies of one `Xact`
/// and each pre-copy batch stay within it, so no record meets `SegmentLogError::TooLarge`.
pub(crate) fn hold_inline_bytes(record_limit: Option<usize>) -> usize {
    record_limit.filter(|limit| *limit > 0).map_or(SEGMENT_APPEND_BYTES, |limit| limit.min(SEGMENT_APPEND_BYTES)) / 2
}

/// The bytes a held copy of `version` adds to its `Xact`: its source row as charged, and its `sys.held` columns.
fn inline_bytes(version: &FamilyHoldVersion) -> usize {
    version.source.row.charged_bytes().saturating_add(256)
}

/// A held version's identity, whichever hold copies it (§2.10-H.15.7): its writer database, table, row key and version. A copy's
/// key is the digest of the hold and this, so one version pre-copied is one copy present below the decision.
pub(super) type CopySource = ([u8; 16], TableName, Vec<u8>, VersionAt);

fn copy_source(version: &FamilyHoldVersion) -> CopySource {
    (version.database.0, version.source.table.clone(), version.source.row.key(), version.source.version)
}

/// §2.10-H.15.7: `pending` in pre-copy batches, each within `bound`, in order. A single copy above `bound` can ride in no record:
/// H.2.6 with cause `CaptureTooLarge`.
fn precopy_batches(pending: Vec<FamilyHoldVersion>, bound: usize) -> Result<Vec<Vec<FamilyHoldVersion>>> {
    let mut batches: Vec<Vec<FamilyHoldVersion>> = Vec::new();
    let mut bytes = 0usize;
    for version in pending {
        let size = inline_bytes(&version);
        if size > bound {
            return Err(capture_blocked("CaptureTooLarge").with_context("bytes", (size as u64).into()));
        }
        match batches.last_mut() {
            Some(batch) if bytes.saturating_add(size) <= bound => {
                bytes = bytes.saturating_add(size);
                batch.push(version);
            }
            _ => {
                bytes = size;
                batches.push(vec![version]);
            }
        }
    }
    Ok(batches)
}

/// The legal hold a client run carries, read once at the run's entry, before any capture (§2.10-H.2.2): its request id, the
/// logical digest of the request as the client sent it, and the units it holds.
pub(crate) struct HoldRequest {
    id: [u8; 32],
    units: BTreeSet<Vec<u8>>,
    captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
    /// What its pre-copies write copies under (§2.10-H.15.7): the holds of its primary arm with the units each holds, and the units
    /// that arm closes, as its decision's copies have them. `None` when a hold rides in its otherwise arm, whose selection only the
    /// decision at `v` makes: every copy then rides inline, and one too large for that is H.2.6 (`CaptureTooLarge`).
    precopy: Option<(Vec<HeldBy>, BTreeSet<Vec<u8>>)>,
}

impl HoldRequest {
    /// The hold `ready` carries, if any. K12 derived resolutions never hold.
    pub(crate) fn of(ready: &Ready<'_>) -> Result<Option<Self>> {
        let Some(units) = ready.transact.hold_units() else { return Ok(None) };
        let (_, submit) = ready.transact.adapter_submit().ok_or_else(hold_fence::fenced)?;
        let captures = submit.all_ops().filter_map(|op| match op {
            Mutation::Erase(erase) => erase.hold.as_ref()
                .map(|hold| (hold.id.clone(), erase.units.iter().map(|unit| UnitDigest::of(unit).0).collect())),
            _ => None,
        }).collect();
        let otherwise_holds = submit.alternative.iter().flat_map(|alternative| &alternative.on_false)
            .any(|op| matches!(op, Mutation::Erase(erase) if erase.hold.is_some()));
        let precopy = (!otherwise_holds).then(|| {
            let holds = submit.ops.iter().filter_map(|op| match op {
                Mutation::Erase(erase) => erase.hold.as_ref().map(|hold| HeldBy { hold: hold.clone(), units: erase.units.clone() }),
                _ => None,
            }).collect();
            let closing = submit.ops.iter().filter_map(|op| match op {
                Mutation::Erase(erase) => Some(erase.units.iter().cloned()),
                _ => None,
            }).flatten().collect();
            (holds, closing)
        });
        Ok(Some(Self { id: ready.transact.logical_sha256()?, units, captures, precopy }))
    }
}

/// A turn's capture, bound to the instance it was taken under (§2.10-H.15.5): its fence handle, the descendant, undone and
/// giver copies, the owners of the cells they are written at, and the issuer cut its givers were read below. Any close of the
/// instance discards it, and the next turn captures again under a new instance.
pub(crate) struct HoldSnapshot {
    pub(super) fence: HoldFence,
    pub(super) copies: Vec<FamilyHoldVersion>,
    /// `Snapshot.copy_owners` (§2.10-H.15.0): the owners of the copies' cells at the snapshot, which P adds, the asks of later
    /// turns included.
    pub(super) copy_owners: BTreeSet<ShardId>,
    /// The issuer version its givers were captured at: an owner whose tenure ended at or above it was not (H.2.4, H.14).
    pub(super) givers_through: Version,
    /// `HOLD_INLINE_BYTES`, read at the run's start from the segment log's record limit (§2.10-H.15.7, H.15.11).
    pub(super) inline_bound: usize,
    /// The versions this instance's pre-copies committed below the allocation (§2.10-H.15.7): the inline delta judges them and
    /// copies them no more.
    pub(super) precopied: BTreeSet<CopySource>,
}

/// What a hold create inside a turn came to.
pub(crate) enum HoldOpened {
    /// The instance stands, `Captured`, with its copies.
    Captured(HoldSnapshot),
    /// An earlier attempt of the request was decided and committed: its receipt answers (H.2.8 (c)).
    Answered(Receipt),
}

impl ShardWriter {
    fn hold_port(&self) -> Result<Arc<dyn HoldCapturePort>> {
        self.hold_capture.clone().ok_or_else(|| capture_blocked("SourceUnavailable"))
    }

    fn hold_slot(&self) -> Result<HoldSlot> { Ok(self.hold_port()?.hold_slot()) }

    /// §2.10-H.2.2 `open_hold` and `capture_descendants`, inside the turn `turn` once the freeze of `attempt` landed (HC1).
    ///
    /// The instance names this coordinator and the ticket. Another hold of the family is waited out within the turn with
    /// `HOLD_POLL` backoff: one of this issuer is a stale instance its own due removes (H.15.3); one of another issuer queues this
    /// request once and wakes that issuer's due (H.19 U6). The request's own `Granted{v}` is waited out until `v` is decided, and
    /// its receipt then answers. The capture settles every strict descendant at its settled cut; one that cannot complete closes
    /// the instance and ends the turn as a retryable refusal, the client never refused (H.2.6).
    pub(super) async fn open_hold(
        &mut self, ready: &Ready<'_>, hold: &HoldRequest, attempt: FreezeAttempt, turn: EraseTurn,
    ) -> Result<HoldOpened> {
        let port = self.hold_port()?;
        let slot = port.hold_slot();
        let ticket = Some((turn.ticket.home_epoch.0, turn.ticket.seq));
        let until = Instant::now() + TURN_CAP;
        let mut pause = None;
        let (fence, instance) = loop {
            let fence = HoldFence::hold(slot.family, slot.issuer, hold.id, attempt, hold.captures.clone());
            match fence.open_hold(&slot.store, Vec::new(), Some((self.shard, self.epoch)), ticket).await? {
                HoldOpen::Opened(instance) => {
                    // H.2.2: the instance's owed close is its issuer's due, armed with the create, so a parked Home is woken for it.
                    self.wake_hold_issuer(slot.issuer).await;
                    break (fence, instance);
                }
                HoldOpen::Wait { v } => {
                    // H.2.8 (c): the request's earlier attempt is granted `v`; once `v` is decided and its instance gone, its
                    // receipt answers, or, refused, the hold is opened again.
                    if self.hold_decided(&slot, hold, v).await? && let Some(receipt) = self.hold_receipt(ready).await? {
                        return Ok(HoldOpened::Answered(receipt));
                    }
                }
                HoldOpen::Busy { issuer, foreign } => {
                    if foreign {
                        self.wake_hold_issuer(issuer).await;
                    } else {
                        // H.15.3, H.19 G10: a stale instance of this issuer, or the party of a restore of it that died, which only
                        // its own due removes.
                        self.wake_hold_issuer(port.hold_slot().issuer).await;
                    }
                    self.expire_hold_queue_head(&slot, hold).await?;
                }
            }
            if Instant::now() >= until {
                return Err(hold_fence::hold_busy());
            }
            let next = hold_poll(pause);
            pause = Some(next);
            tokio::time::sleep(next).await;
        };
        let issuer = self.head().clone();
        let inline_bound = hold_inline_bytes(port.record_limit());
        let captured = match port.settle_and_capture_descendants(&fence, &instance, &issuer, &hold.units).await {
            Ok(copies) => self.hold_copy_owners(&copies, &issuer).map(|copy_owners| (copies, copy_owners)),
            Err(error) => Err(error),
        };
        match captured {
            Ok((copies, copy_owners)) => {
                self.hold_blocked = 0;
                Ok(HoldOpened::Captured(HoldSnapshot {
                    fence, copies, copy_owners, givers_through: issuer.cut().basis.version(), inline_bound, precopied: BTreeSet::new(),
                }))
            }
            Err(error) => {
                self.close_hold(&fence).await;
                self.note_hold_blocked(&error);
                Err(error)
            }
        }
    }

    /// §2.10-H.15.0: the owners of the cells the held copies of `copies` are written at, located with this coordinator's map at
    /// `head`, the snapshot's: `hold_places::copy_owners`, the decision's own `hold_owners` of the copies. P adds them, so a
    /// copy of a descendant-only row or of an undone version commits at its source cell's owner, never at C or at the descendant.
    pub(super) fn hold_copy_owners(&self, copies: &[FamilyHoldVersion], head: &HeadState) -> Result<BTreeSet<ShardId>> {
        let at = head.cut().basis.version();
        rtdb_tx::typed::hold_places::copy_owners(copies, head.meta.shard_placement(), at, &self.locator())
    }

    /// §2.10-H.15.4: the instance follows its run onto a new turn, by a CAS of its ticket; `false` once it was closed (the due
    /// judged its old ticket dead), when the coordinator opens a new instance and captures again.
    pub(super) async fn follow_hold(&self, held: &HoldSnapshot, turn: EraseTurn) -> Result<bool> {
        let slot = self.hold_slot()?;
        held.fence.follow_ticket(&slot.store, (turn.ticket.home_epoch.0, turn.ticket.seq)).await
    }

    /// §2.10-H.2.3 (HC2): after Home granted `v` and before any X2 read, the instance moves `Captured → Granted{v}` by one CAS of
    /// its own full identity. A lost CAS, the instance closed by the due or superseded, refuses `v`.
    pub(super) async fn grant_hold(&self, fence: &HoldFence, v: Version) -> Result<()> {
        let slot = self.hold_slot()?;
        fence.grant(&slot.store, v).await
    }

    /// §2.10-H.2.2: every non-grant exit of the turn removes the instance while it is below `Granted`; a `Granted{v}` one stands
    /// until `v` is decided (HC2). A close that fails leaves the instance to Home's due, which judges it by its ticket.
    pub(super) async fn close_hold(&self, fence: &HoldFence) {
        let closed = match self.hold_slot() {
            Ok(slot) => fence.close_ungranted(&slot.store).await,
            Err(error) => Err(error),
        };
        if let Err(error) = closed {
            tracing::warn!(code = %error.code, shard = self.shard.0, "A scoped coordinator left its hold instance to Home's due");
        }
    }

    /// §2.10-H.19 G4: the decision at `v` committed, so the instance becomes the publication of `v`'s mark by one CAS, a fresh
    /// instance gating every unit; Home's publisher then drives it. Home's due makes the same replace where this one fails.
    pub(super) async fn publish_granted_hold(&self, fence: &HoldFence, v: Version) {
        let published = match self.hold_slot() {
            Ok(slot) => fence.publish_hold(&slot.store, |phase| *phase == FencePhase::Granted { v }, v.0).await.map(drop),
            Err(error) => Err(error),
        };
        if let Err(error) = published {
            tracing::warn!(code = %error.code, shard = self.shard.0, v = v.0, "A committed hold's publication is left to Home's due");
        }
    }

    /// H.2.8 (b): a retried hold erase whose `Xact` committed answers from its receipt on this coordinator's durable head, the owner
    /// of its anchor, with no turn, no instance and no capture. The decision's own receipt check stays the backstop.
    pub(super) async fn hold_receipt(&self, ready: &Ready<'_>) -> Result<Option<Receipt>> {
        let state: &TransactState = self.pipeline.durable();
        let transaction = &*ready.transact;
        let key = TransactState::anchored_receipt_read_key(&transaction.key, None, transaction.anchor);
        let mut admission = Admission::read(state.memory())?;
        let (retry, reads) = read_until(state.head(), &self.buffers, &mut admission, BTreeSet::from([key]),
            |reads| state.has_adapter_receipt(reads, transaction)).await?;
        if !retry {
            return Ok(None);
        }
        let at = state.cut().basis.position().checked_add(1).ok_or_else(hold_fence::fenced)?;
        match state.resolve(transaction, &reads, at, (self.clock)(), rtdb_writer::writer::FEATURES,
            &rtdb_unit_store::crypt::tokens::VerifiedClaims::default())?
        {
            Resolved::Answered(receipt) => Ok(Some(receipt)),
            _ => Err(hold_fence::fenced()),
        }
    }

    /// Waits within the turn until the request's instance granted `v` is gone from the slot: `v` decided, and, committed, its mask
    /// published (HC2). Its terminal then reaches this coordinator's head, which the receipt check reads. `false` past the turn.
    async fn hold_decided(&mut self, slot: &HoldSlot, hold: &HoldRequest, v: Version) -> Result<bool> {
        let until = Instant::now() + TURN_CAP;
        let mut pause = None;
        loop {
            let standing = SlotRecord::current(&slot.store, slot.family).await?.instances.iter().any(|instance| {
                instance.identity.issuer == slot.issuer && instance.identity.request_id == hold.id
                    && matches!(instance.phase, FencePhase::Granted { v: granted } if granted == v)
                    || instance.identity.issuer == slot.issuer && instance.identity.request_id == hold.id
                        && instance.phase == FencePhase::Publishing { mark: v.0 }
            });
            if !standing {
                self.catch_up().await?;
                return Ok(true);
            }
            if Instant::now() >= until {
                return Ok(false);
            }
            let next = hold_poll(pause);
            pause = Some(next);
            tokio::time::sleep(next).await;
        }
    }

    /// H.19 U6: a queue head that has not created within `TURN_CAP` + X8 of this coordinator's first sight of it (its local
    /// monotonic time; liveness only) is removed by CAS. Admission stays the slot's CAS, so a removed head that comes back queues
    /// again.
    async fn expire_hold_queue_head(&mut self, slot: &HoldSlot, hold: &HoldRequest) -> Result<()> {
        let record = SlotRecord::current(&slot.store, slot.family).await?;
        // H.19 G10: a restore's party is never dropped by age; only its issuer's own actor removes it.
        let Some(head) = record.hold_queue.first()
            .filter(|head| (head.issuer != slot.issuer || head.request_id != hold.id) && !head.is_restore()).cloned() else {
            self.hold_head_seen = None;
            return Ok(());
        };
        match &self.hold_head_seen {
            Some((seen, since)) if *seen == head => {
                if since.elapsed() >= TURN_CAP + SLOT_WINDOW_MAX {
                    HoldFence::drop_stale_head(&slot.store, slot.family, &head).await?;
                    self.hold_head_seen = None;
                }
            }
            _ => self.hold_head_seen = Some((head, Instant::now())),
        }
        Ok(())
    }

    /// Arms `issuer`'s `HoldFenceClose` due (§2.10-H.2.2, H.19 U6): with this coordinator's own create, and for another issuer whose
    /// hold stands in the way, whose own due is the only remover of a stale instance of it (H.19 G3). A due that cannot be armed
    /// leaves the instance to Home's next seat open.
    async fn wake_hold_issuer(&self, issuer: uuid::Uuid) {
        let Some(dues) = &self.scope_dues else { return };
        if let Err(error) = dues.arm_hold_fence_close(issuer).await {
            tracing::warn!(code = %error.code, %issuer, shard = self.shard.0, "A legal hold's issuer due was not armed");
        }
    }

    /// §2.10-H.19 G9 (flagged for the owner's review): the copies an `Xact` at `x` commits exclude every source version closed by an
    /// erase ordered before it: (i) an erase of the issuer decided `Commit` below `x`, read from the decided erase state at `x − 1`
    /// that `heads` (this coordinator's and every participant's, read at `x − 1` once X2's completeness made it final) folded,
    /// never from the published masks alone; (ii) an ancestor's closure in the decision's fresh `FamilyClosure`, `self.erasures`.
    /// A version an earlier erase closed was never held, so nothing held is lost.
    pub(super) fn exclude_closed_before(&self, heads: &[HeadState], versions: &mut Vec<FamilyHoldVersion>) {
        let closed = |unit: &Vec<u8>| {
            let digest = UnitDigest::of(unit).0;
            self.erasures.closes(&digest) || heads.iter().any(|head| head.meta.shard_placement().is_unit_erased(&digest))
        };
        versions.retain(|version| !version.source.row.units.iter().any(closed));
    }

    /// §2.10-H.15.7: `Xact(v)` carries only the inline delta. A version this instance's pre-copies committed below the allocation
    /// is present at `v − 1` at its copy owner, a participant (H.15.0), so it is marked present: its label is judged and its copy
    /// is written no more. The delta then stays within `HOLD_INLINE_BYTES`; an oversized one refuses `v` retryably and is
    /// pre-copied in the next turn before its allocation, so each round only shrinks it.
    pub(super) fn inline_delta(&mut self, held: &HoldSnapshot, versions: &mut [FamilyHoldVersion]) -> Result<()> {
        for version in versions.iter_mut() {
            if held.precopied.contains(&copy_source(version)) {
                version.presence = CopyPresence::Present;
            }
        }
        let delta: Vec<FamilyHoldVersion> = versions.iter().filter(|version| version.presence == CopyPresence::Absent).cloned().collect();
        if let Err(error) = self.require_inline_copies(&delta, held.inline_bound) {
            self.hold_overflow = Some((held.fence.identity().request_id, delta));
            return Err(error);
        }
        Ok(())
    }

    /// §2.10-H.15.7, H.2.6: the copies an `Xact` carries inline stay within `HOLD_INLINE_BYTES`. An oversized delta refuses `v`
    /// retryably, and after three such rounds `hold-capture-blocked` is raised with cause `CaptureTooLarge`; the client is never
    /// refused, and `erasure-behind` covers the wait.
    pub(super) fn require_inline_copies(&self, versions: &[FamilyHoldVersion], bound: usize) -> Result<()> {
        use std::sync::atomic::Ordering;

        let bytes = versions.iter().map(inline_bytes).fold(0usize, usize::saturating_add);
        if bytes <= bound {
            self.hold_inline_rounds.store(0, Ordering::Relaxed);
            return Ok(());
        }
        let rounds = self.hold_inline_rounds.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        let error = capture_blocked("CaptureTooLarge").with_context("bytes", (bytes as u64).into());
        if rounds >= BLOCKED_ALERT_AFTER {
            tracing::error!(alert = "hold-capture-blocked", code = %error.code, shard = self.shard.0, rounds,
                bytes, "A legal hold's inline copies exceed HOLD_INLINE_BYTES in consecutive rounds");
        }
        Err(error)
    }

    /// §2.10-H.15.7, H.19 U10, G9: inside the erase's turn, before its allocation, the copies immutable when captured (the
    /// instance's descendant, undone and giver captures) and the overflow an earlier round's inline delta refused are committed in
    /// pre-copy batches, each within `HOLD_INLINE_BYTES`: an ordinary `Xact` this coordinator coordinates, never an erase, needing no
    /// grant scope. Its P is X11's exact P of what it writes and reads: the owners of its copies' cells, itself, and `readers`, the
    /// run's `Fam` and anchor owners, whose decided erase state at `p − 1` its G9 filter reads (`decide_router_cross`), as the
    /// erase's own `Xact` reads it at `v − 1`. Each carries the run's plan and freeze attempt, so the run's own freeze admits it
    /// (U10). A live issuer version is never pre-copied unless an earlier round read it at a grant: it is read at the grant, under
    /// X1 holds.
    pub(super) async fn precopy_hold(
        &mut self, hold: &HoldRequest, held: &mut HoldSnapshot, plan: [u8; 32], readers: &BTreeSet<ShardId>,
    ) -> Result<()> {
        let Some((holds, closing)) = hold.precopy.as_ref() else { return Ok(()) };
        let identity = held.fence.identity();
        let overflow = self.hold_overflow.take().filter(|(request, _)| *request == identity.request_id)
            .map(|(_, versions)| versions).unwrap_or_default();
        let pending: Vec<FamilyHoldVersion> = held.copies.iter().chain(&overflow)
            .filter(|version| !held.precopied.contains(&copy_source(version)))
            .filter(|version| holds.iter().any(|by| !version.source.row.units.is_disjoint(&by.units)))
            .cloned().collect();
        let head = self.head().clone();
        for (index, batch) in precopy_batches(pending, held.inline_bound)?.into_iter().enumerate() {
            let mut participants = self.hold_copy_owners(&batch, &head)?;
            participants.insert(self.shard);
            participants.extend(readers.iter().copied());
            let sources: Vec<CopySource> = batch.iter().map(copy_source).collect();
            let index = u32::try_from(index).map_err(|_| capture_blocked("CaptureTooLarge"))?;
            let commit = HoldCopyCommit::new(holds.clone(), closing.clone(), plan, identity.attempt, identity.instance, index, batch);
            self.commit_precopy(Request::HoldCopies(commit), participants).await?;
            held.precopied.extend(sources);
        }
        Ok(())
    }

    /// One pre-copy batch as an ordinary `Xact` (§2.10-H.15.7). It runs at the issuer, which its own instances never gate (H.19 G2);
    /// an ancestor's Publishing instance refuses it (`hold-gated`), and it is retried within the turn with `HOLD_POLL` backoff,
    /// each retry a decision of the run charged to its E.13 budget (U10). Past the turn it ends the turn retryably.
    async fn commit_precopy(&mut self, kernel: Request, participants: BTreeSet<ShardId>) -> Result<()> {
        let until = Instant::now() + TURN_CAP;
        let mut pause = None;
        loop {
            let planned = self.family.mark();
            match self.transact_cross_from(cross::CrossWork::Router { kernel: &kernel, planned: &planned, scoped: None }, self.xact_parties(participants.clone(), BTreeSet::new()), 0).await {
                Ok(receipt) if matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then) => return Ok(()),
                Ok(_) => return Err(capture_blocked("PreCopyRefused")),
                Err(error) if error.code == rtdb_unit_store::errors::HOLD_GATED && Instant::now() < until => {}
                Err(error) => return Err(error),
            }
            let next = hold_poll(pause);
            pause = Some(next);
            tokio::time::sleep(next).await;
        }
    }

    /// H.2.6: a capture that could not complete ends the turn retryably; the third consecutive one raises `hold-capture-blocked`,
    /// naming what blocked it. The erase waits; the client is never refused, and `erasure-behind` covers the delay.
    fn note_hold_blocked(&mut self, error: &Anomaly) {
        self.hold_blocked = self.hold_blocked.saturating_add(1);
        if self.hold_blocked >= BLOCKED_ALERT_AFTER {
            tracing::error!(alert = "hold-capture-blocked", code = %error.code, shard = self.shard.0, turns = self.hold_blocked,
                cause = ?error.context, "A legal hold's capture could not complete in consecutive turns");
        }
    }

    /// H(Fam) at `grant − 1`, inside the `Xact` under its X1 holds (§2.10-H.2.4, H.2.7, H.14): HT is checked first; every live
    /// shard that held a place of `places` (`Fam`) in the issuer's retained window `[floor, v − 1]` is read exactly below the
    /// grant, this coordinator through its own head and every other owner through `peers`, a read-only peer taking no hold; a
    /// giver that left the placement was captured below `givers_through` with the descendants, immutable below its `Place`, and
    /// one whose tenure ended at or above it refuses `v`, so the next turn captures it (H.2.6). P gains no owner for being a
    /// hold: the live owners of `Fam` at `v − 1` are in P by X12.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn capture_hold_at_grant(
        &self, head: &HeadState, grant: Version, peers: Option<&PeerContext<'_>>, units: &BTreeSet<Vec<u8>>,
        places: &BTreeSet<Place>, givers_through: Version, admission: &mut Admission, versions: &mut Vec<FamilyHoldVersion>,
    ) -> Result<()> {
        use hold_fence::fenced;

        let placement = head.meta.shard_placement();
        let floor = Version(head.meta.raised_floor().map_or(0, |floor| floor.position));
        // HT (H.2.4): a trail above the history floor cannot name the owners of the retained window.
        placement.require_hold_trail(floor.0)?;
        let before = Version(grant.0.checked_sub(1).ok_or_else(fenced)?);
        let live: BTreeSet<ShardId> = placement.shards().collect();
        let mut owners = BTreeSet::from([self.shard]);
        for (shard, tenure) in placement.historical_owners(places, floor, before) {
            if live.contains(&shard) {
                owners.insert(shard);
            } else if tenure.to >= givers_through {
                return Err(fenced());
            }
        }
        for owner in owners {
            let peer;
            let head = if owner == self.shard {
                head
            } else {
                peer = peers.ok_or_else(fenced)?.state_at(owner, &self.buffers).await
                    .map_err(|_| fenced())?.0;
                peer.head()
            };
            if head.cut().basis.version() >= grant {
                return Err(fenced());
            }
            let head = crate::owner::family::admit_owner(head, &self.erasures);
            versions.extend(rtdb_tx::transact::retained_hold_versions(&head, &self.buffers, admission, units).await?);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// §2.10-H.15.7, H.15.11: an inline delta of three times `HOLD_INLINE_BYTES` of copies is over the bound, and one copy is
    /// within it; the bound is half the segment log's record limit, within its append bound; a capture of three bounds pre-copies
    /// in batches each within the bound, and a single copy above it is `CaptureTooLarge`. GUESSED fixture: the
    /// `FamilyHoldVersion`, `UnitVersion` and `Row` literals.
    #[test]
    fn a_capture_of_three_inline_bounds_is_over_the_inline_bound() {
        const HOLD_INLINE_BYTES: usize = 2 * 1024 * 1024;
        assert_eq!(hold_inline_bytes(Some(1 << 20)), 1 << 19, "half the seat's record limit");
        assert_eq!(hold_inline_bytes(None), HOLD_INLINE_BYTES, "half the append bound while the log names none");
        assert_eq!(hold_inline_bytes(Some(64 << 20)), HOLD_INLINE_BYTES, "never above half the append bound");
        let copy = |bytes: usize| FamilyHoldVersion {
            source: rtdb_typed::submit::UnitVersion {
                table: rtdb_typed::model::TableName::try_from("app.items".to_owned()).unwrap(),
                version: rtdb_typed::submit::VersionAt { system_from: rtdb_value::timestamp::Timestamp(1), version: 3, ordinal: 0 },
                row: rtdb_typed::model::Row {
                    id: vec![1; bytes], place: b"p".to_vec(), units: BTreeSet::new(), valid: rtdb_typed::model::ValidTime::ALWAYS,
                    expires: None, columns: Default::default(),
                },
                origin: 3,
            },
            database: rtdb_value::coord::DatabaseId([1; 16]),
            label_column: None,
            presence: Default::default(),
        };
        assert!(inline_bytes(&copy(16)) < HOLD_INLINE_BYTES);
        let large: usize = (0..3).map(|_| inline_bytes(&copy(HOLD_INLINE_BYTES))).sum();
        assert!(large > 3 * HOLD_INLINE_BYTES - 1, "a capture of 3 x HOLD_INLINE_BYTES never rides inline");
        let pending: Vec<_> = (0..12).map(|_| copy(HOLD_INLINE_BYTES / 4)).collect();
        let batches = precopy_batches(pending, HOLD_INLINE_BYTES).unwrap();
        assert!(batches.len() >= 3, "three bounds of copies pre-copy in at least three batches");
        assert!(batches.iter().all(|batch| batch.iter().map(inline_bytes).sum::<usize>() <= HOLD_INLINE_BYTES));
        assert_eq!(batches.iter().map(Vec::len).sum::<usize>(), 12, "every pending copy is pre-copied once");
        assert!(precopy_batches(vec![copy(HOLD_INLINE_BYTES)], HOLD_INLINE_BYTES).is_err(), "a copy above the bound is CaptureTooLarge");
    }
}
