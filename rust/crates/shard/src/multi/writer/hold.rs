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

use rtdb_fold_persisted::{catalog::Admission, head::HeadState};
use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_tx::transact::{Receipt, Resolved, TransactState, read_until};
use rtdb_typed::submit::{FamilyHoldVersion, Mutation};
use rtdb_unit_store::crypt::lineage::hold_fence::{self, FencePhase, HoldFence, HoldOpen, SlotRecord, hold_poll};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, unit_digest::UnitDigest};
use rtdb_writer::erasure::capture_blocked;
use tokio::time::Instant;

use crate::{EraseTurn, HoldCapturePort, HoldSlot};
use crate::owner::reads::peers::PeerContext;
use super::{SLOT_WINDOW_MAX, ShardWriter, entry::Ready};

/// `TURN_CAP` (§2.10-E): the longest a turn holds, which bounds every wait a hold create makes inside one.
const TURN_CAP: Duration = SLOT_WINDOW_MAX.saturating_mul(2);

/// The consecutive turns whose capture could not complete after which `hold-capture-blocked` is raised (§2.10-H.2.6).
const BLOCKED_ALERT_AFTER: u32 = 3;

/// The legal hold a client run carries, read once at the run's entry, before any capture (§2.10-H.2.2): its request id, the
/// logical digest of the request as the client sent it, and the units it holds.
pub(crate) struct HoldRequest {
    id: [u8; 32],
    units: BTreeSet<Vec<u8>>,
    captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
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
        Ok(Some(Self { id: ready.transact.logical_sha256()?, units, captures }))
    }
}

/// A turn's capture, bound to the instance it was taken under (§2.10-H.15.5): its fence handle and the descendant and undone
/// copies. Any close of the instance discards it, and the next turn captures again under a new instance.
pub(crate) struct HoldSnapshot {
    pub(super) fence: HoldFence,
    pub(super) copies: Vec<FamilyHoldVersion>,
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
        match port.settle_and_capture_descendants(&fence, &instance, &issuer, &hold.units).await {
            Ok(copies) => {
                self.hold_blocked = 0;
                Ok(HoldOpened::Captured(HoldSnapshot { fence, copies }))
            }
            Err(error) => {
                self.close_hold(&fence).await;
                self.note_hold_blocked(&error);
                Err(error)
            }
        }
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

    /// H.2.6: a capture that could not complete ends the turn retryably; the third consecutive one raises `hold-capture-blocked`,
    /// naming what blocked it. The erase waits; the client is never refused, and `erasure-behind` covers the delay.
    fn note_hold_blocked(&mut self, error: &Anomaly) {
        self.hold_blocked = self.hold_blocked.saturating_add(1);
        if self.hold_blocked >= BLOCKED_ALERT_AFTER {
            tracing::error!(alert = "hold-capture-blocked", code = %error.code, shard = self.shard.0, turns = self.hold_blocked,
                cause = ?error.context, "A legal hold's capture could not complete in consecutive turns");
        }
    }

    /// The issuer's live owners at `grant − 1`, captured inside the `Xact` under its X1 holds (§2.10-H.2.4, H.2.7): this coordinator
    /// through its own head and every other owner through `peers`, each read exactly below the grant. P stays the custody owners
    /// until the exact P lands (H-g), a superset of the owners these reads need.
    pub(super) async fn capture_hold_at_grant(
        &self, head: &HeadState, grant: Version, peers: Option<&PeerContext<'_>>, units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission, versions: &mut Vec<FamilyHoldVersion>,
    ) -> Result<()> {
        use hold_fence::fenced;

        let placement = head.meta.shard_placement();
        let owners: BTreeSet<_> = super::custody_owners(placement).collect();
        if placement.independent_streams().any(|(shard, _)| !owners.contains(&shard)) {
            return Err(fenced());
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
