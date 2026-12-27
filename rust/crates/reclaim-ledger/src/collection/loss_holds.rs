//! Whether the remains of a declared loss may be destroyed: the last segment of the lost log, and the objects outside the
//! log that can hold a commit above the end. The end is the place up to which the successor continues the lost history.
//! The `End` of the lost log can stand above it, where the segment before the last one was lost too.
//!
//! The record keeps the end in two numbers. RTDB compares the position with records of the lost log. The custodian is told the
//! version, names it again and names the version at which it read, because an imported database counts the two apart.
//!
//! A legal hold may protect them, and RTDB does not know the holds. So they stay until the custodian of the holds decides
//! about exactly this loss: this lost database, this successor and this end. No decision, whatever the reason, keeps them.
//! The wait also ends once nothing of them exists any more, which RTDB establishes itself. That frees nothing: a writer that
//! stood still can store a file later, and the file then stays until somebody decides. Only after the decision, or right before
//! the last sweep where nothing is left, are the claims closed and such a writer is refused
//! ([`close_claims`](CollectionRecords::close_claims)).
//!
//! The record at `collection/loss-holds/<lost db>` goes from [`Waiting`](LossHoldState::Waiting) to
//! [`Decided`](LossHoldState::Decided), at once or over [`NothingLeft`](LossHoldState::NothingLeft), and never back. An exact
//! repeat of the decision gets the same answer, and another decision is refused.
//!
//! The record holds ids, positions, times and a digest. It outlives what is left of the lost log, so that a repeat still
//! gets its answer. Nothing ends it today, because RTDB never deletes the birth record of a lost database either.

use bytes::Bytes;
use logkeeper_contract::Refusal;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag, key::ObjectKey};
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_lineage::lineage::{fork_fence::HoldRuling, unconfirmed_holds::{HoldRelease, UnconfirmedHolds}};
use rtdb_log::lost_end::LostEnd;
use rtdb_unit_store::{passthrough::Passthrough, publication::{claims::Claimant, ending::{self, EndMark}}};
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use super::loss_step::LossRemains;
use super::loss_step::{self, Claimed, Recorded, Stage, Standing, Verdict, closes_claims, judge, loss_reading, remains, sealed_empty};
use super::{COLLECTION_FORMAT, Claim, CollectionKey, CollectionRecords, DisposalEnd, StoredEnding, malformed_retirement};

/// How long a loss waits for its decision before each pass over it raises an incident.
pub const LOSS_HOLDS_ALERT_MICROS: i64 = 24 * 60 * 60 * 1_000_000;

/// What RTDB knows about acknowledged commits above the end of a loss.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AboveEnd {
    /// The lost segment was sealed at the end, so no commit above it was ever acknowledged.
    NothingAcknowledged,
    /// The end is the newest durable point. A quorum can have acknowledged later commits before it was lost.
    Unknown,
}

/// Why the custodian can say that no hold stands, although it cannot read the lost commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoneStandsBasis {
    /// It had read every commit up to the end, and there was none above it. RTDB checks the second half.
    ReadToEnd,
    /// Nobody was ever told of a hold that its own record lacks. That is its statement alone.
    ConfirmedByCustody,
}

/// The custodian's decision, in the form a drop's order carries one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LossHoldDecision {
    /// No hold stands, as read at `version` of `database`.
    NoneStands { database: Uuid, version: Version, basis: NoneStandsBasis },
    /// The owners released the remains although a hold stands. `statement` is the digest of what they signed. RTDB checks
    /// no signature: the custodian checks the signers and that the statement names this loss.
    Released { statement: [u8; 32] },
    /// Only the lost database itself, whose birth establishes standalone custody.
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
    Standalone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum LossHoldState {
    Waiting { since_micros: i64 },
    Decided { decision: LossHoldDecision, since_micros: i64 },
    /// Every keeper of the lost segment holds nothing of it or is recorded as destroyed, and a pass found no object outside
    /// the log, so nobody has to decide. An object that comes later stays, and a decision can still be recorded for it.
    NothingLeft { since_micros: i64 },
    /// Read projection only. Both admission marks stand and the empty disposal settled.
    /// No custodian decision is due. This grants no release and says nothing of physical bytes.
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
    SealedEmpty,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossHolds {
    pub loss: LossNamed,
    /// The log position of the end. No caller is told this number.
    pub end_at: u64,
    pub above_end: AboveEnd,
    pub state: LossHoldState,
}

/// The one loss a decision is about. An answer for another incarnation of the database names another successor or end.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossNamed {
    pub database: Uuid,
    pub successor: Uuid,
    /// The version up to which the successor continues the lost history. The control record of the lost log's own End says it,
    /// also after the successor is gone. The cut that a name's loss record tells a reader can be absent then, and is never
    /// used here.
    pub end_version: Version,
}

/// Only a decision checked against the lost birth can reach the mutating port.
/// It is bound to the exact loss and cannot be deserialized from a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdmittedLossDecision {
    named: LossNamed,
    decision: LossHoldDecision,
}

impl LossNamed {
    pub fn admit(self, custody: rtdb_history::disposal::Custody, decision: LossHoldDecision) -> Option<AdmittedLossDecision> {
        use rtdb_history::disposal::{Evidence, Operation};
        let evidence = match decision {
            LossHoldDecision::Standalone => Evidence::TargetOnly,
            LossHoldDecision::Released { .. } => Evidence::Release,
            LossHoldDecision::NoneStands { .. } => Evidence::Read,
        };
        custody.admits(Operation::Loss, evidence).then_some(AdmittedLossDecision { named: self, decision })
    }

    /// The loss that `lost` shows, as [`rtdb_log::DatabaseLog::surviving`] read it, on the version `line` of the lost log
    /// ([`rtdb_log::DatabaseLog::loss_line`]).
    pub fn of(lost: LostEnd, line: FrameCoordinates) -> Result<Self> {
        let end_version = line.version(logkeeper_contract::Lsn(end_at(lost)?))?;
        Ok(Self { database: lost.db(), successor: lost.successor(), end_version })
    }
}

/// The log position of the end of `lost`. Refuses a loss that does not say where its successor starts: nothing then says which
/// commits exist nowhere else, so everything stays.
pub(super) fn end_at(lost: LostEnd) -> Result<u64> { lost.durable().ok_or_else(malformed_retirement) }

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredLossHolds {
    format: u8,
    successor: Uuid,
    end_at: u64,
    end_version: Version,
    above_end: AboveEnd,
    state: LossHoldState,
}

/// Why a decision is not taken. The record stays as it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum LossDecisionRefusal {
    /// It names another lost database, successor or end.
    OtherLoss,
    /// It claims to have read to the end, but commits above the end may have been acknowledged.
    UnreadAboveEnd,
    /// It was read in the successor at a version that does not lie above the end, so before the missing holds came back.
    ReadTooEarly,
    /// Another decision is recorded since `since_micros`. It stands.
    AlreadyDecided { decision: LossHoldDecision, since_micros: i64 },
}

/// What became of one decision, or of a question about the loss.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LossHoldsAnswer {
    /// No loss of this database waits yet. Nothing is recorded.
    NotOpen,
    Holds(LossHolds),
    Refused(LossDecisionRefusal),
}

impl std::fmt::Display for LossDecisionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::OtherLoss => "The decision names another lost database, successor or end",
            Self::UnreadAboveEnd => "The decision rests on having read to the end, and commits above the end may have been acknowledged",
            Self::ReadTooEarly => "The decision was read in the successor at a version that does not lie above the end",
            Self::AlreadyDecided { .. } => "Another decision about this loss is recorded and stands",
        })
    }
}

impl LossHolds {
    /// The state after `decision` about `named`, taken at `now`. The recorded decision answers its exact repeat and refuses
    /// any other. Where a pass found nothing left, a decision is recorded all the same, for what came after that pass.
    pub fn decide(&self, named: LossNamed, decision: LossHoldDecision, now: i64) -> std::result::Result<Self, LossDecisionRefusal> {
        let standing = match self.state {
            LossHoldState::Decided { decision: standing, .. } if standing == decision => Standing::Repeated,
            LossHoldState::Decided { decision, since_micros } => Standing::Other((decision, since_micros)),
            LossHoldState::NothingLeft { .. } | LossHoldState::SealedEmpty => Standing::NothingLeft,
            LossHoldState::Waiting { .. } => Standing::Waiting,
        };
        let reading = match decision {
            LossHoldDecision::NoneStands { database, version, basis } => Some(loss_reading(
                basis == NoneStandsBasis::ReadToEnd, self.above_end == AboveEnd::Unknown,
                database == self.loss.successor, version.0, self.loss.end_version.0,
            )),
            LossHoldDecision::Released { .. } | LossHoldDecision::Standalone => None,
        };
        let same = loss_step::same_loss_name(
            (named.database.as_u128(), named.successor.as_u128(), named.end_version.0),
            (self.loss.database.as_u128(), self.loss.successor.as_u128(), self.loss.end_version.0),
        );
        match judge(same, standing, reading, (decision, now)) {
            Verdict::Stands => Ok(*self),
            Verdict::Record((decision, since_micros)) => Ok(Self { state: LossHoldState::Decided { decision, since_micros }, ..*self }),
            Verdict::OtherLoss => Err(LossDecisionRefusal::OtherLoss),
            Verdict::AlreadyDecided((decision, since_micros)) => Err(LossDecisionRefusal::AlreadyDecided { decision, since_micros }),
            Verdict::UnreadAboveEnd => Err(LossDecisionRefusal::UnreadAboveEnd),
            Verdict::ReadTooEarly => Err(LossDecisionRefusal::ReadTooEarly),
        }
    }

    /// Whether this is the record of `lost`.
    fn is_of(&self, lost: LostEnd, requested: Option<Version>) -> Result<bool> {
        let same = loss_step::same_loss_name(
            (lost.db().as_u128(), lost.successor().as_u128(), end_at(lost)?),
            (self.loss.database.as_u128(), self.loss.successor.as_u128(), self.end_at),
        );
        Ok(same && loss_step::corroborates(
            lost.sealed_at_end(), self.above_end == AboveEnd::NothingAcknowledged,
            self.loss.end_version.0, requested.map(|version| version.0),
        ))
    }

    fn nothing_left(&self, now: i64) -> Self {
        loss_step::after_empty(self.recorded().stage, *self, Self {
            state: LossHoldState::NothingLeft { since_micros: now }, ..*self
        })
    }

    /// Whether nothing waits any more: the segments of the lost log may go. The objects outside it ask [`LossRemains`].
    pub fn settled(&self) -> bool { loss_step::settled(self.recorded().stage) }

    /// Whether the custodian decided. Only that releases a hold that the lost database left ([`UnconfirmedHolds`]).
    pub fn decided(&self) -> bool { loss_step::decided(self.recorded().stage) }

    fn recorded(&self) -> Recorded {
        let stage = match self.state {
            LossHoldState::Waiting { .. } => Stage::Waiting,
            LossHoldState::NothingLeft { .. } | LossHoldState::SealedEmpty => Stage::NothingLeft,
            LossHoldState::Decided { .. } => Stage::Decided,
        };
        Recorded { stage, end: self.end_at, end_version: self.loss.end_version.0 }
    }

    /// Since when a loss that is overdue at `now` waits.
    pub fn overdue(&self, now: i64) -> Option<i64> {
        let waiting = match self.state {
            LossHoldState::Waiting { since_micros } => Some(since_micros),
            LossHoldState::Decided { .. } | LossHoldState::NothingLeft { .. } | LossHoldState::SealedEmpty => None,
        };
        loss_step::overdue(waiting, now, LOSS_HOLDS_ALERT_MICROS)
    }

    fn encode(&self) -> Result<Bytes> {
        let stored = StoredLossHolds {
            format: COLLECTION_FORMAT, successor: self.loss.successor, end_at: self.end_at,
            end_version: self.loss.end_version, above_end: self.above_end, state: self.state,
        };
        if !loss_step::storable_loss(stored.format, COLLECTION_FORMAT, matches!(stored.state, LossHoldState::SealedEmpty)) {
            return Err(malformed_retirement());
        }
        serde_json::to_vec(&stored).map(Bytes::from).map_err(|_| malformed_retirement())
    }

    fn decode(database: Uuid, bytes: &[u8]) -> Result<Self> {
        let stored: StoredLossHolds = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if !loss_step::storable_loss(stored.format, COLLECTION_FORMAT, matches!(stored.state, LossHoldState::SealedEmpty)) {
            return Err(malformed_retirement());
        }
        Ok(Self {
            loss: LossNamed { database, successor: stored.successor, end_version: stored.end_version },
            end_at: stored.end_at, above_end: stored.above_end, state: stored.state,
        })
    }
}

impl LossRemains {
    /// Whether `claims`, all those of one object, say that it can hold a commit above the end. A flush stores its files under
    /// the claim of its writer alone, and claims them for the log only after the last one. So such a claim keeps its file too,
    /// unless it names a version at or below the end. The claim of an ended database protects nothing else.
    pub fn keeps(self, claims: &[Claim]) -> bool { claims.iter().any(|claim| self.keeps_claimed(claimed(claim))) }
}

fn claimed(claim: &Claim) -> Claimed {
    match claim.claimant {
        Claimant::LogTail { position, .. } => Claimed::Record(position),
        Claimant::WriterEpoch { projected, .. } => loss_step::writer_claim(
            projected.0, Passthrough::roots(claim.db).ok().map(|roots| ObjectKey::below(claim.object.as_str(), roots.as_str())),
        ),
        Claimant::Rewrite(_) => Claimed::Rewrite,
        Claimant::EraseJob { .. } => Claimed::Patch,
    }
}

fn busy() -> Anomaly { rtdb_log::log_error(Refusal::Busy) }

impl CollectionRecords<'_> {
    /// The recorded wait or decision about the loss of `database`. `None` before a pass opened the wait.
    pub async fn loss_holds(&self, database: Uuid) -> Result<Option<LossHolds>> {
        Ok(self.tagged_loss_holds(database).await?.map(|(record, _)| record))
    }

    /// The custodian can stop asking when the final sweep accounted for all admitted claims. Both marks and the
    /// completion receipt are permanent. Read the loss *after* them so a decision which enabled that sweep wins.
    /// The receipt names the lost log's End, which can exceed its durable position, never the successor's version.
    pub async fn custody_question(&self, database: Uuid) -> Result<Option<LossHolds>> {
        let settled = self.disposal_settled(database).await?;
        let writers_closed = settled.is_some()
            && ending::is_closed(self.store, database, EndMark::Writers).await?;
        let erases_closed = writers_closed && ending::is_closed(self.store, database, EndMark::Erases).await?;
        let Some(mut held) = self.loss_holds(database).await? else { return Ok(None) };
        if sealed_empty(
            settled.map(|receipt| receipt.end), held.end_at, writers_closed, erases_closed,
            matches!(held.state, LossHoldState::NothingLeft { .. }),
        ) {
            held.state = LossHoldState::SealedEmpty;
        }
        Ok(Some(held))
    }

    async fn tagged_loss_holds(&self, database: Uuid) -> Result<Option<(LossHolds, Tag)>> {
        let key = CollectionKey::LossHolds { database }.encode()?;
        let Some((bytes, tag)) = self.store.get_tagged(&key).await? else { return Ok(None) };
        Ok(Some((LossHolds::decode(database, &bytes)?, tag)))
    }

    /// What may go of a database that ended as `ended` says. Before a pass opened the wait, no end is known here, so
    /// everything that can hold a commit stays. The first answer after the decision closes the claims of the lost database, so
    /// whoever may delete reads them after that.
    pub async fn loss_remains(&self, ended: &StoredEnding) -> Result<LossRemains> {
        let lost = ended.ending() == DisposalEnd::DeclaredLoss;
        let record = if lost { self.loss_holds(ended.database()).await? } else { None };
        let left = remains(lost, record.map(|record| record.recorded()));
        if lost && !left.kept() { self.close_claims(ended.database(), ended.ending(), false).await?; }
        Ok(left)
    }

    /// Refuses every later claim of a writer of `database`, which ends as `ending` says, for ever. Leaves the claims open where
    /// a loss is undecided, unless a pass found nothing left of it and `last_sweep` says that only the last sweep is to come. The
    /// caller reads the claims after this.
    pub async fn close_claims(&self, database: Uuid, ending: DisposalEnd, last_sweep: bool) -> Result<()> {
        let lost = ending == DisposalEnd::DeclaredLoss;
        let record = if lost { self.loss_holds(database).await? } else { None };
        if closes_claims(lost, record.map(|record| record.recorded()), last_sweep) {
            ending::close(self.store, database, EndMark::Writers).await?;
        }
        Ok(())
    }

    /// Whether the disposal of a database that ended as `ended` says still waits for its loss record to settle.
    pub async fn loss_waits(&self, ended: &StoredEnding) -> Result<bool> {
        let lost = ended.ending() == DisposalEnd::DeclaredLoss;
        let record = if lost { self.loss_holds(ended.database()).await? } else { None };
        Ok(loss_step::loss_waits(lost, record.map(|held| held.recorded().stage)))
    }

    /// What is recorded about `lost`. `None` before a pass opened the wait.
    pub async fn recorded_loss(&self, lost: LostEnd) -> Result<Option<LossHolds>> {
        self.matching_loss(lost, None).await
    }

    async fn matching_loss(&self, lost: LostEnd, requested: Option<Version>) -> Result<Option<LossHolds>> {
        match self.loss_holds(lost.db()).await? {
            Some(held) if !held.is_of(lost, requested)? => Err(malformed_retirement()),
            held => Ok(held),
        }
    }

    /// Records that the released loss `lost`, on the version `line` of its log, waits for a decision, or reads what is recorded.
    pub async fn open_loss_holds(&self, lost: LostEnd, line: FrameCoordinates, now: i64) -> Result<LossHolds> {
        let loss = LossNamed::of(lost, line)?;
        if let Some(held) = self.matching_loss(lost, Some(loss.end_version)).await? { return Ok(held); }
        let opened = LossHolds {
            loss,
            end_at: end_at(lost)?,
            above_end: if lost.sealed_at_end() { AboveEnd::NothingAcknowledged } else { AboveEnd::Unknown },
            state: LossHoldState::Waiting { since_micros: now },
        };
        let key = CollectionKey::LossHolds { database: lost.db() }.encode()?;
        match self.store.create(&key, opened.encode()?).await? {
            CreateOutcome::Created(_) => Ok(opened),
            CreateOutcome::Occupied => Err(busy()),
        }
    }

    /// Records `decision`, taken at `now`, and answers the state that stands. The outer `None` says that no pass opened the
    /// wait yet: the loss is not released, and the decision has to be sent again. A decision that stands also releases the holds
    /// that the lost database left in the slot of its family. Its repeat, and the next pass over the loss, do so where the first
    /// call stopped in between.
    pub async fn decide_loss_holds(
        &self, admitted: AdmittedLossDecision, now: i64,
    ) -> Result<Option<std::result::Result<LossHolds, LossDecisionRefusal>>> {
        let AdmittedLossDecision { named, decision } = admitted;
        let Some((held, tag)) = self.tagged_loss_holds(named.database).await? else { return Ok(None) };
        Ok(Some(match held.decide(named, decision, now) {
            Ok(next) => {
                self.replace_loss_holds(&held, &tag, next).await?;
                self.release_lost_holds(named.database).await?;
                Ok(next)
            }
            Err(refusal) => Err(refusal),
        }))
    }

    /// Releases the holds that the lost `database` left, if the custodian decided about its loss. A recorded decision stands for
    /// ever, and the lost log takes no commit after its end, so nothing makes the decision out of date.
    pub async fn release_lost_holds(&self, database: Uuid) -> Result<()> {
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            let seen = UnconfirmedHolds::seen(self.store, database).await?;
            let ruling = match self.loss_holds(database).await? {
                Some(record) if record.decided() => HoldRuling::Decided { current: true },
                _ => HoldRuling::Unknown,
            };
            let Some(release) = HoldRelease::decide(seen, ruling) else { return Ok(()) };
            if UnconfirmedHolds::decide(self.store, release).await? { return Ok(()); }
        }
    }

    /// Ends the wait of `lost` because the caller found nothing of its remains. The record permits no deletion, so nothing is
    /// lost where a slow writer claims a file after the caller read the claims.
    pub async fn close_empty_loss(&self, lost: LostEnd, now: i64) -> Result<()> {
        let Some((held, tag)) = self.tagged_loss_holds(lost.db()).await? else { return Ok(()) };
        if !held.is_of(lost, None)? { return Err(malformed_retirement()); }
        self.replace_loss_holds(&held, &tag, held.nothing_left(now)).await
    }

    async fn replace_loss_holds(&self, held: &LossHolds, tag: &Tag, next: LossHolds) -> Result<()> {
        if next == *held { return Ok(()); }
        let key = CollectionKey::LossHolds { database: held.loss.database }.encode()?;
        match self.store.replace(&key, tag, next.encode()?).await? {
            ReplaceOutcome::Replaced(_) => Ok(()),
            _ => Err(busy()),
        }
    }

    /// Whether an object outside the log is left that the wait `holds` keeps ([`LossRemains::keeps`]), or a payload key.
    pub async fn loss_leaves_objects(&self, holds: &LossHolds) -> Result<bool> {
        let database = holds.loss.database;
        if self.holds_staged_payloads(database).await? { return Ok(true); }
        let kept = remains(true, Some(holds.recorded()));
        Ok(self.claims(database).await?.values().any(|claims| kept.keeps(claims)))
    }

    /// Whether custody of a payload key of `database` is left.
    pub async fn holds_staged_payloads(&self, database: Uuid) -> Result<bool> {
        let mut walk = rtdb_blob::ListingWalk::begin();
        while let Some(page) = self.staged_payload_page(database, &mut walk).await? {
            if !page.is_empty() { return Ok(true); }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::WriterEpoch;

    /// A loss of an imported database, whose versions lie 100 above the positions of its log.
    const LOSS: LossNamed = LossNamed { database: Uuid::from_u128(1), successor: Uuid::from_u128(2), end_version: Version(109) };

    fn waiting(above_end: AboveEnd) -> LossHolds {
        LossHolds { loss: LOSS, end_at: 9, above_end, state: LossHoldState::Waiting { since_micros: 5 } }
    }

    fn none_stands(database: u128, version: u64, basis: NoneStandsBasis) -> LossHoldDecision {
        LossHoldDecision::NoneStands { database: Uuid::from_u128(database), version: Version(version), basis }
    }

    #[test]
    fn a_loss_never_borrows_a_seal_or_a_version_from_a_different_opening() {
        for sealed in [true, false] {
            assert!(loss_step::corroborates(sealed, sealed, 109, None));
            assert!(loss_step::corroborates(sealed, sealed, 109, Some(109)));
            assert!(!loss_step::corroborates(sealed, !sealed, 109, None));
            assert!(!loss_step::corroborates(sealed, !sealed, 109, Some(109)));
            assert!(!loss_step::corroborates(sealed, sealed, 109, Some(9)));
        }
    }

    #[test]
    fn a_managed_loss_cannot_claim_standalone_custody() {
        use rtdb_history::disposal::Custody;
        assert!(LOSS.admit(Custody::Managed, LossHoldDecision::Standalone).is_none());
        assert!(LOSS.admit(Custody::Standalone, LossHoldDecision::Standalone).is_some());
        let release = LossHoldDecision::Released { statement: [7; 32] };
        assert_eq!(LOSS.admit(Custody::Managed, release), Some(AdmittedLossDecision { named: LOSS, decision: release }));
    }

    #[test]
    fn a_loss_state_decision_or_lease_refuses_fields_outside_its_variant() {
        let state = |text: &str| serde_json::from_str::<LossHoldState>(text);
        assert_eq!(state(r#"{"state":"sealed_empty"}"#).unwrap(), LossHoldState::SealedEmpty);
        assert!(state(r#"{"state":"sealed_empty","since_micros":7}"#).is_err());
        assert!(state(r#"{"decision":{"kind":"standalone"},"state":"sealed_empty"}"#).is_err());
        let decision = |text: &str| serde_json::from_str::<LossHoldDecision>(text);
        assert_eq!(decision(r#"{"kind":"standalone"}"#).unwrap(), LossHoldDecision::Standalone);
        assert!(decision(r#"{"kind":"standalone","statement":[1]}"#).is_err());
        let lease = |text: &str| serde_json::from_str::<super::super::LeaseScope>(text);
        assert_eq!(lease(r#"{"kind":"unbounded"}"#).unwrap(), super::super::LeaseScope::Unbounded);
        assert!(lease(r#"{"kind":"unbounded","at":7}"#).is_err());
        assert!(lease(r#"{"kind":"retirement_at","at":7,"projected":3}"#).is_err());
    }

    #[test]
    fn only_a_decision_about_exactly_this_loss_ends_the_wait() {
        let record = waiting(AboveEnd::Unknown);
        for other in [
            LossNamed { database: Uuid::from_u128(7), ..LOSS },
            LossNamed { successor: Uuid::from_u128(7), ..LOSS },
            LossNamed { end_version: Version(9), ..LOSS },
        ] {
            assert_eq!(record.decide(other, LossHoldDecision::Released { statement: [1; 32] }, 6), Err(LossDecisionRefusal::OtherLoss));
        }
        assert!(!record.settled());
        assert!(record.decide(LOSS, LossHoldDecision::Released { statement: [1; 32] }, 6).unwrap().settled());
        assert!(record.decide(LOSS, LossHoldDecision::Standalone, 6).unwrap().settled());
        assert!(LOSS.admit(rtdb_history::disposal::Custody::Managed, LossHoldDecision::Standalone).is_none());
        assert!(LOSS.admit(rtdb_history::disposal::Custody::Standalone, LossHoldDecision::Standalone).is_some());
    }

    #[test]
    fn having_read_to_the_end_counts_only_where_nothing_was_acknowledged_above_it() {
        let read = none_stands(3, 1, NoneStandsBasis::ReadToEnd);
        assert_eq!(waiting(AboveEnd::Unknown).decide(LOSS, read, 6), Err(LossDecisionRefusal::UnreadAboveEnd));
        assert!(waiting(AboveEnd::NothingAcknowledged).decide(LOSS, read, 6).unwrap().settled());
        assert!(waiting(AboveEnd::Unknown).decide(LOSS, none_stands(3, 1, NoneStandsBasis::ConfirmedByCustody), 6).unwrap().settled());
    }

    #[test]
    fn a_reading_of_the_successor_counts_only_above_the_end() {
        let record = waiting(AboveEnd::NothingAcknowledged);
        let read = |version| none_stands(2, version, NoneStandsBasis::ConfirmedByCustody);
        for early in [10, 109] {
            assert_eq!(record.decide(LOSS, read(early), 6), Err(LossDecisionRefusal::ReadTooEarly), "version {early}");
        }
        assert!(record.decide(LOSS, read(110), 6).unwrap().settled());
    }

    #[test]
    fn the_first_settled_state_stands_and_only_its_exact_repeat_gets_it_as_an_answer() {
        let released = LossHoldDecision::Released { statement: [1; 32] };
        let read = none_stands(3, 7, NoneStandsBasis::ConfirmedByCustody);
        for (first, others) in [
            (released, vec![LossHoldDecision::Released { statement: [2; 32] }, LossHoldDecision::Standalone, read]),
            (read, vec![none_stands(3, 8, NoneStandsBasis::ConfirmedByCustody), none_stands(4, 7, NoneStandsBasis::ConfirmedByCustody),
                none_stands(3, 7, NoneStandsBasis::ReadToEnd), released]),
        ] {
            let decided = waiting(AboveEnd::Unknown).decide(LOSS, first, 6).unwrap();
            assert_eq!(decided.decide(LOSS, first, 7), Ok(decided), "a repeat gets the first time");
            for other in others {
                assert_eq!(decided.decide(LOSS, other, 7), Err(LossDecisionRefusal::AlreadyDecided { decision: first, since_micros: 6 }));
            }
            assert_eq!(decided.decide(LossNamed { end_version: Version(9), ..LOSS }, first, 7), Err(LossDecisionRefusal::OtherLoss));
        }
        let decided = waiting(AboveEnd::Unknown).decide(LOSS, released, 6).unwrap();
        assert_eq!(decided.nothing_left(7), decided);
        let empty = waiting(AboveEnd::Unknown).nothing_left(6);
        assert_eq!(empty.nothing_left(i64::MAX), empty);
        let late = empty.decide(LOSS, LossHoldDecision::Standalone, 7).unwrap();
        assert_eq!(late.state, LossHoldState::Decided { decision: LossHoldDecision::Standalone, since_micros: 7 });
        assert_eq!(late.nothing_left(8), late, "a decision is never closed over");
        let early = none_stands(2, 109, NoneStandsBasis::ConfirmedByCustody);
        assert_eq!(empty.decide(LOSS, early, 7), Err(LossDecisionRefusal::ReadTooEarly), "the reading is judged as before");
    }

    /// A writer that stood still claims its file after a pass found nothing left. Only a decision frees the file.
    #[test]
    fn an_empty_loss_keeps_what_comes_later_until_somebody_decides() {
        let late = [Claim {
            db: LOSS.database, claimant: Claimant::WriterEpoch { epoch: WriterEpoch(3), projected: Version(110), expires: 5 },
            object: ObjectKey::new("~objects/file").unwrap(), ring: None, key: ObjectKey::new("claim").unwrap(),
        }];
        let empty = waiting(AboveEnd::Unknown).nothing_left(6);
        let sealed = LossHolds { state: LossHoldState::SealedEmpty, ..empty };
        for record in [empty, sealed] {
            assert!(record.settled() && !record.decided());
            assert!(remains(true, Some(record.recorded())).kept());
        }
        assert!(empty.settled() && remains(true, Some(empty.recorded())).keeps(&late));
        let decided = empty.decide(LOSS, LossHoldDecision::Released { statement: [1; 32] }, 7).unwrap();
        assert!(!remains(true, Some(decided.recorded())).keeps(&late));
    }

    /// The files of a flush that never ended have only the claim of its writer. An upload at the end holds what the successor
    /// has, and one that names no version can hold anything.
    #[test]
    fn an_upload_stays_unless_its_version_is_known_and_not_above_the_end() {
        let claim = |claimant, object: &str| Claim {
            db: LOSS.database, claimant, object: ObjectKey::new(object).unwrap(), ring: None, key: ObjectKey::new("claim").unwrap(),
        };
        let upload = |projected| Claimant::WriterEpoch { epoch: WriterEpoch(3), projected: Version(projected), expires: 5 };
        let record = |position| Claimant::LogTail { position, projected: Version(0) };
        let patch = Claimant::EraseJob { issuer: LOSS.database, position: 200, expires: 0 };
        let open = remains(true, Some(waiting(AboveEnd::Unknown).recorded()));
        for (claimant, kept) in [
            (upload(0), true), (upload(1), false), (upload(109), false), (upload(110), true),
            (record(9), false), (record(10), true), (Claimant::Rewrite(Uuid::from_u128(4)), true), (patch, false),
        ] {
            assert_eq!(open.keeps(&[claim(claimant, "~objects/file")]), kept, "{claimant:?}");
            assert!(!LossRemains::Free.keeps(&[claim(claimant, "~objects/file")]), "{claimant:?} after the decision");
        }
        assert!(open.keeps(&[claim(upload(1), "~objects/file"), claim(record(10), "~objects/file")]), "one claim is enough");
        assert!(remains(true, None).keeps(&[claim(upload(1), "~objects/file")]), "no end is known before the wait opens");
        let roots = Passthrough::roots(LOSS.database).unwrap();
        assert!(!open.keeps(&[claim(upload(0), &format!("{roots}/{:020}/x", 9))]), "a root says its position in its name");
        assert!(open.keeps(&[claim(upload(0), roots.as_str())]));
        assert!(open.keeps(&[claim(upload(0), &format!("{roots}-x/9"))]));
        let other = Passthrough::roots(LOSS.successor).unwrap();
        assert!(open.keeps(&[claim(upload(110), &format!("{other}/{:020}/x", 9))]));
        assert!(open.keeps_claimed(loss_step::writer_claim(0, None)));
        assert!(open.keeps_claimed(loss_step::writer_claim(110, None)));
        assert!(!open.keeps_claimed(loss_step::writer_claim(109, None)));
    }

    #[test]
    fn a_wait_is_overdue_after_a_day_and_a_settled_one_never() {
        let record = waiting(AboveEnd::Unknown);
        assert!(loss_step::loss_waits(true, None));
        assert!(!loss_step::loss_waits(false, None));
        assert!(loss_step::loss_waits(true, Some(record.recorded().stage)));
        assert!(!loss_step::loss_waits(true, Some(record.nothing_left(6).recorded().stage)));
        assert_eq!(loss_step::overdue(Some(i64::MIN), i64::MAX, LOSS_HOLDS_ALERT_MICROS), Some(i64::MIN));
        assert_eq!(loss_step::overdue(Some(i64::MAX), i64::MIN, LOSS_HOLDS_ALERT_MICROS), None);
        assert_eq!(record.overdue(5 + LOSS_HOLDS_ALERT_MICROS - 1), None);
        assert_eq!(record.overdue(5 + LOSS_HOLDS_ALERT_MICROS), Some(5));
        assert_eq!(record.nothing_left(6).overdue(i64::MAX), None);
    }

    #[tokio::test]
    async fn the_custodian_needs_both_permanent_marks_and_the_settled_disposal_after_an_empty_pass() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let empty = waiting(AboveEnd::Unknown).nothing_left(6);
        let db = LOSS.database;
        let key = CollectionKey::LossHolds { database: db }.encode().unwrap();
        assert!(matches!(store.create(&key, empty.encode().unwrap()).await.unwrap(), CreateOutcome::Created(_)));
        let read = async || records.custody_question(db).await.unwrap().unwrap();
        assert_eq!(read().await, empty);
        ending::close(&store, db, EndMark::Writers).await.unwrap();
        records.prepare_declared_loss_completion(db, 10, rtdb_log::WitnessedDeadline::from_micros(20)).await.unwrap();
        assert_eq!(read().await, empty, "ready is not settled");
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_some());
        assert_eq!(read().await, empty, "the erase mark is missing");
        ending::close(&store, db, EndMark::Erases).await.unwrap();
        let sealed = read().await;
        assert_eq!(sealed.state, LossHoldState::SealedEmpty);
        assert!(sealed.encode().is_err());
        assert!(!sealed.decided());
        assert_eq!(records.loss_holds(db).await.unwrap(), Some(empty));
        let decision = LossHoldDecision::Released { statement: [9; 32] };
        let decided = records.decide_loss_holds(LOSS.admit(rtdb_history::disposal::Custody::Managed, decision).unwrap(), 12).await.unwrap().unwrap().unwrap();
        assert_eq!(read().await, decided);
        assert!(decided.decided());
    }

    #[test]
    fn the_empty_projection_and_unknown_formats_cannot_be_stored_as_loss_evidence() {
        let record = waiting(AboveEnd::Unknown);
        let projected = LossHolds { state: LossHoldState::SealedEmpty, ..record };
        assert!(projected.encode().is_err());
        let mut stored: serde_json::Value = serde_json::from_slice(&record.encode().unwrap()).unwrap();
        stored["state"] = serde_json::to_value(projected.state).unwrap();
        assert!(LossHolds::decode(LOSS.database, &serde_json::to_vec(&stored).unwrap()).is_err());
        stored["state"] = serde_json::to_value(record.state).unwrap();
        stored["format"] = (COLLECTION_FORMAT ^ 1).into();
        assert!(LossHolds::decode(LOSS.database, &serde_json::to_vec(&stored).unwrap()).is_err());
    }

    #[test]
    fn the_stored_form_reads_back_and_refuses_an_unknown_field() {
        for state in [
            LossHoldState::Waiting { since_micros: 5 },
            LossHoldState::Decided { decision: none_stands(2, 110, NoneStandsBasis::ReadToEnd), since_micros: 6 },
            LossHoldState::NothingLeft { since_micros: 6 },
        ] {
            let record = LossHolds { state, ..waiting(AboveEnd::NothingAcknowledged) };
            assert_eq!(LossHolds::decode(LOSS.database, &record.encode().unwrap()).unwrap(), record);
        }
        let mut stored: serde_json::Value = serde_json::from_slice(&waiting(AboveEnd::Unknown).encode().unwrap()).unwrap();
        stored["reason"] = "hold".into();
        assert!(LossHolds::decode(LOSS.database, &serde_json::to_vec(&stored).unwrap()).is_err());
        let earlier = br#"{"format":1,"successor":"00000000-0000-0000-0000-000000000002","end":9,"above_end":"unknown","state":{"state":"waiting","since_micros":5}}"#;
        assert!(LossHolds::decode(LOSS.database, earlier).is_err(), "a record that names one number is refused");
    }
}
