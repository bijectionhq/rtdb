use std::{num::{NonZeroU64, NonZeroUsize}, sync::Mutex, time::{Duration, Instant}};

use lru::LruCache;

use super::{
    ActivationAuthority, Binding, Custody, HostedApplication, HostedDurability, HostedGenesis, Publication, ServingApplication, State, VerifiedSuccessor,
    clock, conflict, corrupt, placement::GrantCensus, recovery_work::RecoveryPreparation, unavailable,
};

use rtdb_stream_journal::{Epoch, JournalError, JournalTrustAnchor, Lsn, StreamId, StreamJournal};
use rtdb_db::HoldRef;
use rtdb_lineage::{SignedApplicationCut, SignedInstallationAnchor, SignedLineageSegment};
use rtdb_node::{Clock, MultiServing, SystemClock, serving::ServingDriver};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod delta;
pub(in crate::multi) use delta::{PreparedMove, PreparedWatermark, ReservedDelta, SourceAdmission, valid_budget};


#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum LossPolicy {
    Lossless,
    AcceptUnknownTail,
}

#[derive(Clone, Copy)]
pub(in crate::multi) enum PredecessorStream {
    Hosted(Uuid),
    Standalone(StreamId),
}

#[derive(Clone, Copy)]
enum SourceFence {
    SettledPrefix,
    PermanentClose { expected: Option<(SignedApplicationCut, Lsn)>, destination: Option<[u8; 32]> },
}

#[derive(Clone, Copy)]
struct FencedApplicationCut {
    cut: SignedApplicationCut,
    closed_for: Option<[u8; 32]>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Operation {
    pub predecessor: Binding,
    pub operation_id: Uuid,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlannedRecovery {
    pub budget: rtdb_db::PreparedDelta,
    pub expires_at_micros: i64,
}

impl PlannedRecovery {
    pub(in crate::multi) fn valid(self) -> bool {
        self.expires_at_micros > 0 && valid_budget(self.budget)
    }

    pub(in crate::multi) fn remaining(self) -> Duration {
        Duration::from_micros(self.expires_at_micros.saturating_sub(SystemClock.now().0).max(0) as u64)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedRecoverySource {
    pub order: Operation,
    #[serde(rename = "cell")]
    pub serving_cell: Uuid,
    pub install_attempt: NonZeroU64,
    pub serving_epoch: u64,
    pub serving_operation: Option<Uuid>,
    pub recovery_operation: Option<Uuid>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RecoveryGrantDrain {
    source: HostedRecoverySource,
    census: GrantCensus,
}

pub(super) struct GrantWindows(Mutex<LruCache<(String, Operation), Duration>>);

impl Default for GrantWindows {
    fn default() -> Self {
        Self(Mutex::new(LruCache::sparse(NonZeroUsize::new(4_096).unwrap())))
    }
}

impl GrantWindows {
    fn observe_closed(&self, name: &str, operation: Operation, clock: &clock::ElapsedClock) {
        if let Some(now) = clock() {
            self.0.lock().unwrap().get_or_insert((name.to_owned(), operation), || now);
        }
    }

    fn started(&self, name: &str, operation: Operation) -> Option<Duration> {
        self.0.lock().unwrap().get(&(name.to_owned(), operation)).copied()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Intent {
    pub(in crate::multi) operation: Operation,
    pub(in crate::multi) destination_cell: Option<Uuid>,
    pub(in crate::multi) loss_policy: LossPolicy,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceCut {
    pub(super) lsn: u64,
    pub(super) position: u64,
    pub(super) system_time: i64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SignedAuthentication {
    pub(super) source: SignedApplicationCut,
    pub(super) anchor: SignedInstallationAnchor,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(in crate::multi) enum InstallationSource {
    Backup,
    Salvage { keeper: Uuid },
}

impl InstallationSource {
    pub(in crate::multi) fn is_backup(&self) -> bool { matches!(self, Self::Backup) }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Installation {
    pub(super) manifest_digest: [u8; 32],
    pub(super) source_cut: SourceCut,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) key_hold: Option<rtdb_crypt::RecoveryKeyHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) hold: Option<HoldRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) objects_sha256: Option<[u8; 32]>,
    pub(super) durability: Option<HostedDurability>,
    pub(super) signed_authentication: SignedAuthentication,
    pub(super) source: InstallationSource,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "PendingRecord", into = "PendingRecord")]
pub(super) struct Pending {
    pub(super) intent: Intent,
    pub(super) planned: Option<PlannedRecovery>,
    target: RecoveryTarget,
    source_exclusion: Option<SourceExclusion>,
    grant_expiry: Option<clock::GrantExpiry>,
    source_close: SourceClose,
    source_terminal: Option<SignedApplicationCut>,
    source_read_drain: Option<SourceReadDrain>,
    pub(super) standby_reserved: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SourceExclusion;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum SourceReadDrain {
    Waiting { expiry: Option<clock::GrantExpiry> },
    Drained,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SourceClose {
    None,
    Required,
    Pinned,
    Bound([u8; 32]),
}

impl SourceClose {
    fn is_required(self) -> bool { self != Self::None }

    fn is_pinned(self) -> bool { matches!(self, Self::Pinned | Self::Bound(_)) }

    fn destination(self) -> Option<[u8; 32]> {
        match self { Self::Bound(destination) => Some(destination), _ => None }
    }
}

fn close_destination(intent: Intent, target: &HostedApplication) -> Option<[u8; 32]> {
    let cell = intent.destination_cell?;
    let mut bytes = b"rtdb.multi/close-destination/v1\0".to_vec();
    bytes.extend_from_slice(intent.operation.predecessor.incarnation.as_bytes());
    bytes.extend_from_slice(&intent.operation.predecessor.revision.to_be_bytes());
    bytes.extend_from_slice(intent.operation.operation_id.as_bytes());
    bytes.extend_from_slice(cell.as_bytes());
    bytes.extend_from_slice(target.stream.journal.as_bytes());
    bytes.extend_from_slice(target.incarnation().as_bytes());
    target.durability.append_identity(&mut bytes);
    Some(Sha256::digest(bytes).into())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecoveryTarget {
    AwaitingCut,
    Sealed(SignedApplicationCut),
    Installed { seal: Option<SignedApplicationCut>, installation: Installation },
}

impl RecoveryTarget {
    fn new(seal: Option<SignedApplicationCut>, installation: Option<Installation>) -> Self {
        match (seal, installation) {
            (seal, Some(installation)) => Self::Installed { seal, installation },
            (Some(seal), None) => Self::Sealed(seal),
            (None, None) => Self::AwaitingCut,
        }
    }

    fn seal(self) -> Option<SignedApplicationCut> {
        match self {
            Self::Sealed(seal) | Self::Installed { seal: Some(seal), .. } => Some(seal),
            _ => None,
        }
    }

    fn installation(self) -> Option<Installation> {
        match self {
            Self::Installed { installation, .. } => Some(installation),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PendingRecord {
    intent: Intent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    planned: Option<PlannedRecovery>,
    installation: Option<Installation>,
    sealed_segment_end: Option<Lsn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sealed_source: Option<SignedApplicationCut>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    grants_drained: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    grant_expiry: Option<clock::GrantExpiry>,
    source_close_required: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    source_close_pinned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_close_destination: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_terminal: Option<SignedApplicationCut>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_read_drain: Option<SourceReadDrain>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    standby_reserved: bool,
}

impl Publication {
    pub(super) fn retains_read_floor(&self, position: u64) -> bool {
        position <= self.retained_through()
    }

    pub(super) fn retained_through(&self) -> u64 {
        self.recovery.source_cut.position
    }

    pub(super) fn has_hosted_custody(&self) -> bool {
        installation_custody(self.recovery.key_hold, self.recovery.hold, self.recovery.objects_sha256) == Some(Custody::Hosted)
    }

    pub(super) fn predecessor_was_sealed(&self) -> bool {
        self.recovery.sealed_segment_end.is_some()
    }

    pub(super) fn replaces_funded_history(&self) -> bool {
        self.recovery.loss_policy == LossPolicy::AcceptUnknownTail && self.recovery.source_terminal.is_some()
    }
}

impl TryFrom<PendingRecord> for Pending {
    type Error = &'static str;

    fn try_from(record: PendingRecord) -> std::result::Result<Self, Self::Error> {
        if record.sealed_source.is_some_and(|cut| !cut.valid())
            || record.sealed_segment_end != record.sealed_source.map(|cut| cut.through)
        {
            return Err("a pending recovery's sealed cut does not end at its sealed end");
        }
        if record.grant_expiry.is_some_and(|expiry| !expiry.valid()) {
            return Err("a grant expiry must be a positive clock deadline");
        }
        if record.source_terminal.is_some_and(|cut| !cut.valid())
            || record.source_terminal.is_some() && (record.source_close_destination.is_none()
                || record.intent.loss_policy == LossPolicy::Lossless && record.source_terminal != record.sealed_source)
        {
            return Err("the terminal source requires an exact destination-bound recovery");
        }
        if record.source_read_drain.is_some() && record.source_terminal.is_none()
            || matches!(record.source_read_drain, Some(SourceReadDrain::Waiting { expiry: Some(expiry) }) if !expiry.valid())
        {
            return Err("a source read drain requires the terminal certificate and a valid expiry");
        }
        let source_close = match (record.source_close_required, record.source_close_pinned, record.standby_reserved, record.source_close_destination) {
            (true, true, true, Some(destination)) => SourceClose::Bound(destination),
            (true, true, true, None) => SourceClose::Pinned,
            (true, false, _, None) => SourceClose::Required,
            (false, false, _, None) => SourceClose::None,
            _ => return Err("a pinned source close requires a funded standby"),
        };
        Ok(Self { intent: record.intent, planned: record.planned, target: RecoveryTarget::new(record.sealed_source, record.installation),
            source_exclusion: record.grants_drained.then_some(SourceExclusion), grant_expiry: record.grant_expiry,
            source_close, source_terminal: record.source_terminal, source_read_drain: record.source_read_drain,
            standby_reserved: record.standby_reserved })
    }
}

impl From<Pending> for PendingRecord {
    fn from(pending: Pending) -> Self {
        Self {
            intent: pending.intent,
            planned: pending.planned,
            installation: pending.target.installation(),
            sealed_segment_end: pending.target.seal().map(|cut| cut.through),
            sealed_source: pending.target.seal(),
            grants_drained: pending.source_exclusion.is_some(),
            grant_expiry: pending.grant_expiry,
            source_close_required: pending.source_close.is_required(),
            source_close_pinned: pending.source_close.is_pinned(),
            source_close_destination: pending.source_close.destination(),
            source_terminal: pending.source_terminal,
            source_read_drain: pending.source_read_drain,
            standby_reserved: pending.standby_reserved,
        }
    }
}

impl Pending {
    fn has_bound_source_cut(self) -> bool {
        self.source_terminal.is_some() || self.source_close.destination().is_some() && self.target.seal().is_some()
    }
}

/// A published recovery. Its source cut is the publication's lineage
/// segment's, so it keeps only the anchor of its installation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Completed {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) ranked_closure: Option<super::ranked::RankedClosure>,
    loss_policy: LossPolicy,
    source_cut: SourceCut,
    sealed_segment_end: Option<Lsn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_terminal: Option<SignedApplicationCut>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_hold: Option<rtdb_crypt::RecoveryKeyHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hold: Option<HoldRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    objects_sha256: Option<[u8; 32]>,
    pub(super) durability: Option<HostedDurability>,
    #[serde(rename = "signed_installation_anchor")]
    signed_anchor: SignedInstallationAnchor,
    source: InstallationSource,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "stage", rename_all = "kebab-case")]
pub(crate) enum Status {
    Pending {
        intent: Intent,
        #[serde(skip_serializing_if = "Option::is_none")]
        planned: Option<PlannedRecovery>,
        candidate: Option<Uuid>,
        grants_closed: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        prepared_move: Option<PreparedMove>,
        installation: Option<Installation>,
        sealed_segment_end: Option<Lsn>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sealed_source: Option<SignedApplicationCut>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        source_fence_required: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        source_terminal: Option<SignedApplicationCut>,
        #[serde(skip_serializing_if = "Option::is_none")]
        ranked_closure: Option<super::ranked::RankedClosure>,
    },
    Published {
        intent: Intent,
        binding: Binding,
        installation: Installation,
        sealed_segment_end: Option<Lsn>,
        #[serde(skip_serializing_if = "Option::is_none")]
        ranked_closure: Option<super::ranked::RankedClosure>,
    },
}

#[cfg(unix)]
pub(super) enum CustodySettlement {
    Abandoned(Option<HostedApplication>),
    Published(Installation),
}

/// The custody an installation's holds amount to, or `None` when they are
/// not a prefix of key, journal and objects.
fn installation_custody(
    key_hold: Option<rtdb_crypt::RecoveryKeyHold>,
    hold: Option<HoldRef>,
    objects_sha256: Option<[u8; 32]>,
) -> Option<Custody> {
    match (key_hold, hold, objects_sha256) {
        (None, None, None) => Some(Custody::Intent),
        (Some(_), Some(_), None) => Some(Custody::Journal),
        (Some(_), Some(_), Some(digest)) if digest != [0; 32] => Some(Custody::Hosted),
        _ => None,
    }
}

impl State {
    fn without_pending_recovery(&self) -> Self {
        let mut next = self.clone();
        next.recovery = None;
        next.prepared_move = None;
        next.recovery_target = None;
        if next.publication.is_none() { next.custody = Custody::Unused; }
        next
    }

    pub(super) fn signed_installation_anchor(&self) -> Option<SignedInstallationAnchor> {
        self.publication.as_ref().map(|publication| publication.recovery.signed_anchor)
            .or_else(|| self.alias_archive.and_then(|archive| archive.published))
    }

    /// Whether a cut through `end` keeps every append the serving
    /// incarnation already published as its lineage floor.
    pub(super) fn keeps_lineage_floor(&self, end: Lsn) -> bool {
        self.floor.as_ref().is_none_or(|floor| floor.source.through <= end)
    }

    fn keeps_application_floor(&self, installation: Installation) -> bool {
        self.keeps_lineage_floor(Lsn(installation.source_cut.lsn)) && match self.floor.as_ref() {
            Some(floor) => {
                let source = installation.signed_source();
                source.journal == floor.source.journal && source.stream == floor.source.stream
                    && (source.through > floor.source.through || source.root == floor.source.root)
            },
            None => true,
        }
    }

    fn recovery_source(&self, order: Operation) -> Result<HostedRecoverySource> {
        let pending = self.pending(order)?;
        if !self.grants_closed || !pending.source_close.is_required() || !pending.standby_reserved {
            return Err(conflict());
        }
        self.source_residence(order)
    }

    fn source_residence(&self, order: Operation) -> Result<HostedRecoverySource> {
        let reservation = self.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref()).ok_or_else(conflict)?;
        let serving_operation = self.serving_operation();
        Ok(HostedRecoverySource {
            order,
            serving_cell: self.serving_cell().ok_or_else(conflict)?,
            install_attempt: reservation.attempt,
            serving_epoch: self.serving_epoch(),
            serving_operation,
            recovery_operation: if serving_operation.is_none() {
                self.publication.as_ref().map(|prior| prior.operation)
            } else {
                None
            },
        })
    }

    pub(super) fn source_needing_drain(&self, order: Operation) -> Option<HostedRecoverySource> {
        if self.pending(order).ok()?.source_exclusion.is_some() { return None; }
        self.recovery_source(order).ok()
    }

    pub(super) fn valid_recovery(&self) -> bool {
        if self.recovery_grant_drain.as_ref().is_some_and(|drain| {
            self.recovery_source(drain.source.order).ok() != Some(drain.source)
                || !drain.census.valid()
                || drain.census.drained() && !self.recovery.is_some_and(|pending| pending.source_exclusion.is_some())
        }) {
            return false;
        }
        let supersession_valid = self.superseded_recovery.is_none_or(|operation| {
            operation.predecessor == self.binding && !operation.operation_id.is_nil()
                && self.recovery.is_none_or(|pending| pending.intent.operation != operation)
        });
        if self.custody < Custody::Intent {
            return self.recovery.is_none()
                && self.recovery_target.is_none()
                && supersession_valid
                && self.publication.is_none();
        }
        let pending_valid = self.recovery.is_some_and(|pending| {
            pending.intent.operation.predecessor == self.binding
                && !pending.intent.operation.operation_id.is_nil()
                && pending.planned.is_none_or(|plan| plan.valid() && pending.intent.loss_policy == LossPolicy::Lossless
                    && self.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref()).is_some()
                    && self.prepared_move.as_ref().is_none_or(|prepared| prepared.budget == plan.budget)
                    && (!self.grants_closed || self.prepared_move.as_ref().and_then(PreparedMove::reserved).is_some()))
                && (pending.source_exclusion.is_none() || self.grants_closed)
                && (pending.grant_expiry.is_none() || self.grants_closed)
                && (!pending.source_close.is_required() || self.grants_closed
                    && (pending.intent.loss_policy == LossPolicy::Lossless || self.funding_authority.is_some())
                    && pending.intent.destination_cell.is_some()
                    && self.hosted.as_ref().is_some_and(|hosted| hosted.reservation.is_some()))
                && (!pending.source_close.is_pinned() || pending.standby_reserved)
                && pending.source_close.destination().is_none_or(|destination| {
                    self.recovery_target.as_ref().and_then(|target| close_destination(pending.intent, target)) == Some(destination)
                })
                && pending.source_terminal.is_none_or(|cut| {
                    self.funding_authority.is_some() && self.grants_closed && cut.valid()
                        && self.floor.as_ref().is_none_or(|floor| {
                            cut.stream == floor.source.stream && cut.journal == floor.source.journal
                                && cut.through >= floor.source.through
                                && (cut.through != floor.source.through || cut.root == floor.source.root)
                        })
                })
                && (!pending.standby_reserved || self.recovery_target.is_some()
                    && self.hosted.as_ref().is_some_and(|hosted| hosted.reservation.is_some()))
                && pending
                    .intent
                    .destination_cell
                    .is_none_or(|cell| !cell.is_nil())
                && pending.target.seal().is_none_or(|cut| {
                    self.grants_closed && cut.valid()
                        && self.signed_installation_anchor().is_none_or(|anchor| anchor.is_in(cut))
                })
                && pending.target.installation().is_none_or(|installation| {
                    installation.source_cut.lsn != 0
                        && installation.valid_authentication(self.signed_installation_anchor(), pending.intent.destination_cell.is_some())
                        && installation_custody(installation.key_hold, installation.hold, installation.objects_sha256)
                            .is_some_and(|custody| self.custody >= custody)
                        && match pending.intent.loss_policy {
                            LossPolicy::Lossless => installation.source.is_backup() && pending.target.seal() == Some(installation.signed_source()),
                            LossPolicy::AcceptUnknownTail => pending.target.seal().is_none()
                                && pending.source_terminal.is_none_or(|terminal| preserves_source_cut(terminal, installation.signed_source())),
                        }
                })
        });
        let publication_valid = self.publication.as_ref().is_some_and(|publication| {
            let completed = &publication.recovery;
            let segment = &publication.signed_segment;
            completed.source_cut.lsn != 0
                && publication.installation().valid_authentication(None, publication.destination_cell.is_some())
                && segment.predecessor == publication.predecessor
                && segment.successor == self.binding
                && segment.source.through == Lsn(completed.source_cut.lsn)
                && installation_custody(completed.key_hold, completed.hold, completed.objects_sha256)
                    .is_some_and(|custody| self.custody >= custody)
                && completed.ranked_closure.is_none_or(|closure| {
                    self.ranked.is_some() && closure.valid_for(publication.predecessor.incarnation)
                })
                && publication.predecessor.revision.checked_add(1) == Some(self.binding.revision)
                && completed.source_terminal.is_none_or(|terminal| match completed.loss_policy {
                    LossPolicy::Lossless => terminal == segment.source,
                    LossPolicy::AcceptUnknownTail => preserves_source_cut(terminal, segment.source),
                })
                && match completed.loss_policy {
                    LossPolicy::Lossless => completed.source.is_backup()
                        && completed.sealed_segment_end == Some(Lsn(completed.source_cut.lsn)),
                    LossPolicy::AcceptUnknownTail => completed.sealed_segment_end.is_none(),
                }
        });
        let destination_valid = match (&self.hosted, &self.recovery_target, self.recovery) {
            (Some(_), Some(selected), Some(pending)) => (self.grants_closed
                || pending.intent.loss_policy == LossPolicy::Lossless && pending.target.installation().is_none())
                && pending.intent.destination_cell.is_some()
                && !selected.stream.journal.is_nil()
                && !selected.incarnation().is_nil()
                && selected.durability.valid()
                && self.current_durability().is_some_and(|media| media.distinct_custody(selected.durability))
                && pending.target.installation().is_none_or(|installation| {
                    let anchor = installation.signed_authentication.anchor;
                    selected.stream.matches(anchor.journal, anchor.stream) && installation.durability == Some(selected.durability)
                }),
            (Some(_), None, Some(pending)) => pending.target.installation().is_none(),
            (_, None, _) => true,
            _ => false,
        };
        destination_valid
            && self.publication.as_ref().is_none_or(|publication| self.hosted.is_none()
                || Uuid::from_u128(publication.recovery.signed_anchor.stream.0) == self.binding.incarnation)
            && (self.recovery.is_none() || pending_valid)
            && supersession_valid
            && (self.publication.is_none() || publication_valid)
            && (pending_valid || publication_valid)
    }

    pub(super) fn pending(&self, operation: Operation) -> Result<Pending> {
        self.require(operation.predecessor)?;
        self.recovery
            .filter(|pending| pending.intent.operation == operation)
            .ok_or_else(conflict)
    }

    pub(super) fn publication_status(&self, operation: Operation) -> Result<Option<Status>> {
        let Some(publication) = self
            .publication
            .as_ref()
            .filter(|prior| prior.operation == operation.operation_id)
        else {
            return Ok(None);
        };
        if operation.predecessor != publication.predecessor {
            return Err(conflict());
        }
        Ok(Some(publication.recovery_status(self.binding)))
    }
}

impl Publication {
    fn recovery_status(&self, binding: Binding) -> Status {
        let completed = &self.recovery;
        Status::Published {
            intent: Intent {
                operation: Operation { predecessor: self.predecessor, operation_id: self.operation },
                destination_cell: self.destination_cell,
                loss_policy: completed.loss_policy,
            },
            binding,
            installation: self.installation(),
            sealed_segment_end: completed.sealed_segment_end,
            ranked_closure: completed.ranked_closure,
        }
    }
}

impl Publication {
    fn installation(&self) -> Installation {
        let completed = &self.recovery;
        Installation {
            manifest_digest: self.manifest_digest,
            source_cut: completed.source_cut,
            key_hold: completed.key_hold,
            hold: completed.hold,
            objects_sha256: completed.objects_sha256,
            durability: completed.durability,
            signed_authentication: SignedAuthentication { source: self.signed_segment.source, anchor: completed.signed_anchor },
            source: completed.source,
        }
    }
}

impl Installation {
    pub(super) fn signed_source(&self) -> SignedApplicationCut {
        self.signed_authentication.source
    }

    #[cfg(feature = "backup-object-holds")]
    pub(in crate::multi) fn signed_lineage_custody(self) -> Option<([u8; 32], rtdb_crypt::RecoveryKeyHold, [u8; 32], SignedApplicationCut)> {
        self.hold?;
        Some((self.manifest_digest, self.key_hold?, self.objects_sha256?, self.signed_source()))
    }

    fn valid_authentication(self, inherited: Option<SignedInstallationAnchor>, hosted: bool) -> bool {
        let SignedAuthentication { source, anchor } = self.signed_authentication;
        let source_valid = match self.source {
            InstallationSource::Backup => true,
            InstallationSource::Salvage { keeper } => hosted && !keeper.is_nil() && self.objects_sha256.is_some(),
        };
        source_valid && source.valid() && source.through == Lsn(self.source_cut.lsn)
            && self.objects_sha256.is_some() == self.durability.is_some()
            && self.durability.is_none_or(|media| media.valid() && hosted)
            && anchor.valid() && (anchor.journal != source.journal || anchor.stream != source.stream)
            && self.hold.map_or(!hosted, |hold| hold.checkpoint.at == anchor.position)
            && inherited.is_none_or(|anchor| anchor.is_in(source))
    }
}

impl ActivationAuthority {
    #[cfg(any(test, feature = "backup-object-holds"))]
    pub(in crate::multi) async fn prepare_hosted_destination(
        &self, name: &str, operation: Operation, destination: &StreamJournal, durability: HostedDurability,
    ) -> Result<HostedApplication> {
        self.access.require_operator()?;
        self.require_independent_application(name, destination.anchor())?;
        durability.require_anchor(destination.anchor())?;
        let journal = destination.anchor().journal().0;
        let check = |state: &State| {
            let pending = state.pending(operation)?;
            if state.hosted.is_none() || (!state.grants_closed && pending.intent.loss_policy != LossPolicy::Lossless)
                || !state.current_durability().is_some_and(|media| media.distinct_custody(durability))
                || pending.intent.destination_cell.is_none()
                || self.serving_cell != pending.intent.destination_cell
                || state.recovery_target.as_ref().is_some_and(|selected| selected.stream.journal != journal || selected.durability != durability)
            {
                return Err(conflict());
            }
            Ok(())
        };
        let (_, observed) = self.read(name).await?;
        let observed = observed.ok_or_else(unavailable)?;
        check(&observed)?;
        if let Some(selected) = observed.recovery_target { return Ok(selected); }

        let stream = HostedGenesis { journal, genesis: destination.genesis().await.map_err(super::journal_error)? };
        let target = HostedApplication { stream, durability };
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            check(state)?;
            if state.recovery_target.is_some() { return Ok(None); }
            let mut next = state.clone();
            next.recovery_target = Some(target.clone());
            Ok(Some(next))
        }).await?;
        state.recovery_target.ok_or_else(conflict)
    }

    pub(crate) async fn begin_recovery(
        &self,
        name: &str,
        intent: Intent,
        supersedes: Option<Uuid>,
    ) -> Result<Status> {
        let operation = intent.operation;
        self.candidate(name, intent)?;
        let state = self
            .change_with_preparation(
                name,
                super::TransitionRead::Begin(intent),
                |state, _| recovery_intent_update(state.ok_or_else(unavailable)?, intent, supersedes),
                |next| Ok(next.grants_closed.then_some((intent, RecoveryPreparation::Begin { supersedes }))),
            )
            .await?;
        self.recovery_status_at(name, &state, operation)
    }

    pub(super) async fn plan_recovery(&self, name: &str, intent: Intent, planned: PlannedRecovery) -> Result<Status> {
        self.accept_recovery_plan(name, intent, planned, false).await
    }

    pub(super) async fn accept_recovery_plan(
        &self, name: &str, intent: Intent, planned: PlannedRecovery, queued: bool,
    ) -> Result<Status> {
        self.candidate(name, intent)?;
        if !planned.valid() { return Err(conflict()); }
        let state = self.change_with_preparation(name, super::TransitionRead::Begin(intent),
            |state, _| {
                let state = state.ok_or_else(unavailable)?;
                if let Some(Status::Published { intent: published, .. }) = state.publication_status(intent.operation)? {
                    return if published == intent { Ok(None) } else { Err(conflict()) };
                }
                if let Some(existing) = state.recovery {
                    return if existing.intent == intent && existing.planned == Some(planned) { Ok(None) } else { Err(conflict()) };
                }
                if !queued && planned.remaining().is_zero() { return Err(planned_recovery_expired()); }
                planned_recovery_update(state, intent, planned)
            },
            |_| Ok(Some((intent, RecoveryPreparation::Planned(planned)))),
        ).await?;
        self.recovery_status_at(name, &state, intent.operation)
    }

    pub async fn hosted_recovery_source_frozen(&self, name: &str, binding: Binding, serving_epoch: u64) -> Result<bool> {
        let Some(cell) = self.serving_cell else { return Ok(false); };
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        if state.binding != binding || state.serving_cell() != Some(cell) || state.serving_epoch() != serving_epoch
            || !state.grants_closed || !state.recovery.is_some_and(|pending| pending.source_close.is_required())
        {
            return Ok(false);
        }
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        Ok(true)
    }

    pub async fn hosted_recovery_source_drain(
        &self, name: &str, installation: Uuid, org: &str, order: Operation, media: HostedDurability,
    ) -> Result<Option<HostedRecoverySource>> {
        self.access.require_operator()?;
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        state.hosted_reservation(installation, org)?;
        if state.publication_status(order)?.is_some() { return Ok(None); }
        let source = state.recovery_source(order)?;
        if self.serving_cell != Some(source.serving_cell) || state.current_durability() != Some(media) {
            return Err(conflict());
        }
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        Ok(Some(source))
    }

    pub async fn record_recovery_source_grants(
        &self, name: &str, installation: Uuid, org: &str, source: HostedRecoverySource,
        media: HostedDurability, remaining: Vec<Uuid>,
    ) -> Result<bool> {
        if self.serving_cell != Some(source.serving_cell) { return Err(conflict()); }
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.hosted_reservation(installation, org)?;
            if state.recovery_source(source.order)? != source || state.current_durability() != Some(media) {
                return Err(conflict());
            }
            let prior = state.recovery_grant_drain.as_ref();
            if prior.is_some_and(|prior| prior.source != source) { return Err(conflict()); }
            let census = GrantCensus::observe(prior.map(|prior| &prior.census), remaining.clone())?;
            if prior.is_some_and(|prior| prior.census == census) { return Ok(None); }
            let mut next = state.clone();
            if census.drained() {
                let mut pending = state.pending(source.order)?;
                pending.source_exclusion = Some(SourceExclusion);
                next.recovery = Some(pending);
            }
            next.recovery_grant_drain = Some(RecoveryGrantDrain { source, census });
            Ok(Some(next))
        }).await?;
        let drained = state.recovery_grant_drain.as_ref().ok_or_else(corrupt)?.census.drained();
        tracing::info!(target: "rtdb::recovery", operation_id = %source.order.operation_id,
            phase = "record_recovery_source_grants", drained, "Recovery source census recorded");
        Ok(drained)
    }

    async fn wait_for_released_grants(&self, name: &str, operation: Operation) -> Result<State> {
        self.wait_for_source_state(name, |state| {
            Ok(state.publication_status(operation)?.is_some() || state.pending(operation)?.source_exclusion.is_some())
        }).await
    }

    async fn wait_for_source_state(&self, name: &str, ready: impl Fn(&State) -> Result<bool>) -> Result<State> {
        let stream = self.control_stream(name)?;
        let journal = &self.shard(name).await?.journal;
        loop {
            let (head, record) = self.read_record(name).await?;
            let (state, bytes) = record.ok_or_else(unavailable)?;
            if ready(&state)? {
                self.control_proof(name, stream, head, &bytes).await?;
                return Ok(state);
            }
            let next = Lsn(head.0.checked_add(1).ok_or_else(corrupt)?);
            match journal.read(stream, next, 1, clock::DRAIN_WINDOW).await {
                Ok(_) | Err(JournalError::Trimmed { .. }) => (),
                Err(error) => return Err(super::journal_error(error)),
            }
        }
    }

    pub(in crate::multi) async fn wait_recovery_grants_drained(&self, name: &str, operation: Operation) -> Result<()> {
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        self.record_recovery_grant_drain(name, operation, state).await.map(drop)
    }

    async fn record_recovery_grant_expiry(&self, name: &str, operation: Operation, state: State) -> Result<State> {
        let Some(pending) = state.recovery.filter(|pending| pending.intent.operation == operation
            && state.grants_closed && pending.source_exclusion.is_none() && pending.grant_expiry.is_none()) else { return Ok(state); };
        let Some(expiry) = self.grant_expiry_after_closure(name).await
        else { return Ok(state); };
        self.change(name, |current| {
            let current = current.ok_or_else(unavailable)?;
            if !current.grants_closed { return Ok(None); }
            let Some(recovery) = current.recovery.filter(|recovery| recovery.intent == pending.intent
                && recovery.source_exclusion.is_none() && recovery.grant_expiry.is_none()) else { return Ok(None); };
            let mut next = current.clone();
            next.recovery = Some(Pending { grant_expiry: Some(expiry), ..recovery });
            Ok(Some(next))
        }).await
    }

    async fn record_recovery_grant_drain(&self, name: &str, operation: Operation, observed: State) -> Result<State> {
        self.access.require_operator()?;
        let pending = observed.pending(operation)?;
        if !observed.grants_closed { return Err(conflict()); }
        if pending.source_exclusion.is_some() { return Ok(observed); }

        let started = Instant::now();
        let expiry = self.wait_for_grant_expiry(
            name, self.recovery_grant_windows.started(name, operation), pending.grant_expiry,
        );
        let drained = if pending.source_close.is_required() {
            tokio::select! {
                Ok(released) = self.wait_for_released_grants(name, operation) => {
                    tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
                        phase = "release_recovery_grants", elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                        succeeded = true, "recovery phase");
                    return Ok(released);
                }
                result = expiry => result,
            }
        } else {
            expiry.await
        };
        tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
            phase = "wait_out_recovery_grants", elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            succeeded = drained.is_ok(), evidence = drained.as_ref().copied().unwrap_or("unavailable"), "recovery phase");
        drained?;
        self.commit_recovery_grant_drain(name, operation).await
    }

    async fn observe_recovery_grant_drain(
        &self, name: &str, operation: Operation, state: State,
    ) -> Result<Option<State>> {
        let pending = state.pending(operation)?;
        if !state.grants_closed { return Err(conflict()); }
        if pending.source_exclusion.is_some() { return Ok(Some(state)); }
        self.recovery_grant_windows.observe_closed(name, operation, self.clock.as_ref());
        let observed_at = self.recovery_grant_windows.started(name, operation);
        let Some(evidence) = self.observe_grant_expiry(name, observed_at, pending.grant_expiry).await? else { return Ok(None); };
        let drained = self.commit_recovery_grant_drain(name, operation).await?;
        let elapsed = observed_at.and_then(|started| (self.clock)()?.checked_sub(started)).unwrap_or_default();
        tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
            phase = "wait_out_recovery_grants", elapsed_ms = elapsed.as_secs_f64() * 1000.0,
            succeeded = true, evidence, "recovery phase");
        Ok(Some(drained))
    }

    async fn commit_recovery_grant_drain(&self, name: &str, operation: Operation) -> Result<State> {
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            if state.publication_status(operation)?.is_some() { return Ok(None); }
            let mut pending = state.pending(operation)?;
            if !state.grants_closed { return Err(conflict()); }
            if pending.source_exclusion.is_some() { return Ok(None); }
            pending.source_exclusion = Some(SourceExclusion);
            let mut next = state.clone();
            next.recovery = Some(pending);
            Ok(Some(next))
        }).await
    }

    async fn drain_terminal_source_reads(&self, name: &str, operation: Operation, state: State, wait: bool) -> Result<Option<State>> {
        let pending = state.pending(operation)?;
        if pending.source_read_drain == Some(SourceReadDrain::Drained) { return Ok(Some(state)); }
        let source = pending.source_terminal.ok_or_else(terminal_fence_required)?;
        self.recovery_read_windows.observe_closed(name, operation, self.clock.as_ref());
        let state = if pending.source_read_drain.is_none() {
            let expiry = self.grant_expiry_after_closure(name).await;
            self.change(name, |state| {
                let state = state.ok_or_else(unavailable)?;
                if state.publication_status(operation)?.is_some() { return Ok(None); }
                let mut pending = state.pending(operation)?;
                if pending.source_terminal != Some(source) { return Err(conflict()); }
                if pending.source_read_drain.is_some() { return Ok(None); }
                pending.source_read_drain = Some(SourceReadDrain::Waiting { expiry });
                let mut next = state.clone();
                next.recovery = Some(pending);
                Ok(Some(next))
            }).await?;
            self.read_certified_recovery_state(name).await?
        } else {
            state
        };
        if state.publication_status(operation)?.is_some() { return Ok(Some(state)); }
        let expiry = match state.pending(operation)?.source_read_drain {
            Some(SourceReadDrain::Waiting { expiry }) => expiry,
            Some(SourceReadDrain::Drained) => return Ok(Some(state)),
            None => return Err(corrupt()),
        };
        let observed_at = self.recovery_read_windows.started(name, operation);
        if wait {
            self.wait_for_grant_expiry(name, observed_at, expiry).await?;
        } else if self.observe_grant_expiry(name, observed_at, expiry).await?.is_none() {
            return Ok(None);
        }
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            if state.publication_status(operation)?.is_some() { return Ok(None); }
            let mut pending = state.pending(operation)?;
            if pending.source_terminal != Some(source) { return Err(conflict()); }
            if pending.source_read_drain == Some(SourceReadDrain::Drained) { return Ok(None); }
            pending.source_read_drain = Some(SourceReadDrain::Drained);
            let mut next = state.clone();
            next.recovery = Some(pending);
            Ok(Some(next))
        }).await?;
        self.read_certified_recovery_state(name).await.map(Some)
    }

    async fn read_certified_recovery_state(&self, name: &str) -> Result<State> {
        let (at, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        self.control_proof(name, self.control_stream(name)?, at, &bytes).await?;
        Ok(state)
    }

    pub(in crate::multi) async fn hosted_recovery_source(
        &self, name: &str, operation: Operation, cell: Uuid, journal: &JournalTrustAnchor,
    ) -> Result<(ServingApplication, Option<SignedApplicationCut>)> {
        self.require_independent_application(name, journal)?;
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        state.pending(operation)?;
        let application = state.commissioned_hosted_application(operation.predecessor.incarnation, cell, journal)?;
        Ok((application, state.floor.map(|floor| floor.source)))
    }

    /// The recovery that published `incarnation`, while it is the database's
    /// current binding: the serving writer's cue to release the recovery's
    /// custody hold, whose `id` is that operation.
    async fn published_recovery(&self, name: &str, incarnation: Uuid) -> Result<Option<Uuid>> {
        let (_, state) = self.read(name).await?;
        Ok(state
            .filter(|state| state.binding.incarnation == incarnation)
            .and_then(|state| state.publication.map(|publication| publication.operation)
                .or_else(|| state.alias_archive.filter(|archive| archive.published.is_some()).map(|archive| archive.plan.operation))))
    }

    /// The serving writer can release the custody hold belonging to its own published recovery.
    pub async fn release_published_recovery_hold(&self, name: &str, driver: &MultiServing) -> Result<()> {
        let holds = driver.active_journal_holds().await;
        if !holds.is_empty()
            && let Some(operation) = self.published_recovery(name, Uuid::from_bytes(driver.incarnation())).await?
            && holds.contains(operation.as_bytes())
            && driver.release_journal_hold(*operation.as_bytes()).await?
        {
            tracing::info!(database = name, operation = %operation, "Released the recovery custody hold");
        }
        Ok(())
    }

    pub(in crate::multi) async fn frozen_hosted_recovery(
        &self, name: &str,
    ) -> Result<Option<(Uuid, Status)>> {
        let (head, record) = self.read_record(name).await?;
        let Some((state, bytes)) = record.filter(|(state, _)| state.grants_closed) else {
            return Ok(None);
        };
        let (Some(source), Some(pending)) = (state.custody_cell(), state.recovery) else {
            return Ok(None);
        };
        if pending.intent.destination_cell.is_none()
            || pending.intent.loss_policy == LossPolicy::Lossless && pending.target.seal().is_none()
        {
            return Ok(None);
        }
        if pending.has_bound_source_cut() {
            self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        }
        Ok(Some((source, self.recovery_status_at(name, &state, pending.intent.operation)?)))
    }

    pub(crate) async fn recovery_status(&self, name: &str, operation: Operation) -> Result<Status> {
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        if state.binding.revision <= operation.predecessor.revision {
            if state.recovery.is_some_and(|pending| pending.intent.operation == operation
                && pending.has_bound_source_cut())
            {
                self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
            }
            return self.recovery_status_at(name, &state, operation);
        }
        match self.recovery_status_for_predecessor(name, operation.predecessor).await? {
            status @ Status::Published { intent, .. } if intent.operation == operation => Ok(status),
            _ => Err(conflict()),
        }
    }

    pub(in crate::multi) async fn portable_recovery_custody(
        &self, name: &str, operation: Operation,
    ) -> Result<(Option<rtdb_lineage::HistoryId>, Option<ReservedDelta>)> {
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        let certified = if state.binding == operation.predecessor {
            self.recovery_status_at(name, &state, operation)?
        } else {
            self.recovery_status(name, operation).await?
        };
        let (policy, reserved) = match certified {
            Status::Pending { intent, prepared_move, .. } => (intent.loss_policy, prepared_move.and_then(|prepared| prepared.admission)),
            Status::Published { intent, .. } => (intent.loss_policy, None),
            _ => return Err(conflict()),
        };
        if policy != LossPolicy::Lossless || state.portable_pages_since.is_none_or(|revision| revision.get() > operation.predecessor.revision) {
            return Ok((None, None));
        }
        let history = self.history_id(name, operation.predecessor).await?;
        let reserved = match reserved { Some(SourceAdmission::Reserved(reserved)) => Some(reserved), _ => None };
        Ok((Some(history), reserved))
    }

    pub(in crate::multi) async fn recovery_status_for_predecessor(&self, name: &str, predecessor: Binding) -> Result<Status> {
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        if state.binding == predecessor {
            let pending = state.recovery.ok_or_else(conflict)?;
            if pending.has_bound_source_cut() {
                self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
            }
            return self.recovery_status_at(name, &state, pending.intent.operation);
        }
        if let Some(publication) = state.publication.as_ref().filter(|publication| publication.predecessor == predecessor) {
            if publication.recovery.source_terminal.is_some() {
                self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
            }
            return Ok(publication.recovery_status(state.binding));
        }
        let revision = predecessor.revision.checked_add(1).ok_or_else(conflict)?;
        if revision >= state.binding.revision {
            return Err(conflict());
        }
        let publication = self.archived_publication(name, predecessor).await?.ok_or_else(conflict)?;
        Ok(publication.recovery_status(publication.signed_segment.successor))
    }

    #[cfg(unix)]
    pub(super) async fn require_custody_release(
        &self, name: &str, operation: Operation, cell: Option<Uuid>, candidate: Uuid,
    ) -> Result<CustodySettlement> {
        let (head, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        if state.hosted.is_none()
            && self.successor_incarnation_in_cell(name, operation.predecessor, operation.operation_id, cell)? != candidate
        {
            return Err(conflict());
        }
        let selected_revision = operation.predecessor.revision.checked_add(1).ok_or_else(conflict)?;
        let superseded = !state.history.is_empty()
            && self.recovery_was_superseded(name, operation, head).await?;
        let publication = match state.binding.revision.cmp(&selected_revision) {
            std::cmp::Ordering::Greater => self.archived_publication(name, operation.predecessor).await?,
            std::cmp::Ordering::Equal => state.publication.filter(|publication| publication.predecessor == operation.predecessor),
            std::cmp::Ordering::Less => None,
        };
        if superseded || publication.as_ref().is_some_and(|publication| publication.operation != operation.operation_id) {
            let genesis = if state.hosted.is_some() {
                Some(self.archived_recovery_target(name, operation, cell, candidate, head).await?)
            } else { None };
            return Ok(CustodySettlement::Abandoned(genesis));
        }
        if let Some(publication) = publication && publication.destination_cell == cell
            && publication.signed_segment.successor.incarnation == candidate
        {
            return Ok(CustodySettlement::Published(publication.installation()));
        }
        Err(Anomaly::new(
            AnomalyCategory::Conflict,
            "rtdb/activation-custody-pending",
            "The recovery authority has not settled this candidate",
        ))
    }

    #[cfg(unix)]
    pub(super) async fn object_release_installation(
        &self, name: &str, operation: Operation, cell: Option<Uuid>, candidate: Uuid,
    ) -> Result<Option<Installation>> {
        match self.require_custody_release(name, operation, cell, candidate).await {
            Ok(CustodySettlement::Abandoned(_)) => return Ok(None),
            Ok(CustodySettlement::Published(installation)) => return Ok(Some(installation)),
            Err(error) if error.code == "rtdb/activation-custody-pending" => (),
            Err(error) => return Err(error),
        }
        Err(Anomaly::new(
            AnomalyCategory::Conflict,
            "rtdb/activation-object-custody",
            "The retained activation decision must settle this exact candidate",
        ))
    }

    fn recovery_status_at(
        &self,
        name: &str,
        state: &State,
        operation: Operation,
    ) -> Result<Status> {
        if let Some(status) = state.publication_status(operation)? {
            return Ok(status);
        }
        let pending = state.pending(operation)?;
        Ok(Status::Pending {
            intent: pending.intent,
            planned: pending.planned,
            candidate: if state.hosted.is_some() {
                state.recovery_target.as_ref().map(HostedApplication::incarnation)
            } else {
                Some(self.candidate(name, pending.intent)?)
            },
            grants_closed: state.grants_closed,
            prepared_move: state.prepared_move.clone(),
            installation: pending.target.installation(),
            sealed_segment_end: pending.target.seal().map(|cut| cut.through),
            sealed_source: pending.target.seal(),
            source_fence_required: state.funding_authority.is_some()
                && pending.intent.loss_policy == LossPolicy::AcceptUnknownTail && pending.source_terminal.is_none(),
            source_terminal: pending.source_terminal,
            ranked_closure: state.ranked.and_then(|ranked| ranked.closure),
        })
    }

    pub(crate) async fn freeze_recovery(&self, name: &str, operation: Operation) -> Result<Status> {
        let state = self
            .change_with_preparation(
                name,
                super::TransitionRead::None,
                |state, _| {
                    let state = state.ok_or_else(unavailable)?;
                    if state.publication_status(operation)?.is_some() {
                        return Ok(None);
                    }
                    let pending = state.pending(operation)?;
                    if state.grants_closed {
                        if pending.source_close != SourceClose::Required || !pending.standby_reserved {
                            return Ok(None);
                        }
                        let mut next = state.clone();
                        next.recovery = Some(Pending { source_close: SourceClose::Pinned, ..pending });
                        return Ok(Some(next));
                    }
                    if pending.intent.loss_policy == LossPolicy::Lossless
                        && state.hosted.as_ref().is_some_and(|hosted| hosted.reservation.is_some())
                        && !pending.standby_reserved
                    {
                        return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/recovery-standby-required",
                            "The exact destination standby must reserve capacity before closing source grants"));
                    }
                    if pending.planned.is_some_and(|planned| planned.remaining().is_zero()) {
                        return Err(planned_recovery_expired());
                    }
                    let reserved = match &state.prepared_move {
                        Some(prepared) => Some(prepared.reserved().ok_or_else(delta::delta_required)?),
                        None if pending.planned.is_some() => return Err(delta::delta_required()),
                        None => None,
                    };
                    let mut next = state.clone();
                    next.grants_closed = true;
                    let source_close = if pending.intent.loss_policy == LossPolicy::Lossless
                        && pending.standby_reserved
                        && (state.funding_authority.is_some() || state.custody_cell().zip(pending.intent.destination_cell)
                            .is_some_and(|(source, destination)| source != destination))
                    {
                        let destination = state.recovery_target.as_ref().and_then(|target| close_destination(pending.intent, target))
                            .ok_or_else(conflict)?;
                        SourceClose::Bound(destination)
                    } else {
                        SourceClose::None
                    };
                    next.recovery = Some(Pending {
                        source_close,
                        source_exclusion: reserved.map(|_| SourceExclusion).or(pending.source_exclusion),
                        ..pending
                    });
                    Ok(Some(next))
                },
                |next| {
                    let pending = next.pending(operation)?;
                    Ok(pending.planned.is_none().then_some((pending.intent, RecoveryPreparation::Freeze)))
                },
            )
            .await?;
        if state.recovery.is_some_and(|pending| pending.intent.operation == operation
            && pending.source_close.is_required() && pending.source_exclusion.is_none())
        {
            self.recovery_grant_windows.observe_closed(name, operation, self.clock.as_ref());
        }
        let state = self.record_recovery_grant_expiry(name, operation, state).await?;
        self.recovery_status_at(name, &state, operation)
    }

    pub(crate) async fn cancel_recovery(&self, name: &str, operation: Operation) -> Result<()> {
        self.access.require_operator()?;
        let result = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            let pending = state.pending(operation)?;
            if state.grants_closed || state.retirement.is_some() || pending.target.installation().is_some() {
                return Err(conflict());
            }
            if state.prepared_move.as_ref().is_some_and(PreparedMove::has_funding_pause) {
                return state.queue_funded_delta_resume(true);
            }
            Ok(Some(state.without_pending_recovery()))
        }).await;
        if result.is_err() {
            let (head, state) = self.read(name).await?;
            if state.is_some_and(|state| !state.history.is_empty()) && self.recovery_was_superseded(name, operation, head).await? {
                return Ok(());
            }
        }
        let state = result?;
        if state.prepared_move.as_ref().is_some_and(PreparedMove::funding_resume_pending) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/recovery-resume-pending",
                "The funded source is waiting to resume application admission"));
        }
        Ok(())
    }

    pub(crate) async fn record_recovery_installation(
        &self,
        name: &str,
        operation: Operation,
        installed: VerifiedSuccessor,
    ) -> Result<Status> {
        let installation = Installation {
            manifest_digest: installed.manifest_digest,
            source_cut: installed.source_cut,
            key_hold: installed.key_hold,
            hold: installed.hold,
            objects_sha256: installed.objects_sha256,
            durability: installed.durability,
            signed_authentication: installed.signed_authentication,
            source: installed.source,
        };
        if installation.source_cut.lsn == 0 || !installation.valid_authentication(None, installed.destination_cell.is_some()) {
            return Err(conflict());
        }
        let custody = installation_custody(installation.key_hold, installation.hold, installation.objects_sha256)
            .ok_or_else(conflict)?;
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            let published = state.publication_status(operation)?;
            let intent = if let Some(Status::Published { intent, .. }) = published {
                intent
            } else {
                state.pending(operation)?.intent
            };
            let successor = match published {
                Some(Status::Published { binding, .. }) => binding.incarnation,
                _ => self.selected_recovery_candidate(name, state, intent, installation.signed_authentication.anchor)?,
            };
            if installed.predecessor != operation.predecessor.incarnation
                || installed.successor != successor
                || installed.destination_cell != intent.destination_cell
                || installed.key_hold.is_some_and(|hold| {
                    hold.authority != self.identity
                        || Some(hold.authority_sha256) != self.connection_sha256
                        || hold.operation != operation.operation_id
                        || hold.generation.database != installed.successor
                })
                || installed.hold.is_some_and(|hold| hold.id != operation.operation_id)
                || installed.activation_scope != Some(rtdb_db::ActivationScope::for_cell(
                    self.identity, name, intent.destination_cell,
                )?)
            {
                return Err(conflict());
            }
            if let Some(Status::Published { installation: prior, .. }) = published {
                return same_installation(prior, installation);
            }
            if state.recovery_target.as_ref().is_some_and(|target| installation.durability != Some(target.durability)) {
                return Err(conflict());
            }
            if state.custody >= Custody::Journal && custody < state.custody {
                return Err(conflict());
            }
            let mut pending = state.pending(operation)?;
            if !state.keeps_lineage_floor(Lsn(installation.source_cut.lsn)) {
                return Err(below_lineage_floor());
            }
            if !state.keeps_application_floor(installation)
                || !installation.valid_authentication(state.signed_installation_anchor(), intent.destination_cell.is_some())
                || match pending.intent.loss_policy {
                    LossPolicy::Lossless => !installation.source.is_backup() || pending.target.seal() != Some(installation.signed_source()),
                    LossPolicy::AcceptUnknownTail => pending.target.seal().is_some(),
                }
            {
                return Err(conflict());
            }
            if let Some(prior) = pending.target.installation() {
                return same_installation(prior, installation);
            }
            pending.target = RecoveryTarget::Installed { seal: pending.target.seal(), installation };
            let mut next = state.clone();
            next.custody = next.custody.max(custody);
            next.recovery = Some(pending);
            Ok(Some(next))
        }).await?;
        self.recovery_status_at(name, &state, operation)
    }

    pub(in crate::multi) async fn seal_signed_source(
        &self,
        name: &str,
        operation: Operation,
        source: &rtdb_stream_journal::StreamJournal,
        predecessor: PredecessorStream,
    ) -> Result<Status> {
        self.advance_signed_source_seal(name, operation, source, predecessor, true).await?.ok_or_else(conflict)
    }

    pub(in crate::multi) async fn seal_signed_source_if_ready(
        &self, name: &str, operation: Operation, source: &StreamJournal, predecessor: PredecessorStream,
    ) -> Result<Option<Status>> {
        self.advance_signed_source_seal(name, operation, source, predecessor, false).await
    }

    pub(in crate::multi) async fn fence_funded_unknown_tail(
        &self, name: &str, operation: Operation, source: &StreamJournal, source_cell: Uuid,
    ) -> Result<()> {
        self.access.require_operator()?;
        self.require_independent_application(name, source.anchor())?;
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            if state.publication_status(operation)?.is_some() { return Ok(None); }
            let pending = state.pending(operation)?;
            if state.funding_authority.is_none() || pending.intent.loss_policy != LossPolicy::AcceptUnknownTail {
                return Ok(None);
            }
            if !state.grants_closed || state.custody_cell() != Some(source_cell)
                || !pending.standby_reserved || pending.target.installation().is_none()
                || state.selected_application(source.anchor())?.is_none()
                || state.funding_authority != Some(source.funding_authority())
            {
                return Err(conflict());
            }
            if pending.source_close.destination().is_some() { return Ok(None); }
            let destination = state.recovery_target.as_ref().and_then(|target| close_destination(pending.intent, target))
                .ok_or_else(conflict)?;
            let mut next = state.clone();
            next.recovery = Some(Pending { source_close: SourceClose::Bound(destination), ..pending });
            Ok(Some(next))
        }).await?;
        if state.publication_status(operation)?.is_some() { return Ok(()); }
        let pending = state.pending(operation)?;
        if state.funding_authority.is_none() || pending.intent.loss_policy != LossPolicy::AcceptUnknownTail {
            return Ok(());
        }

        let (head, record) = self.read_record(name).await?;
        let (state, record) = record.ok_or_else(unavailable)?;
        if state.publication_status(operation)?.is_some() { return Ok(()); }
        let pending = state.pending(operation)?;
        self.control_proof(name, self.control_stream(name)?, head, &record).await?;
        if pending.source_terminal.is_some() { return Ok(()); }
        let destination = pending.source_close.destination().ok_or_else(conflict)?;
        let selected = state.selected_application(source.anchor())?.ok_or_else(conflict)?;
        let floor = pending.target.installation().ok_or_else(conflict)?.signed_source();
        let fence = SourceFence::PermanentClose { expected: None, destination: Some(destination) };
        let fenced = self.fence_application_prefix(source, selected.stream, Some(floor), fence).await?;
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            if state.publication_status(operation)?.is_some() { return Ok(None); }
            let pending = state.pending(operation)?;
            if !state.grants_closed || pending.source_close.destination() != fenced.closed_for {
                return Err(conflict());
            }
            if let Some(recorded) = pending.source_terminal {
                return if recorded == fenced.cut { Ok(None) } else { Err(conflict()) };
            }
            let mut next = state.clone();
            next.recovery = Some(Pending { source_terminal: Some(fenced.cut), ..pending });
            Ok(Some(next))
        }).await.map(drop)
    }

    async fn advance_signed_source_seal(
        &self, name: &str, operation: Operation, source: &StreamJournal,
        predecessor: PredecessorStream, wait_for_exclusion: bool,
    ) -> Result<Option<Status>> {
        self.access.require_operator()?;
        let (mut head, record) = self.read_record(name).await?;
        let (mut state, mut record) = record.ok_or_else(unavailable)?;
        if let Some(status) = state.publication_status(operation)? {
            return Ok(Some(status));
        }
        let mut pending = state.pending(operation)?;
        let source_cell = match predecessor {
            PredecessorStream::Hosted(cell) => Some(cell),
            PredecessorStream::Standalone(_) => None,
        };
        if !state.grants_closed || pending.intent.loss_policy != LossPolicy::Lossless
            || state.custody_cell() != source_cell
            || pending.source_close.is_required() && !pending.standby_reserved
            || !self.control_anchor(name).ok_or_else(unavailable)?.independent_of(source.anchor())
        {
            return Err(conflict());
        }
        if state.funding_authority.is_some()
            && (pending.source_close.destination().is_none()
                || pending.target.seal().is_some() && pending.source_terminal.is_none())
        {
            return Err(terminal_fence_required());
        }
        let selected = state.selected_application(source.anchor())?;
        let stream = match predecessor {
            PredecessorStream::Hosted(_) => selected.ok_or_else(conflict)?.stream,
            PredecessorStream::Standalone(stream) => {
                if selected.is_some_and(|application| application.stream != stream) {
                    return Err(conflict());
                }
                stream
            }
        };
        if pending.source_close == SourceClose::Required {
            self.freeze_recovery(name, operation).await?;
            let (current_head, current_record) = self.read_record(name).await?;
            head = current_head;
            (state, record) = current_record.ok_or_else(unavailable)?;
            if let Some(status) = state.publication_status(operation)? {
                return Ok(Some(status));
            }
            pending = state.pending(operation)?;
            if !pending.source_close.is_pinned() { return Err(conflict()); }
        }
        if pending.target.seal().is_some() {
            return self.recovery_status_at(name, &state, operation).map(Some);
        }
        let state = if pending.source_close.is_required() {
            self.control_proof(name, self.control_stream(name)?, head, &record).await?;
            self.recovery_grant_windows.observe_closed(name, operation, self.clock.as_ref());
            state
        } else if wait_for_exclusion {
            self.record_recovery_grant_drain(name, operation, state).await?
        } else {
            let Some(drained) = self.observe_recovery_grant_drain(name, operation, state).await? else { return Ok(None); };
            drained
        };
        if let Some(status) = state.publication_status(operation)? { return Ok(Some(status)); }
        if state.pending(operation)?.target.seal().is_some() {
            return self.recovery_status_at(name, &state, operation).map(Some);
        }
        let floor = state.floor.as_ref().map(|floor| floor.source);
        let started = Instant::now();
        let fence = if pending.source_close.is_pinned() {
            SourceFence::PermanentClose {
                expected: state.prepared_move.as_ref().and_then(PreparedMove::reserved),
                destination: pending.source_close.destination(),
            }
        } else {
            SourceFence::SettledPrefix
        };
        let fenced = self.fence_application_prefix(source, stream, floor, fence).await;
        tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
            phase = "fence_application_prefix", elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            succeeded = fenced.is_ok(), "recovery phase");
        let fenced = fenced?;
        if selected.is_some_and(|application| fenced.cut.through < application.minimum_head) {
            return Err(below_lineage_floor());
        }
        let started = Instant::now();
        let sealed = self.record_source_seal(name, operation, source_cell, fenced).await;
        tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
            phase = "record_source_seal", elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            succeeded = sealed.is_ok(), "recovery phase");
        sealed.map(Some)
    }

    pub(super) async fn settle_retiring_application(
        &self, source: &StreamJournal, floor: SignedApplicationCut,
    ) -> Result<SignedApplicationCut> {
        clock::wait_out(self.clock.as_ref(), clock::DRAIN_WINDOW).await?;
        Ok(self.fence_application_prefix(source, floor.stream, Some(floor), SourceFence::SettledPrefix).await?.cut)
    }

    pub(super) async fn close_application_stream(
        &self, source: &StreamJournal, floor: SignedApplicationCut,
    ) -> Result<SignedApplicationCut> {
        Ok(self.fence_application_prefix(source, floor.stream, Some(floor),
            SourceFence::PermanentClose { expected: None, destination: None }).await?.cut)
    }

    pub(super) async fn close_retiring_application(
        &self, source: &StreamJournal, cut: SignedApplicationCut,
    ) -> Result<()> {
        let prefix = match source.retained_prefix(cut.stream).await {
            Ok(prefix) => prefix,
            Err(rtdb_stream_journal::JournalError::Deleted) => return Ok(()),
            Err(rtdb_stream_journal::JournalError::Unavailable) => source.historical_read_cut(cut.stream)
                .await.map_err(super::journal_error)?.prefix,
            Err(error) => return Err(super::journal_error(error)),
        };
        if prefix.head != cut.through {
            return Err(conflict());
        }
        let fence = SourceFence::PermanentClose { expected: Some((cut, prefix.floor)), destination: None };
        self.fence_application_prefix(source, cut.stream, Some(cut), fence).await.map(drop)
    }

    async fn fence_application_prefix(
        &self, source: &rtdb_stream_journal::StreamJournal, stream: StreamId,
        floor: Option<SignedApplicationCut>,
        fence: SourceFence,
    ) -> Result<FencedApplicationCut> {
        let application = rtdb_lineage::ApplicationStream { stream, anchor: source.anchor() };
        if let Some(floor) = floor {
            let prefix = match source.cut(stream, floor.through).await {
                Ok(prefix) => prefix,
                Err(rtdb_stream_journal::JournalError::Conflict { head }) if head < floor.through => {
                    return Err(below_lineage_floor());
                }
                Err(error) => return Err(super::journal_error(error)),
            };
            if SignedApplicationCut::verify(&prefix, application)? != floor {
                return Err(conflict());
            }
        }
        if let SourceFence::PermanentClose { expected, destination } = fence {
            if let Some((cut, _)) = expected {
                let expected_prefix = source.cut(stream, cut.through).await.map_err(super::journal_error)?;
                if SignedApplicationCut::verify(&expected_prefix, application)? != cut {
                    return Err(conflict());
                }
            }
            let at = expected.map(|(cut, floor)| (cut.through, floor));
            let closed = match (at, destination) {
                (at, Some(destination)) => source.close_for(stream, at, destination).await,
                (Some((head, floor)), None) => source.close_at(stream, head, floor).await,
                (None, None) => source.close(stream).await,
            }.map_err(super::journal_error)?;
            let cut = SignedApplicationCut::verify(&closed, application)?;
            if floor.is_some_and(|floor| cut.through < floor.through)
                || expected.is_some_and(|(expected, _)| expected != cut)
            {
                return Err(conflict());
            }
            return Ok(FencedApplicationCut { cut, closed_for: destination });
        }
        let head = source.settle(stream).await.map_err(super::journal_error)?;
        if floor.is_some_and(|floor| head < floor.through) {
            return Err(below_lineage_floor());
        }
        let certified = source.cut(stream, head).await.map_err(super::journal_error)?;
        let cut = SignedApplicationCut::verify(&certified, application)?;
        if cut.through != head {
            return Err(conflict());
        }
        Ok(FencedApplicationCut { cut, closed_for: None })
    }

    async fn record_source_seal(&self, name: &str, operation: Operation, source_cell: Option<Uuid>, fenced: FencedApplicationCut) -> Result<Status> {
        let sealed = fenced.cut;
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            if let Some(Status::Published { installation, .. }) = state.publication_status(operation)? {
                return if installation.signed_source() == sealed { Ok(None) } else { Err(conflict()) };
            }
            let mut pending = state.pending(operation)?;
            if !state.grants_closed || pending.intent.loss_policy != LossPolicy::Lossless
                || state.custody_cell() != source_cell || pending.source_close.destination() != fenced.closed_for
            {
                return Err(conflict());
            }
            if state.prepared_move.as_ref().is_some_and(|prepared| prepared.reserved().map(|(cut, _)| cut) != Some(sealed)) {
                return Err(conflict());
            }
            if pending.target.seal().is_some() {
                return if pending.target.seal() == Some(sealed) { Ok(None) } else { Err(conflict()) };
            }
            pending.target = RecoveryTarget::Sealed(sealed);
            if state.funding_authority.is_some() {
                if fenced.closed_for.is_none() {
                    return Err(terminal_fence_required());
                }
                pending.source_terminal = Some(sealed);
            }
            let mut next = state.clone();
            next.recovery = Some(pending);
            Ok(Some(next))
        }).await?;
        self.recovery_status_at(name, &state, operation)
    }

    fn prepare_publication(&self, name: &str, operation: Operation, frozen: &State) -> Result<PreparedPublication> {
        let pending = frozen.pending(operation)?;
        if !frozen.grants_closed || frozen.hosted.as_ref().is_some_and(|hosted| hosted.reservation.is_some()) && !pending.standby_reserved {
            return Err(conflict());
        }
        if frozen.funding_authority.is_some() && pending.source_terminal.is_none() {
            return Err(terminal_fence_required());
        }
        let installation = pending.target.installation().ok_or_else(|| {
            Anomaly::incorrect(
                "rtdb/activation-installation-required",
                "Recovery requires a verified installation recorded by the authority",
            )
        })?;
        if !installation.valid_authentication(frozen.signed_installation_anchor(), pending.intent.destination_cell.is_some()) {
            return Err(conflict());
        }
        if !frozen.keeps_application_floor(installation) {
            return Err(below_lineage_floor());
        }
        let ranked_closure = frozen.require_ranked_closure()?;
        let successor = self.selected_recovery_candidate(name, frozen, pending.intent, installation.signed_authentication.anchor)?;
        let successor_binding = Binding {
            incarnation: successor,
            revision: operation.predecessor.revision.checked_add(1).ok_or_else(conflict)?,
        };
        let signed_segment = SignedLineageSegment {
            authority: self.identity,
            database: name.to_owned(),
            predecessor: operation.predecessor,
            successor: successor_binding,
            source: installation.signed_source(),
            previous: frozen.publication.as_ref().map(|prior| prior.signed_segment.digest()),
        };
        if !signed_segment.valid() { return Err(conflict()); }
        let publication = Publication {
            operation: operation.operation_id,
            predecessor: operation.predecessor,
            manifest_digest: installation.manifest_digest,
            destination_cell: pending.intent.destination_cell,
            recovery: Completed {
                ranked_closure,
                loss_policy: pending.intent.loss_policy,
                source_cut: installation.source_cut,
                sealed_segment_end: pending.target.seal().map(|cut| cut.through),
                source_terminal: pending.source_terminal,
                key_hold: installation.key_hold,
                hold: installation.hold,
                objects_sha256: installation.objects_sha256,
                durability: installation.durability,
                signed_anchor: installation.signed_authentication.anchor,
                source: installation.source,
            },
            signed_segment,
        };
        Ok(PreparedPublication { pending, publication })
    }

    pub(crate) async fn publish_recovery(&self, name: &str, operation: Operation) -> Result<Status> {
        self.advance_recovery_publication(name, operation, true).await?.ok_or_else(conflict)
    }

    pub(in crate::multi) async fn publish_recovery_if_ready(&self, name: &str, operation: Operation) -> Result<Option<Status>> {
        self.advance_recovery_publication(name, operation, false).await
    }

    async fn advance_recovery_publication(&self, name: &str, operation: Operation, wait: bool) -> Result<Option<Status>> {
        self.access.require_operator()?;
        let (head, frozen) = self.read_record(name).await?;
        let (mut frozen, bytes) = frozen.ok_or_else(unavailable)?;
        if let Some(status) = frozen.publication_status(operation)? { return Ok(Some(status)); }
        if frozen.binding.revision > operation.predecessor.revision {
            return self.recovery_status(name, operation).await.map(Some);
        }
        let mut prepared = self.prepare_publication(name, operation, &frozen)?;
        if prepared.pending.has_bound_source_cut() {
            self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        }
        if frozen.funding_authority.is_some() {
            let Some(drained) = self.drain_terminal_source_reads(name, operation, frozen, wait).await? else { return Ok(None); };
            if let Some(status) = drained.publication_status(operation)? { return Ok(Some(status)); }
            frozen = drained;
            prepared = self.prepare_publication(name, operation, &frozen)?;
        }
        let drained = if wait {
            self.record_recovery_grant_drain(name, operation, frozen).await?
        } else {
            let Some(drained) = self.observe_recovery_grant_drain(name, operation, frozen).await? else { return Ok(None); };
            drained
        };
        if let Some(status) = drained.publication_status(operation)? { return Ok(Some(status)); }
        let excluded = prepared.with_exclusion(operation, &drained)?;
        tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
            "Hosted recovery publication started");
        let state = self
            .change(name, |state| excluded.decide(self, state.ok_or_else(unavailable)?))
            .await?;
        self.recovery_status_at(name, &state, operation).map(Some)
    }

    fn candidate(&self, name: &str, intent: Intent) -> Result<Uuid> {
        self.successor_incarnation_in_cell(
            name,
            intent.operation.predecessor,
            intent.operation.operation_id,
            intent.destination_cell,
        )
    }

    fn selected_recovery_candidate(
        &self, name: &str, state: &State, intent: Intent, anchor: SignedInstallationAnchor,
    ) -> Result<Uuid> {
        if state.hosted.is_none() { return self.candidate(name, intent); }
        let selected = state.recovery_target.as_ref().ok_or_else(conflict)?;
        if !selected.stream.matches(anchor.journal, anchor.stream) { return Err(conflict()); }
        Ok(selected.incarnation())
    }
}

struct PreparedPublication {
    pending: Pending,
    publication: Publication,
}

impl PreparedPublication {
    fn with_exclusion(self, operation: Operation, state: &State) -> Result<PublishableRecovery> {
        let drained = state.pending(operation)?;
        if !state.grants_closed || drained != (Pending {
            source_exclusion: Some(SourceExclusion), grant_expiry: drained.grant_expiry, ..self.pending
        }) {
            return Err(conflict());
        }
        Ok(PublishableRecovery { pending: drained, publication: self.publication })
    }
}

struct PublishableRecovery {
    pending: Pending,
    publication: Publication,
}

impl PublishableRecovery {
    fn decide(&self, authority: &ActivationAuthority, state: &State) -> Result<Option<State>> {
        let successor = self.publication.signed_segment.successor.incarnation;
        if state.already_published(&self.publication, successor)? { return Ok(None); }
        let pending = state.pending(self.pending.intent.operation)?;
        if !state.grants_closed || pending != self.pending
            || state.require_ranked_closure()? != self.publication.recovery.ranked_closure
            || state.funding_authority.is_some() && pending.source_read_drain != Some(SourceReadDrain::Drained)
        {
            return Err(conflict());
        }
        if !state.keeps_application_floor(pending.target.installation().ok_or_else(corrupt)?) {
            return Err(below_lineage_floor());
        }
        authority.install_binding(state, &self.publication, successor).map(Some)
    }
}

pub(super) fn recovery_intent_update(
    state: &State, intent: Intent, supersedes: Option<Uuid>,
) -> Result<Option<State>> {
    let operation = intent.operation;
    if let Some(Status::Published { intent: published, .. }) = state.publication_status(operation)? {
        if published != intent {
            return Err(conflict());
        }
        return Ok(None);
    }
    state.require(operation.predecessor)?;
    if state.retirement.is_some() || state.prepared_wake.is_some()
        || state.alias_archive.is_some_and(|alias| alias.published.is_none())
        || matches!(state.placement, Some(super::placement::Placement::Draining { .. }))
    {
        return Err(conflict());
    }
    if state.hosted.is_some() && intent.destination_cell.is_none() { return Err(conflict()); }
    let mut next = state.clone();
    let mut seal = None;
    let mut source_close = SourceClose::None;
    if let Some(pending) = state.recovery {
        if pending.intent == intent {
            return Ok(None);
        }
        if !state.grants_closed && state.prepared_move.as_ref().is_some_and(PreparedMove::admission_paused)
            || supersedes != Some(pending.intent.operation.operation_id)
            || operation.operation_id == pending.intent.operation.operation_id
            || pending.source_close.is_pinned()
            || ((pending.target.seal().is_some() || pending.source_close.is_required()) && intent.loss_policy != LossPolicy::Lossless)
        {
            return Err(conflict());
        }
        if intent.loss_policy == LossPolicy::Lossless {
            seal = pending.target.seal();
            source_close = pending.source_close;
        }
    } else if supersedes.is_some() {
        return Err(conflict());
    }
    if let Some(super::placement::Placement::Parked { cut, .. }) = state.placement {
        next.floor.as_mut().ok_or_else(corrupt)?.source = cut;
        next.grants_closed = true;
        next.placement = None;
        next.source_grant_drain = None;
        next.regional_seal_epoch = None;
        if intent.loss_policy == LossPolicy::Lossless { seal = Some(cut); }
    }
    next.custody = next.custody.max(Custody::Intent);
    next.recovery = Some(Pending { intent, planned: None, target: RecoveryTarget::new(seal, None), source_exclusion: None, grant_expiry: None,
        source_close, source_terminal: None, source_read_drain: None, standby_reserved: false });
    next.recovery_grant_drain = None;
    next.recovery_target = None;
    next.prepared_move = None;
    Ok(Some(next))
}

pub(super) fn planned_recovery_update(state: &State, intent: Intent, planned: PlannedRecovery) -> Result<Option<State>> {
    if state.grants_closed || state.recovery.is_some() || state.placement_is_unassigned() || state.ranked.is_some()
        || intent.loss_policy != LossPolicy::Lossless
        || state.floor.is_none()
        || state.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref()).is_none()
        || state.serving_cell() == intent.destination_cell
        || state.custody_cell().zip(intent.destination_cell).is_none_or(|(source, target)| source == target)
    {
        return Err(conflict());
    }
    let mut next = recovery_intent_update(state, intent, None)?.ok_or_else(conflict)?;
    next.recovery.as_mut().ok_or_else(corrupt)?.planned = Some(planned);
    Ok(Some(next))
}

fn planned_recovery_expired() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/recovery-plan-expired", "The planned move expired before freeze")
}

fn below_lineage_floor() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/lineage-floor",
        "The recovery cut ends before the lineage floor already published for this incarnation. Restore a backup through the floor.",
    )
}

fn terminal_fence_required() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/recovery-terminal-fence-required",
        "The funded predecessor must permanently close before the successor takes its name")
}

fn preserves_source_cut(terminal: SignedApplicationCut, restored: SignedApplicationCut) -> bool {
    terminal.valid() && terminal.stream == restored.stream && terminal.journal == restored.journal
        && (terminal.through > restored.through || terminal.through == restored.through && terminal.root == restored.root)
}

fn same_installation(prior: Installation, supplied: Installation) -> Result<Option<State>> {
    if prior == supplied {
        Ok(None)
    } else {
        Err(conflict())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{HostedDurability, ServingApplication, recovery_work::{HostedRecoveryCursor, RecoveryRoute}};
    use super::super::testing::{self, Control};
    use super::*;
    use bytes::Bytes;
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn funded_unknown_tail_recovery_requires_a_terminal_predecessor_before_reusing_its_name() {
        assert_funded_recovery_requires_terminal_close(LossPolicy::AcceptUnknownTail).await;
    }

    #[tokio::test]
    async fn funded_lossless_recovery_preserves_bases_through_the_terminal_cut() {
        assert_funded_recovery_requires_terminal_close(LossPolicy::Lossless).await;
    }

    async fn assert_funded_recovery_requires_terminal_close(loss_policy: LossPolicy) {
        use super::super::{FundedCandidate, FundedPlacement, FundingPlan, HostedPreparation, HostedReservation};
        use rtdb_stream_journal::{GrantChange, GrantOutcome, Journal as _, testing::{Cluster, Options}};
        use std::num::NonZeroU64;

        const NAME: &str = "funded-recovery";
        const APP: &str = "urn:logkeeper:client:funded-recovery-writer";
        const ADMIN: &str = "urn:logkeeper:client:funded-recovery-authority";
        let control = Control::start().await;
        let identity = Uuid::new_v4();
        let fingerprint = [12; 32];
        let source_cell = Uuid::new_v4();
        let destination_cell = Some(Uuid::new_v4());
        let mut source = testing::connected(testing::fast(control.authority(identity).await), fingerprint);
        let mut destination = testing::connected(testing::fast(control.authority_as(testing::PEER, identity).await), fingerprint);
        Arc::get_mut(&mut source).unwrap().serving_cell = Some(source_cell);
        Arc::get_mut(&mut destination).unwrap().serving_cell = destination_cell;
        let keepers = Cluster::in_memory(Options::new([APP, ADMIN])).await.unwrap();
        let worker = StreamJournal::for_cluster(&keepers, APP).unwrap();
        let standby = worker.new_proposer().unwrap();
        let administrator = StreamJournal::for_cluster(&keepers, ADMIN).unwrap();
        let target_keepers = Cluster::in_memory(Options::new([APP])).await.unwrap();
        let target_journal = StreamJournal::for_cluster(&target_keepers, APP).unwrap();
        let reservation = HostedReservation { installation: Uuid::new_v4(), org: "funded".into(), attempt: NonZeroU64::MIN };
        let media = HostedDurability::fixture(worker.anchor());
        let HostedPreparation::NeedsCommissioning(genesis) =
            source.prepare_reserved_hosted_application(NAME, &worker, media, reservation.clone()).await.unwrap()
        else { panic!("expected application genesis"); };
        let stream = worker.create(genesis).await.unwrap();
        let predecessor = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
        let cut = worker.stabilize_writer_grant(stream).await.unwrap();
        let acquire = GrantChange::Acquire { elapsed: 0, expires: 100, handoff: None };
        assert!(matches!(worker.change_writer_grant(&cut, 1, acquire).await, Ok(GrantOutcome::Applied(_))));
        worker.append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"restored")]).await.unwrap();
        source.commission_bound_application(NAME, predecessor, &worker).await.unwrap();
        let application = rtdb_lineage::ApplicationStream { stream, anchor: worker.anchor() };
        let archived_cut = SignedApplicationCut::verify(&worker.cut(stream, Lsn(1)).await.unwrap(), application).unwrap();
        let admin_identity = administrator.funding_authority();
        let candidate = |journal: &StreamJournal, zone| FundedCandidate {
            member: Uuid::new_v4(), residence: Uuid::new_v4(), proposer: journal.grant_actor(),
            principal: journal.funding_authority(), zone_sha256: FundedCandidate::zone_binding(zone),
        };
        let funding = FundedPlacement {
            installation: reservation.installation, slot_generation: NonZeroU64::MIN, route_revision: NonZeroU64::MIN,
            directory_epoch: NonZeroU64::MIN, serving_epoch: 0,
            primary: candidate(&worker, "zone-a"), standby: candidate(&standby, "zone-b"),
            memory_bytes: NonZeroU64::new(32 << 20).unwrap(), cpu_millis_per_second: NonZeroU64::new(1000).unwrap(),
            replay_bytes: NonZeroU64::new(1 << 20).unwrap(),
        };
        let roster = funding.roster(identity, NAME, predecessor, stream, admin_identity).unwrap();
        let plan = FundingPlan { placement: funding, administrator: admin_identity };
        source.plan_funded_placement(NAME, predecessor, &worker, plan).await.unwrap();
        source.plan_funded_placement(NAME, predecessor, &worker, plan).await.unwrap();
        let stale = FundedPlacement { route_revision: NonZeroU64::new(2).unwrap(), ..funding };
        assert!(source.plan_funded_placement(NAME, predecessor, &worker, FundingPlan { placement: stale, ..plan }).await.is_err());
        let reader = control.reader(identity).await;
        assert_eq!(reader.planned_funding(NAME, predecessor).await.unwrap(), Some(plan));
        assert!(source.commission_funded_placement(NAME, predecessor, &worker, admin_identity, funding).await.is_err());
        let cut = worker.ordered_writer_cut(stream).await.unwrap();
        assert!(matches!(worker.change_writer_grant(&cut, 2, GrantChange::SetRoster(roster)).await, Ok(GrantOutcome::Applied(_))));
        assert!(source.commission_funded_placement(NAME, predecessor, &worker, admin_identity, stale).await.is_err());
        let unseparated = FundedPlacement { standby: FundedCandidate { principal: admin_identity, ..funding.standby }, ..funding };
        assert!(source.commission_funded_placement(NAME, predecessor, &worker, admin_identity, unseparated).await.is_err());
        source.commission_funded_placement(NAME, predecessor, &worker, admin_identity, funding).await.unwrap();
        assert_eq!(reader.planned_funding(NAME, predecessor).await.unwrap(), None);
        let commissioned = source.serving_application(NAME, worker.anchor()).await.unwrap().unwrap();
        assert_eq!(commissioned.funding_authority, Some(admin_identity));
        assert_eq!(commissioned.funded_placement, Some(funding));
        worker.append(stream, Epoch(1), Lsn(2), vec![Bytes::from_static(b"later")]).await.unwrap();

        let operation = Operation { predecessor, operation_id: Uuid::new_v4() };
        let intent = Intent { operation, destination_cell, loss_policy };
        source.begin_recovery(NAME, intent, None).await.unwrap();
        if loss_policy == LossPolicy::AcceptUnknownTail {
            source.freeze_recovery(NAME, operation).await.unwrap();
        }
        let target_media = HostedDurability::new(target_journal.anchor(), Uuid::from_u128(2), [2; 32]).unwrap();
        let placement = destination.prepare_hosted_recovery_placement(
            NAME, reservation.installation, &reservation.org, operation, &target_journal, target_media,
        ).await.unwrap();
        destination.record_hosted_standby(NAME, operation, &placement, target_media).await.unwrap();
        let restarted = testing::connected(testing::fast(control.authority(identity).await), fingerprint);
        let restore_cut = if loss_policy == LossPolicy::Lossless {
            source.freeze_recovery(NAME, operation).await.unwrap();
            let predecessor_stream = PredecessorStream::Hosted(source_cell);
            assert!(restarted.seal_signed_source(NAME, operation, &worker, predecessor_stream).await.is_err());
            let Status::Pending { sealed_source: Some(sealed), source_terminal: Some(terminal), .. } =
                restarted.seal_signed_source(NAME, operation, &administrator, predecessor_stream).await.unwrap()
            else { panic!("expected terminal lossless closure"); };
            assert_eq!(terminal, sealed);
            assert_eq!(sealed.through, Lsn(2));
            sealed
        } else {
            archived_cut
        };
        let selected = destination.prepare_hosted_destination(NAME, operation, &target_journal, target_media).await.unwrap().stream;
        let candidate = selected.incarnation();
        let target_stream = target_journal.create(selected.genesis).await.unwrap();
        let mut installed = testing::installed(&source, NAME, predecessor, candidate, restore_cut.through.0);
        installed.destination_cell = destination_cell;
        installed.activation_scope = Some(rtdb_db::ActivationScope::for_cell(identity, NAME, destination_cell).unwrap());
        installed.signed_authentication = SignedAuthentication {
            source: restore_cut,
            anchor: SignedInstallationAnchor { journal: target_journal.anchor().journal().0, stream: target_stream, position: Lsn(1) },
        };
        installed.key_hold = Some(rtdb_crypt::RecoveryKeyHold {
            authority: identity, authority_sha256: fingerprint, operation: operation.operation_id,
            generation: rtdb_crypt::Generation { database: candidate, number: 1 }, installation_sha256: [5; 32],
        });
        installed.hold = Some(HoldRef {
            id: operation.operation_id,
            checkpoint: rtdb_db::CheckpointRef { at: Lsn(1), through: Lsn(0), record_sha256: [4; 32] },
        });
        installed.objects_sha256 = Some([6; 32]);
        installed.durability = Some(target_media);
        source.record_recovery_installation(NAME, operation, installed).await.unwrap();
        restarted.wait_recovery_grants_drained(NAME, operation).await.unwrap();
        if loss_policy == LossPolicy::AcceptUnknownTail {
            assert_eq!(source.publish_recovery(NAME, operation).await.unwrap_err().code, "rtdb/recovery-terminal-fence-required");
            assert!(source.fence_funded_unknown_tail(NAME, operation, &worker, source_cell).await.is_err());
            assert_eq!(source.binding(NAME).await.unwrap(), predecessor);
            restarted.fence_funded_unknown_tail(NAME, operation, &administrator, source_cell).await.unwrap();
            restarted.fence_funded_unknown_tail(NAME, operation, &administrator, source_cell).await.unwrap();
            assert!(matches!(restarted.recovery_status(NAME, operation).await.unwrap(),
                Status::Pending { sealed_source: None, source_terminal: Some(cut), .. } if cut.through == Lsn(2)));
            assert!(matches!(restarted.recovery_status_for_predecessor(NAME, predecessor).await.unwrap(),
                Status::Pending { source_terminal: Some(cut), .. } if cut.through == Lsn(2)));
        }
        assert!(worker.append(stream, Epoch(1), Lsn(3), vec![Bytes::from_static(b"refused")]).await.is_err());
        let elapsed = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let with_elapsed = |mut authority: Arc<ActivationAuthority>| {
            let authority_mut = Arc::get_mut(&mut authority).unwrap();
            let elapsed = elapsed.clone();
            authority_mut.clock = Arc::new(move || Some(Duration::from_secs(elapsed.load(std::sync::atomic::Ordering::SeqCst))));
            authority_mut.record_grant_expiry = false;
            authority
        };
        let fixed = with_elapsed(testing::connected(control.authority(identity).await, fingerprint));
        assert!(fixed.publish_recovery_if_ready(NAME, operation).await.unwrap().is_none());
        assert_eq!(fixed.binding(NAME).await.unwrap(), predecessor);
        drop(fixed);
        let restarted = with_elapsed(testing::connected(control.authority(identity).await, fingerprint));
        assert!(restarted.publish_recovery_if_ready(NAME, operation).await.unwrap().is_none());
        elapsed.store(6, std::sync::atomic::Ordering::SeqCst);
        let Some(Status::Published { binding, .. }) = restarted.publish_recovery_if_ready(NAME, operation).await.unwrap() else {
            panic!("expected a published recovery");
        };
        assert_eq!(binding.incarnation, candidate);
        let history_origin = if loss_policy == LossPolicy::Lossless { predecessor } else { binding };
        assert_eq!(restarted.history_id(NAME, binding).await.unwrap().uuid(), history_origin.incarnation);
        let old_basis = rtdb_types::rtdb_v1::Basis::new(*predecessor.incarnation.as_bytes(), 1);
        let translated = restarted.translate_read_floor(NAME, binding, old_basis).await;
        if loss_policy == LossPolicy::AcceptUnknownTail {
            assert_eq!(translated.unwrap_err().code, "rtdb/basis-history-replaced");
        } else {
            assert_eq!(translated.unwrap(), rtdb_types::rtdb_v1::Basis::new(*binding.incarnation.as_bytes(), 1));
        }
    }

    #[tokio::test]
    async fn a_managed_source_can_settle_and_close_an_accepted_tail() {
        use rtdb_stream_journal::{GrantChange, GrantOutcome, Journal as _, testing::{Cluster, Options, genesis}};

        const WRITER: &str = "urn:logkeeper:client:recovery-managed-writer";
        const RECOVERY: &str = "urn:logkeeper:client:recovery-managed-closer";
        let control = Control::start().await;
        let authority = control.authority(Uuid::new_v4()).await;
        let keepers = Cluster::in_memory(Options::new([WRITER, RECOVERY])).await.unwrap();
        let writer = keepers.journal(WRITER).unwrap();
        let observer = StreamJournal::for_cluster(&keepers, RECOVERY).unwrap();
        let stream = writer.create(genesis(&keepers, 19)).await.unwrap();
        let cut = writer.stabilize(stream).await.unwrap();
        let epoch = Epoch(1);
        let acquire = GrantChange::Acquire { elapsed: 0, expires: 100, handoff: None };
        assert!(matches!(writer.change_grant(&cut, 1, acquire).await, Ok(GrantOutcome::Applied(_))));
        writer.append(stream, epoch, Lsn(1), vec![Bytes::from_static(b"published")]).await.unwrap();
        let application = rtdb_lineage::ApplicationStream { stream, anchor: observer.anchor() };
        let before = SignedApplicationCut::verify(&observer.cut(stream, Lsn(1)).await.unwrap(), application).unwrap();
        let settled = authority.fence_application_prefix(&observer, stream, Some(before), SourceFence::SettledPrefix).await.unwrap();
        assert_eq!(settled.cut, before);
        assert_eq!(observer.verified_writer_grant(stream).await.unwrap().unwrap().generation, epoch);
        writer.resume_grant(stream, epoch).await.unwrap();

        let governing = writer.ensemble(stream).await.unwrap();
        for keeper in governing {
            keepers.hold_publication(WRITER, keeper, stream, Lsn(1));
        }
        let pending = tokio::spawn(async move {
            writer.append(stream, epoch, Lsn(2), vec![Bytes::from_static(b"accepted")]).await
        });
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let mut accepted = 0;
                for keeper in governing {
                    if keepers.keeper_frontiers(keeper, stream).await.is_ok_and(|frontiers| frontiers == (Lsn(2), Lsn(1))) {
                        accepted += 1;
                    }
                }
                if accepted >= 2 { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        let destination = [7; 32];
        let sealed = authority.fence_application_prefix(&observer, stream, Some(before),
            SourceFence::PermanentClose { expected: None, destination: Some(destination) }).await.unwrap();
        assert_eq!(sealed.cut.through, Lsn(2));
        assert_eq!(sealed.closed_for, Some(destination));
        assert_eq!(observer.verified_writer_grant(stream).await.unwrap().unwrap().holder, None);
        pending.abort();
    }

    #[test]
    fn pending_recovery_seals_at_its_signed_cuts_end() {
        let predecessor = Binding { incarnation: Uuid::from_u128(2), revision: 1 };
        let intent = Intent {
            operation: Operation { predecessor, operation_id: Uuid::from_u128(3) },
            destination_cell: None,
            loss_policy: LossPolicy::Lossless,
        };
        let source = testing::signed_authentication(predecessor.incarnation, Uuid::from_u128(4), 3).source;
        let recorded = serde_json::json!({
            "intent": intent,
            "installation": null,
            "sealed_segment_end": 3,
            "sealed_source": source,
            "source_close_required": false,
        });
        let pending: Pending = serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(pending.target.seal(), Some(source));
        assert_eq!(serde_json::to_value(pending).unwrap(), recorded);

        let mut unsealed = recorded.clone();
        unsealed["sealed_segment_end"] = serde_json::Value::Null;
        unsealed.as_object_mut().unwrap().remove("sealed_source");
        assert_eq!(serde_json::from_value::<Pending>(unsealed).unwrap().target.seal(), None);

        for end in [serde_json::Value::Null, serde_json::json!(4)] {
            let mut misplaced = recorded.clone();
            misplaced["sealed_segment_end"] = end;
            assert!(serde_json::from_value::<Pending>(misplaced).is_err());
        }
        let mut retired = recorded;
        retired.as_object_mut().unwrap().insert("sealed_head".into(), serde_json::Value::Null);
        assert!(serde_json::from_value::<Pending>(retired).is_err());
    }

    #[test]
    fn a_pinned_source_close_serializes_its_destination_requirement() {
        let intent = Intent {
            operation: Operation {
                predecessor: Binding { incarnation: Uuid::from_u128(2), revision: 1 },
                operation_id: Uuid::from_u128(3),
            },
            destination_cell: Some(Uuid::from_u128(4)),
            loss_policy: LossPolicy::Lossless,
        };
        let mut recorded = serde_json::json!({
            "intent": intent,
            "installation": null,
            "sealed_segment_end": null,
            "source_close_required": true,
        });
        let pending: Pending = serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(pending.source_close, SourceClose::Required);
        assert_eq!(serde_json::to_value(pending).unwrap(), recorded);

        recorded["source_close_pinned"] = true.into();
        assert!(serde_json::from_value::<Pending>(recorded.clone()).is_err());
        recorded["standby_reserved"] = true.into();
        let pinned: Pending = serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(pinned.source_close, SourceClose::Pinned);
        assert_eq!(serde_json::to_value(pinned).unwrap(), recorded);

        let destination = [5u8; 32];
        recorded["source_close_destination"] = serde_json::to_value(destination).unwrap();
        let bound: Pending = serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(bound.source_close, SourceClose::Bound(destination));
        assert_eq!(serde_json::to_value(bound).unwrap(), recorded);
    }

    #[tokio::test]
    async fn recovery_grant_expiry_survives_the_operator_restart() {
        const NAME: &str = "expiry";
        let control = Control::timed().await;
        let identity = Uuid::new_v4();
        let mut authority = control.authority(identity).await;
        Arc::get_mut(&mut authority).unwrap().record_grant_expiry = false;
        let predecessor = authority.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
        let operation = Operation { predecessor, operation_id: Uuid::new_v4() };
        let intent = Intent { operation, destination_cell: None, loss_policy: LossPolicy::AcceptUnknownTail };
        authority.begin_recovery(NAME, intent, None).await.unwrap();
        authority.freeze_recovery(NAME, operation).await.unwrap();
        let (_, frozen) = authority.read(NAME).await.unwrap();
        assert!(frozen.unwrap().pending(operation).unwrap().grant_expiry.is_none());
        Arc::get_mut(&mut authority).unwrap().record_grant_expiry = true;
        authority.freeze_recovery(NAME, operation).await.unwrap();
        drop(authority);

        let restarted = control.authority(identity).await;
        let (_, frozen) = restarted.read(NAME).await.unwrap();
        let frozen = frozen.unwrap();
        let expiry = frozen.pending(operation).unwrap().grant_expiry;
        assert!(expiry.is_some());
        assert!(tokio::time::timeout(Duration::from_secs(1), restarted.observe_recovery_grant_drain(NAME, operation, frozen.clone()))
            .await.unwrap().unwrap().is_none());
        assert!(tokio::time::timeout(Duration::from_millis(100), restarted.wait_for_grant_expiry(NAME, None, expiry)).await.is_err());
        control.shift_clock(6_000_000);
        assert_eq!(tokio::time::timeout(Duration::from_secs(2), restarted.wait_for_grant_expiry(NAME, None, expiry))
            .await.unwrap().unwrap(), "quorum_clock");
        assert!(restarted.observe_recovery_grant_drain(NAME, operation, frozen).await.unwrap().is_some());
        assert!(restarted.read(NAME).await.unwrap().1.unwrap().pending(operation).unwrap().source_exclusion.is_some());
    }

    #[tokio::test]
    async fn hosted_regional_admission_preserves_the_original_identity_across_cells() {
        hosted_regional_recovery_case(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pool_custody_resumes_for_the_original_incarnation_without_a_cell() {
        hosted_regional_recovery_case(true).await;
    }

    async fn hosted_regional_recovery_case(pool_custody: bool) {
        use std::{num::NonZeroU64, sync::atomic::{AtomicU64, Ordering}};
        use rtdb_stream_journal::{Journal as _, JournalError, StreamJournal, testing::{Cluster, Options}};
        use super::super::{HostedActiveBinding, HostedParkOrder, HostedPredecessorHandoff, HostedPredecessorPlacement,
            HostedPreparation, HostedRecoveryPlacement, HostedReservation, HostedWakeOrder, PredecessorDisposalPlan};

        const NAME: &str = "regional";
        const ORG: &str = "shop";
        const PRINCIPAL: &str = "urn:logkeeper:client:regional-admission";
        let control = testing::Control::start().await;
        let identity = Uuid::new_v4();
        let fingerprint = [34; 32];
        let mut first = testing::connected(testing::fast(control.authority(identity).await), fingerprint);
        let mut second = testing::connected(testing::fast(control.authority_as(testing::PEER, identity).await), fingerprint);
        let first_cell = Some(Uuid::new_v4());
        let second_cell = Some(Uuid::new_v4());
        Arc::get_mut(&mut first).unwrap().serving_cell = first_cell;
        Arc::get_mut(&mut second).unwrap().serving_cell = second_cell;
        let first_cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let second_cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let first_journal = StreamJournal::for_cluster(&first_cluster, PRINCIPAL).unwrap();
        let second_journal = StreamJournal::for_cluster(&second_cluster, PRINCIPAL).unwrap();
        first.ensure_control_stream(NAME).await.unwrap();
        let reserved = HostedReservation { installation: Uuid::new_v4(), org: ORG.into(), attempt: NonZeroU64::MIN };
        let other_attempt = HostedReservation { attempt: NonZeroU64::new(2).unwrap(), ..reserved.clone() };
        let (a, b) = tokio::join!(
            first.prepare_reserved_hosted_application(NAME, &first_journal, HostedDurability::fixture(first_journal.anchor()), reserved.clone()),
            second.prepare_reserved_hosted_application(NAME, &second_journal, HostedDurability::fixture(second_journal.anchor()), other_attempt.clone()),
        );
        assert!(!(a.is_ok() && b.is_ok()));
        for error in [a.err(), b.err()].into_iter().flatten() {
            assert!(matches!(error.code.as_str(), "rtdb/activation-conflict" | "rtdb/activation-unavailable"));
        }
        let a = first.prepare_reserved_hosted_application(NAME, &first_journal, HostedDurability::fixture(first_journal.anchor()), reserved.clone()).await;
        let b = second.prepare_reserved_hosted_application(NAME, &second_journal, HostedDurability::fixture(second_journal.anchor()), other_attempt.clone()).await;
        let (source, journal, source_cell, destination, target, target_cell, prepared, reservation, rejected) = match (a, b) {
            (Ok(prepared), Err(error)) => (&first, &first_journal, first_cell, &second, &second_journal, second_cell, prepared, reserved, error),
            (Err(error), Ok(prepared)) => (&second, &second_journal, second_cell, &first, &first_journal, first_cell, prepared, other_attempt, error),
            outcome => panic!("expected one winning reservation, got {outcome:?}"),
        };
        assert_eq!(rejected.code, "rtdb/activation-conflict");
        let install = reservation.installation;
        assert_eq!(source.active_hosted_binding(NAME, install, ORG).await.unwrap(), None);
        let HostedPreparation::NeedsCommissioning(genesis) = prepared else { panic!("no floor yet"); };
        assert_eq!(source.prepare_reserved_hosted_application(NAME, journal, HostedDurability::fixture(journal.anchor()), reservation.clone()).await.unwrap(),
            HostedPreparation::NeedsCommissioning(genesis.clone()));
        let wrong = HostedReservation { attempt: NonZeroU64::new(3).unwrap(), ..reservation.clone() };
        assert!(source.prepare_reserved_hosted_application(NAME, journal, HostedDurability::fixture(journal.anchor()), wrong).await.is_err());
        assert!(source.prepare_hosted_application(NAME, install, journal, HostedDurability::fixture(journal.anchor())).await.is_err());

        let stream = journal.create(genesis).await.unwrap();
        let binding = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
        assert_ne!(binding.incarnation, install);
        journal.seal(stream, Epoch(1)).await.unwrap();
        journal.append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"origin")]).await.unwrap();
        source.commission_bound_application(NAME, binding, journal).await.unwrap();
        let reader = control.reader(identity).await;
        assert_eq!(reader.active_hosted_binding(NAME, install, ORG).await.unwrap(), Some(HostedActiveBinding {
            binding, cell: source_cell.unwrap(), install_attempt: reservation.attempt, recovery_operation: None, serving_epoch: 0, serving_operation: None,
            ready_writer_epoch: None,
        }));

        let compute_cell = Uuid::new_v4();
        let mut compute = testing::fast(control.authority(identity).await);
        Arc::get_mut(&mut compute).unwrap().serving_cell = Some(compute_cell);
        let source_media = HostedDurability::fixture(journal.anchor());
        let park = HostedParkOrder { operation_id: Uuid::new_v4(), binding, cell: source_cell.unwrap(), serving_epoch: 0 };
        let wake = HostedWakeOrder { operation_id: Uuid::new_v4(), attempt: NonZeroU64::MIN, park, cell: compute_cell };
        compute.prepare_hosted_wake(NAME, install, ORG, wake, journal, source_media).await.unwrap();
        let competing = Intent {
            operation: Operation { predecessor: binding, operation_id: Uuid::new_v4() },
            destination_cell: target_cell, loss_policy: LossPolicy::Lossless,
        };
        assert_eq!(source.begin_recovery(NAME, competing, None).await.unwrap_err().code, "rtdb/activation-conflict");
        assert_eq!(reader.active_hosted_binding(NAME, install, ORG).await.unwrap().unwrap().cell, source_cell.unwrap());
        compute.park_hosted_for_move(NAME, install, ORG, wake, journal, source_media).await.unwrap();
        assert_eq!(compute.wake_hosted(NAME, install, ORG, wake, journal, source_media).await.unwrap(), 1);
        assert_eq!(reader.active_hosted_binding(NAME, install, ORG).await.unwrap().unwrap().cell, compute_cell);

        let operation = Operation { predecessor: binding, operation_id: Uuid::new_v4() };
        let intent = Intent { operation, destination_cell: target_cell, loss_policy: LossPolicy::Lossless };
        let destination_media = HostedDurability::new(target.anchor(), Uuid::from_u128(2), [2; 32]).unwrap();
        let wrong_media = HostedDurability::new(target.anchor(), Uuid::from_u128(2), [3; 32]).unwrap();
        let abandoned = Operation { operation_id: Uuid::new_v4(), ..operation };
        let abandoned_intent = Intent { operation: abandoned, ..intent };
        source.begin_recovery(NAME, abandoned_intent, None).await.unwrap();
        let abandoned_selection = destination.prepare_hosted_recovery_placement(NAME, install, ORG, abandoned, target, destination_media)
            .await.unwrap();
        let Status::Pending { candidate: Some(abandoned_incarnation), .. } =
            source.recovery_status(NAME, abandoned).await.unwrap()
        else { panic!("expected an exact standby candidate"); };
        assert!(destination.abandoned_hosted_recovery_placement(NAME, install, ORG, abandoned).await.is_err());
        assert!(reader.abandoned_candidate(NAME, abandoned, target_cell.unwrap()).await.is_err());
        source.cancel_recovery(NAME, abandoned).await.unwrap();
        source.cancel_recovery(NAME, abandoned).await.unwrap();
        assert!(source.begin_recovery(NAME, abandoned_intent, None).await.is_err());
        assert!(destination.record_hosted_standby(NAME, abandoned, &abandoned_selection, destination_media).await.is_err());
        assert_eq!(destination.abandoned_hosted_recovery_placement(NAME, install, ORG, abandoned).await.unwrap(), Some(abandoned_selection.clone()));
        assert_eq!(reader.abandoned_candidate(NAME, abandoned, target_cell.unwrap()).await.unwrap(), Some(abandoned_incarnation));
        assert!(reader.abandoned_candidate(NAME, abandoned, compute_cell).await.is_err());

        let Status::Pending { candidate: None, .. } = source.begin_recovery(NAME, intent, None).await.unwrap()
            else { panic!("expected pending recovery"); };
        assert_eq!(source.freeze_recovery(NAME, operation).await.unwrap_err().code, "rtdb/recovery-standby-required");
        assert!(source.close_grants(NAME, binding).await.is_err());
        assert_eq!(source.hosted_recovery_placement(NAME, install, ORG, operation).await.unwrap_err().code, "rtdb/activation-conflict");
        let wrong = Operation { operation_id: Uuid::new_v4(), ..operation };
        assert_eq!(destination.hosted_recovery_placement(NAME, install, ORG, wrong).await.unwrap_err().code, "rtdb/activation-conflict");
        assert_eq!(destination.hosted_recovery_placement(NAME, install, ORG, operation).await.unwrap(), HostedRecoveryPlacement {
            reservation: reservation.clone(), selection: None, standby_reserved: false, published: None, durability: None,
        });
        let placement = destination.prepare_hosted_recovery_placement(NAME, install, ORG, operation, target, destination_media).await.unwrap();
        assert!(placement.selection > abandoned_selection.selection);
        assert!(destination.record_hosted_standby(NAME, operation, &abandoned_selection, destination_media).await.is_err());
        assert!(destination.record_hosted_standby(NAME, operation, &placement, wrong_media).await.is_err());
        assert!(destination.prepare_hosted_recovery_placement(NAME, install, ORG, operation, target, wrong_media).await.is_err());
        assert_eq!(source.freeze_recovery(NAME, operation).await.unwrap_err().code, "rtdb/recovery-standby-required");
        assert_eq!(reader.active_hosted_binding(NAME, install, ORG).await.unwrap().unwrap().cell, compute_cell);
        let acknowledged = destination.record_hosted_standby(NAME, operation, &placement, destination_media).await.unwrap();
        assert_eq!(acknowledged, HostedRecoveryPlacement { standby_reserved: true, ..placement.clone() });
        assert_eq!(destination.record_hosted_standby(NAME, operation, &placement, destination_media).await.unwrap(), acknowledged);
        let elapsed = Arc::new(AtomicU64::new(0));
        let mut cutter = control.authority(identity).await;
        Arc::get_mut(&mut cutter).unwrap().clock = Arc::new({
            let elapsed = elapsed.clone();
            move || Some(Duration::from_micros(elapsed.load(Ordering::SeqCst)))
        });
        assert!(!compute.hosted_recovery_source_frozen(NAME, binding, 1).await.unwrap());
        cutter.freeze_recovery(NAME, operation).await.unwrap();
        assert!(compute.hosted_recovery_source_frozen(NAME, binding, 1).await.unwrap());
        assert!(!compute.hosted_recovery_source_frozen(NAME, binding, 0).await.unwrap());
        assert!(!source.hosted_recovery_source_frozen(NAME, binding, 1).await.unwrap());
        let route = RecoveryRoute { source_custody_cell: source_cell.unwrap(), destination_custody_cell: target_cell.unwrap() };
        let [work] = cutter.hosted_recovery_work(route, &mut HostedRecoveryCursor::default()).await.unwrap().try_into().ok().unwrap();
        cutter.notify_source_drain(route, &work.work).await.unwrap();
        cutter.notify_source_drain(route, &work.work).await.unwrap();
        assert!(source.hosted_source_drain_work(&mut HostedRecoveryCursor::default()).await.unwrap().is_empty());
        assert!(destination.hosted_source_drain_work(&mut HostedRecoveryCursor::default()).await.unwrap().is_empty());
        let [notice] = compute.hosted_source_drain_work(&mut HostedRecoveryCursor::default()).await.unwrap().try_into().unwrap();
        assert!(source.resolve_source_drain(&notice, source_media).await.is_err());
        assert!(compute.resolve_source_drain(&notice, destination_media).await.is_err());
        assert_eq!(compute.resolve_source_drain(&notice, source_media).await.unwrap(), Some(reservation.clone()));
        assert!(source.hosted_recovery_source_drain(NAME, install, ORG, operation, source_media).await.is_err());
        let release = compute.hosted_recovery_source_drain(NAME, install, ORG, operation, source_media).await.unwrap().unwrap();
        assert_eq!((release.serving_cell, release.serving_epoch, release.serving_operation), (compute_cell, 1, Some(wake.operation_id)));
        assert_eq!(notice.source, release);
        let holder = Uuid::new_v4();
        let departed = Uuid::new_v4();
        assert!(!compute.record_recovery_source_grants(NAME, install, ORG, release, source_media, vec![holder, departed]).await.unwrap());
        assert!(!compute.record_recovery_source_grants(NAME, install, ORG, release, source_media, vec![holder]).await.unwrap());
        assert!(!compute.record_recovery_source_grants(NAME, install, ORG, release, source_media, vec![holder, departed]).await.unwrap());
        assert!(compute.record_recovery_source_grants(NAME, install, ORG, release, source_media, vec![Uuid::new_v4()]).await.is_err());
        let replacement = Intent {
            operation: Operation { operation_id: Uuid::new_v4(), ..operation },
            destination_cell: Some(Uuid::new_v4()),
            ..intent
        };
        assert_eq!(cutter.begin_recovery(NAME, replacement, Some(operation.operation_id)).await.unwrap_err().code,
            "rtdb/activation-conflict");
        assert!(source.cancel_recovery(NAME, operation).await.is_err());
        let downgrade = Intent {
            operation: Operation { operation_id: Uuid::new_v4(), ..operation },
            loss_policy: LossPolicy::AcceptUnknownTail,
            ..intent
        };
        assert_eq!(source.begin_recovery(NAME, downgrade, Some(operation.operation_id)).await.unwrap_err().code,
            "rtdb/activation-conflict");
        assert_eq!(reader.active_hosted_binding(NAME, install, ORG).await.unwrap(), None);
        let Status::Pending { sealed_source: Some(cut), .. } = tokio::time::timeout(
            Duration::from_secs(3),
            cutter.seal_signed_source(NAME, operation, journal, PredecessorStream::Hosted(source_cell.unwrap())),
        ).await.unwrap().unwrap() else { panic!("expected the sealed predecessor"); };
        let restarted = control.authority(identity).await;
        assert_eq!(restarted.begin_recovery(NAME, replacement, Some(operation.operation_id)).await.unwrap_err().code,
            "rtdb/activation-conflict");
        let mut legacy = restarted.read(NAME).await.unwrap().1.unwrap();
        let pending = legacy.pending(operation).unwrap();
        let SourceClose::Bound(commitment) = pending.source_close else { panic!("expected a destination-bound close"); };
        let proof = journal.close_for(stream, None, commitment).await.unwrap();
        let closed = proof.verified_closure(journal.anchor()).unwrap().unwrap();
        assert_eq!(closed.destination, Some(commitment));
        assert!(matches!(restarted.recovery_status(NAME, operation).await.unwrap(),
            Status::Pending { sealed_source: Some(recorded), .. } if recorded == cut));
        legacy.recovery = Some(Pending {
            source_close: SourceClose::Required, standby_reserved: false, ..pending
        });
        legacy.recovery_target = None;
        legacy.recovery_grant_drain = None;
        assert!(legacy.valid_recovery());
        let redirected = recovery_intent_update(&legacy, replacement, Some(operation.operation_id)).unwrap().unwrap();
        let redirected = redirected.pending(replacement.operation).unwrap();
        assert_eq!(redirected.source_close, SourceClose::Required);
        assert_eq!(redirected.target.seal(), Some(cut));
        let latest_epoch = Epoch(100);
        assert_eq!(journal.seal(stream, latest_epoch).await.unwrap(), cut.through);
        assert_eq!(journal.append(stream, latest_epoch, Lsn(cut.through.0 + 1), vec![Bytes::from_static(b"late")]).await,
            Err(JournalError::Conflict { head: cut.through }));
        let selected = destination.prepare_hosted_destination(NAME, operation, target, destination_media).await.unwrap().stream;
        let candidate = selected.incarnation();
        let destination_stream = target.create(selected.genesis).await.unwrap();
        assert_eq!(candidate, Uuid::from_u128(destination_stream.0));
        let mut installation = testing::installed(source, NAME, binding, candidate, cut.through.0);
        installation.destination_cell = target_cell;
        installation.activation_scope = Some(rtdb_db::ActivationScope::for_cell(identity, NAME, target_cell).unwrap());
        installation.signed_authentication = SignedAuthentication {
            source: cut,
            anchor: SignedInstallationAnchor { journal: target.anchor().journal().0, stream: destination_stream, position: Lsn(1) },
        };
        installation.key_hold = Some(rtdb_crypt::RecoveryKeyHold {
            authority: identity, authority_sha256: fingerprint, operation: operation.operation_id,
            generation: rtdb_crypt::Generation { database: candidate, number: 1 }, installation_sha256: [5; 32],
        });
        installation.hold = Some(HoldRef {
            id: operation.operation_id,
            checkpoint: rtdb_db::CheckpointRef { at: Lsn(1), through: Lsn(0), record_sha256: [4; 32] },
        });
        installation.objects_sha256 = Some([6; 32]);
        installation.durability = Some(destination_media);
        let mut wrong_custody = installation;
        wrong_custody.durability = Some(HostedDurability::new(target.anchor(), Uuid::from_u128(1), [2; 32]).unwrap());
        assert!(source.record_recovery_installation(NAME, operation, wrong_custody).await.is_err());
        source.record_recovery_installation(NAME, operation, installation).await.unwrap();
        let handoff = HostedPredecessorHandoff {
            operation_id: operation.operation_id, predecessor: binding,
            successor: Binding { incarnation: candidate, revision: 2 }, destination_cell: target_cell.unwrap(),
        };
        assert!(source.schedule_predecessor_retirement(NAME, install, ORG, handoff, journal).await.is_err());
        assert!(compute.recovered_source_placement(NAME, install, ORG, handoff, journal.anchor(), source_media).await.is_err());
        let early_publish = tokio::time::timeout(Duration::from_millis(300), cutter.publish_recovery(NAME, operation)).await;
        assert!(early_publish.is_err());
        assert_eq!(reader.status(NAME).await.unwrap().binding, binding);
        let publishing = tokio::spawn({
            let cutter = cutter.clone();
            async move { cutter.publish_recovery(NAME, operation).await }
        });
        tokio::task::yield_now().await;
        assert!(compute.record_recovery_source_grants(NAME, install, ORG, release, source_media, Vec::new()).await.unwrap());
        let Status::Published { binding: successor, .. } =
            tokio::time::timeout(Duration::from_secs(3), publishing).await.unwrap().unwrap().unwrap()
        else { panic!("expected a published successor"); };
        assert_eq!(elapsed.load(Ordering::SeqCst), 0);
        assert_eq!(compute.resolve_source_drain(&notice, source_media).await.unwrap(), None);
        assert!(compute.hosted_source_drain_work(&mut HostedRecoveryCursor::default()).await.unwrap().is_empty());
        assert!(compute.hosted_recovery_source_drain(NAME, install, ORG, operation, source_media).await.unwrap().is_none());
        assert_eq!(reader.active_hosted_binding(NAME, install, ORG).await.unwrap(), Some(HostedActiveBinding {
            binding: successor, cell: target_cell.unwrap(), install_attempt: reservation.attempt,
            recovery_operation: Some(operation.operation_id), serving_epoch: 0, serving_operation: None,
            ready_writer_epoch: None,
        }));
        assert_eq!(destination.hosted_recovery_placement(NAME, install, ORG, operation).await.unwrap(), HostedRecoveryPlacement {
            published: Some(successor), ..acknowledged
        });
        assert!(destination.abandoned_hosted_recovery_placement(NAME, install, ORG, operation).await.is_err());
        assert_eq!(destination.abandoned_hosted_recovery_placement(NAME, install, ORG, abandoned).await.unwrap(), Some(abandoned_selection));
        assert!(destination.prepare_hosted_recovery_placement(NAME, install, ORG, operation, target, wrong_media).await.is_err());
        assert_eq!(destination.prepare_hosted_recovery_placement(NAME, install, ORG, operation, target, destination_media)
            .await.unwrap().published, Some(successor));
        assert_eq!(successor.revision, 2);
        assert_eq!(reader.active_hosted_binding(NAME, candidate, ORG).await.unwrap_err().code, "rtdb/activation-conflict");
        assert_eq!(reader.active_hosted_binding(NAME, install, "other").await.unwrap_err().code, "rtdb/activation-conflict");

        let wrong = HostedPredecessorHandoff { operation_id: Uuid::new_v4(), ..handoff };
        let expected = HostedPredecessorPlacement { install_attempt: reservation.attempt, wake: Some(wake) };
        assert_eq!(compute.recovered_source_placement(NAME, install, ORG, handoff, journal.anchor(), source_media).await.unwrap(), expected);
        assert!(compute.recovered_source_placement(NAME, install, ORG, wrong, journal.anchor(), source_media).await.is_err());
        assert!(compute.recovered_source_placement(NAME, install, ORG, handoff, target.anchor(), destination_media).await.is_err());
        assert!(source.recovered_source_placement(NAME, install, ORG, handoff, journal.anchor(), source_media).await.is_err());
        assert!(compute.schedule_predecessor_retirement(NAME, install, ORG, handoff, journal).await.is_err());
        assert!(source.schedule_predecessor_retirement(NAME, install, ORG, wrong, journal).await.is_err());
        assert!(destination.schedule_predecessor_retirement(NAME, install, ORG, handoff, target).await.is_err());
        let reroute = Intent {
            operation: Operation { predecessor: successor, operation_id: Uuid::new_v4() },
            destination_cell: source_cell, loss_policy: LossPolicy::Lossless,
        };
        let plan = PredecessorDisposalPlan { cut, generation: 1 };
        let wrong_prefix = PredecessorDisposalPlan { cut: SignedApplicationCut { root: [9; 32], ..cut }, ..plan };
        if pool_custody {
            let release = [11; 32];
            assert!(cutter.prepare_pool_predecessor(NAME, install, ORG, handoff, journal, destination_media, release).await.is_err());
            assert!(cutter.prepare_pool_predecessor(NAME, install, ORG, wrong, journal, source_media, release).await.is_err());
            let pending = cutter.prepare_pool_predecessor(NAME, install, ORG, handoff, journal, source_media, release).await.unwrap();
            assert_eq!(pending.custody_origin(), source_cell.unwrap());
            assert!(source.schedule_predecessor_retirement(NAME, install, ORG, handoff, journal).await.is_err());
            assert!(cutter.publish_pool_predecessor_receipt(&pending, [3; 32]).await.is_err());
            assert_eq!(cutter.seal_pool_predecessor(&pending, journal).await.unwrap(), cut);
            assert!(cutter.store_pool_predecessor_disposal(&pending, wrong_prefix).await.is_err());
            cutter.store_pool_predecessor_disposal(&pending, plan).await.unwrap();
            let restarted = control.authority(identity).await;
            assert!(restarted.prepare_pool_predecessor(NAME, install, ORG, handoff, journal, source_media, [12; 32]).await.is_err());
            let resumed = restarted.prepare_pool_predecessor(NAME, install, ORG, handoff, journal, source_media, release).await.unwrap();
            assert_eq!(resumed.retirement().plan, Some(plan));
            restarted.publish_pool_predecessor_receipt(&resumed, [3; 32]).await.unwrap();
            assert!(restarted.publish_pool_predecessor_receipt(&resumed, [5; 32]).await.is_err());
        } else {
            source.schedule_predecessor_retirement(NAME, install, ORG, handoff, journal).await.unwrap();
            assert_eq!(reader.inspect_predecessor_receipt(NAME, install, ORG, source_cell.unwrap(), handoff).await.unwrap(), None);
            assert!(source.publish_predecessor_receipt(NAME, install, ORG, handoff, [3; 32]).await.is_err());
            assert_eq!(source.close_predecessor_stream(NAME, install, ORG, handoff, journal).await.unwrap(), cut);
            assert!(source.store_predecessor_disposal(NAME, install, ORG, handoff, wrong_prefix).await.is_err());
            source.store_predecessor_disposal(NAME, install, ORG, handoff, plan).await.unwrap();
            source.publish_predecessor_receipt(NAME, install, ORG, handoff, [3; 32]).await.unwrap();
            assert!(source.publish_predecessor_receipt(NAME, install, ORG, handoff, [5; 32]).await.is_err());
        }
        assert!(destination.begin_recovery(NAME, reroute, None).await.is_err());
        assert_eq!(destination.inspect_predecessor_receipt(NAME, install, ORG, source_cell.unwrap(), handoff).await.unwrap(), Some([3; 32]));
        assert!(destination.inspect_predecessor_receipt(NAME, install, ORG, source_cell.unwrap(), wrong).await.is_err());

        let onward = Intent {
            operation: Operation { predecessor: successor, operation_id: Uuid::new_v4() },
            destination_cell: Some(Uuid::new_v4()),
            loss_policy: LossPolicy::Lossless,
        };
        destination.begin_recovery(NAME, onward, None).await.unwrap();
        assert_eq!(compute.recovered_source_placement(NAME, install, ORG, handoff, journal.anchor(), source_media).await.unwrap(), expected);
        assert!(destination.read(NAME).await.unwrap().1.unwrap().predecessor_retirement.is_none());
        let restarted = control.reader(identity).await;
        assert_eq!(restarted.inspect_predecessor_receipt(NAME, install, ORG, source_cell.unwrap(), handoff).await.unwrap(), Some([3; 32]));
        assert!(destination.begin_recovery(NAME, reroute, Some(onward.operation.operation_id)).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn signed_lossless_recovery_publishes_the_exact_sealed_stream() {
        use bytes::Bytes;
        use rtdb_lineage::{ApplicationStream, AuthorizedTiming, ControlStream, Settlement, SettlementCut, SignedAuthorization};
        use rtdb_stream_journal::{Journal as _, StreamJournal};
        use rtdb_stream_journal::testing::{Cluster, Options, genesis};

        const NAME: &str = "lineagetest";
        const PRINCIPAL: &str = "urn:logkeeper:client:signed-recovery";
        let mut control = testing::Control::start().await;
        let identity = Uuid::new_v4();
        let fingerprint = [30; 32];
        let authority = testing::connected(testing::fast(control.authority(identity).await), fingerprint);
        let predecessor = authority.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
        let application = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let journal = StreamJournal::for_cluster(&application, PRINCIPAL).unwrap();
        let stream = journal.create(genesis(&application, 21)).await.unwrap();
        journal.seal(stream, Epoch(1)).await.unwrap();
        let floor = Lsn(1);
        journal.append(stream, Epoch(1), floor, vec![Bytes::from_static(b"first")]).await.unwrap();
        authority.publish_signed_lineage_floor(NAME, predecessor, &journal, stream, floor).await.unwrap();

        let initial = Operation { predecessor, operation_id: Uuid::new_v4() };
        let intent = Intent { operation: initial, destination_cell: None, loss_policy: LossPolicy::Lossless };
        let Status::Pending { candidate: Some(abandoned), .. } = authority.begin_recovery(NAME, intent, None).await.unwrap()
            else { panic!("the recovery must start pending") };
        let predecessor_stream = PredecessorStream::Standalone(stream);
        assert!(authority.seal_signed_source(NAME, initial, &journal, predecessor_stream).await.is_err());
        authority.freeze_recovery(NAME, initial).await.unwrap();
        assert!(authority.publish_recovery(NAME, initial).await.is_err());
        // An admitted write can finish after grants close, until the independent seal.
        let through = Lsn(2);
        journal.append(stream, Epoch(1), through, vec![Bytes::from_static(b"last")]).await.unwrap();
        let Status::Pending { sealed_source: Some(source), .. } =
            authority.seal_signed_source(NAME, initial, &journal, predecessor_stream).await.unwrap()
            else { panic!("the source must have a signed seal") };
        assert_eq!(source.through, through);
        assert_eq!(source.stream, stream);
        let late = journal.append(stream, Epoch(1), Lsn(3), vec![Bytes::from_static(b"late")]).await;
        assert!(matches!(late, Err(rtdb_stream_journal::JournalError::Fenced { .. })));
        assert_eq!(journal.head(stream).await.unwrap(), through);

        let operation = Operation { predecessor, operation_id: Uuid::new_v4() };
        let Status::Pending { candidate: Some(candidate), grants_closed: true, sealed_source: Some(inherited), .. } =
            authority.begin_recovery(NAME, Intent { operation, ..intent }, Some(initial.operation_id)).await.unwrap()
            else { panic!("supersession must preserve the sealed source") };
        assert_eq!(inherited, source);
        assert!(authority.recovery_status(NAME, initial).await.is_err());

        let successor_stream = journal.create(genesis(&application, 22)).await.unwrap();
        let hold = HoldRef {
            id: operation.operation_id,
            checkpoint: rtdb_db::CheckpointRef { at: Lsn(1), through: Lsn(0), record_sha256: [4; 32] },
        };
        let key_hold = rtdb_crypt::RecoveryKeyHold {
            authority: identity, authority_sha256: fingerprint, operation: operation.operation_id,
            generation: rtdb_crypt::Generation { database: candidate, number: 1 }, installation_sha256: [5; 32],
        };
        let mut installation = testing::installed(&authority, NAME, predecessor, candidate, through.0);
        let logical_position = through.0 + 100;
        installation.source_cut.position = logical_position;
        installation.hold = Some(hold);
        installation.key_hold = Some(key_hold);
        let anchor = SignedInstallationAnchor { journal: source.journal, stream: successor_stream, position: hold.checkpoint.at };
        installation.signed_authentication = SignedAuthentication { source: SignedApplicationCut { root: [6; 32], ..source }, anchor };
        assert!(authority.record_recovery_installation(NAME, operation, installation).await.is_err());
        installation.signed_authentication = SignedAuthentication { source, anchor };
        authority.record_recovery_installation(NAME, operation, installation).await.unwrap();
        let first = authority.publish_recovery(NAME, operation).await.unwrap();
        let Status::Published { binding: successor, installation: recorded, .. } = first
            else { panic!("the exact sealed cut must publish") };
        assert_eq!(recorded.signed_source(), source);
        assert!(matches!(authority.publish_recovery(NAME, operation).await.unwrap(),
            Status::Published { installation, .. } if installation == recorded));

        let reopened = control.reader(identity).await;
        assert_eq!(reopened.history_id(NAME, successor).await.unwrap().uuid(), predecessor.incarnation);
        let basis = rtdb_types::rtdb_v1::Basis::new(*predecessor.incarnation.as_bytes(), logical_position);
        assert_eq!(reopened.translate_exact_basis(NAME, successor, basis).await.unwrap(),
            rtdb_types::rtdb_v1::Basis::new(*successor.incarnation.as_bytes(), logical_position));
        let future = rtdb_types::rtdb_v1::Basis::new(*predecessor.incarnation.as_bytes(), logical_position + 1);
        assert_eq!(reopened.translate_exact_basis(NAME, successor, future).await.unwrap_err().code,
            "rtdb/basis-unavailable");
        assert_eq!(
            reopened.serving_application(NAME, journal.anchor()).await.unwrap(),
            Some(ServingApplication {
                binding: successor, stream: successor_stream, minimum_head: anchor.position,
                custody_cell: None, serving_epoch: 0, durability: None,
                handoff_fence: None, starting: None, funding_authority: None, funded_placement: None, portable_pages: false,
            }),
        );
        assert!(matches!(reopened.require_custody_release(NAME, initial, None, abandoned).await.unwrap(),
            CustodySettlement::Abandoned(None)));
        assert!(matches!(reopened.recovery_status_for_predecessor(NAME, predecessor).await.unwrap(),
            Status::Published { binding, installation, .. } if binding == successor && installation == recorded));

        let (control_stream, proof) = authority.lineage_publication_proof(NAME, predecessor).await.unwrap();
        let control_anchor = control.anchor();
        let control_stream = ControlStream { stream: control_stream, anchor: &control_anchor };
        let application = ApplicationStream { stream, anchor: journal.anchor() };
        let authorization = SignedAuthorization {
            journal: source.journal, stream, writer_epoch: Epoch(1), at: Lsn(3), payload_sha256: [7; 32],
            timing: AuthorizedTiming { exclusive_cutoff_micros: i64::MAX / 2, receiver_certificate_sha256: [8; 32] },
        };
        let selected = SettlementCut { predecessor, successor, end: through };
        assert_eq!(rtdb_lineage::verify_signed_settlement(
            identity, NAME, control_stream, application, predecessor, authorization, Some(&proof), None, Some(selected),
        ).unwrap(), Settlement::Release);

        journal.seal(successor_stream, Epoch(1)).await.unwrap();
        journal.append(successor_stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"installed")]).await.unwrap();
        let next = Operation { predecessor: successor, operation_id: Uuid::new_v4() };
        let Status::Pending { candidate: Some(third), .. } = authority.begin_recovery(NAME, Intent {
            operation: next, ..intent
        }, None).await.unwrap() else { panic!("expected a second lossless move"); };
        authority.freeze_recovery(NAME, next).await.unwrap();
        let Status::Pending { sealed_source: Some(next_source), .. } = authority.seal_signed_source(
            NAME, next, &journal, PredecessorStream::Standalone(successor_stream),
        ).await.unwrap() else { panic!("expected a second signed cut"); };
        let mut installation = testing::installed(&authority, NAME, successor, third, next_source.through.0);
        installation.hold = Some(HoldRef { id: next.operation_id, ..hold });
        installation.key_hold = Some(rtdb_crypt::RecoveryKeyHold {
            operation: next.operation_id, generation: rtdb_crypt::Generation { database: third, number: 1 }, ..key_hold
        });
        installation.signed_authentication = SignedAuthentication { source: next_source, anchor: installation.signed_authentication.anchor };
        authority.record_recovery_installation(NAME, next, installation).await.unwrap();
        let Status::Published { binding: third, .. } = authority.publish_recovery(NAME, next).await.unwrap()
        else { panic!("expected the second lossless publication"); };
        assert_eq!(reopened.history_id(NAME, third).await.unwrap().uuid(), predecessor.incarnation);
        let serving = reopened.serving_authority_at(NAME, third, 0).unwrap();
        serving.prepare_lineage().await.unwrap();
        let position = next_source.through.0;
        let original = rtdb_types::rtdb_v1::Basis::new(*predecessor.incarnation.as_bytes(), position);
        let too_recent = rtdb_types::rtdb_v1::Basis::new(*predecessor.incarnation.as_bytes(), position + 1);
        let expected = rtdb_types::rtdb_v1::Basis::new(*third.incarnation.as_bytes(), position);
        control.stop().await;
        assert_eq!(serving.translate_exact_basis(original).await.unwrap(), expected);
        assert_eq!(serving.translate_read_floor(original).await.unwrap(), expected);
        assert_eq!(serving.translate_exact_basis(too_recent).await.unwrap_err().code, "rtdb/basis-unavailable");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lineage_floor_settles_a_serving_incarnation_and_binds_later_cuts() {
        use std::{collections::BTreeSet, net::Ipv4Addr};
        use rtdb_crypt::FileKms;
        use rtdb_db::{ActivationScope, MultiDatabase, MultiOptions, Role};
        use rtdb_node::{Clock, SystemClock};
        use rtdb_storage::MemoryStore;
        use rtdb_tx::transact::Transact;
        use rtdb_lineage::{ApplicationStream, AuthorizedTiming, ControlStream, Settlement, SignedAuthorization, verify_signed_settlement};
        use rtdb_stream_journal::{Journal as _, StreamJournal};
        use rtdb_stream_journal::testing::{Cluster, Options, genesis};

        const NAME: &str = "floor";
        const PRINCIPAL: &str = "urn:logkeeper:client:lineage-floor";
        let control = Control::start().await;
        let source = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let source_journal = Arc::new(StreamJournal::for_cluster(&source, PRINCIPAL).unwrap());
        let stream = source_journal.create(genesis(&source, 23)).await.unwrap();
        let identity = Uuid::new_v4();
        let authority = control.authority(identity).await;
        let anchor = control.anchor();

        let directory = tempfile::tempdir().unwrap();
        let vault = directory.path().join("source");
        FileKms::create_directory(&vault).unwrap();
        let keys = Arc::new(FileKms::open(&vault, || SystemClock.now().0).unwrap());
        let node = Ipv4Addr::LOCALHOST.into();
        let binding = authority.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
        let control_stream = authority.control_stream(NAME).unwrap();
        let control_at = ControlStream { stream: control_stream, anchor: &anchor };
        let mut database = MultiDatabase::new(
            MultiOptions { database: binding.incarnation, stream, node, lease_micros: 60_000_000, drift_micros: 0 },
            source_journal.clone(),
            Arc::new(MemoryStore::default()), keys, Arc::new(|| SystemClock.now()),
        ).unwrap().with_history_journal(source_journal.clone())
            .with_activation_scope(ActivationScope::new(identity, NAME).unwrap()).unwrap();
        database.create().await.unwrap();
        assert!(matches!(database.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        database.transact(&Transact {
            custody_request_digest: None, request_memory: None, key: vec![7; 16], require: vec![],
            window: Default::default(), guards: vec![], requires: vec![], otherwise: vec![], ops: vec![],
        }).await.unwrap();

        let through = source_journal.head(stream).await.unwrap();
        let proof = authority.publish_signed_lineage_floor(NAME, binding, &source_journal, stream, through).await.unwrap();
        let earlier = authority.publish_signed_lineage_floor(NAME, binding, &source_journal, stream, Lsn(through.0 - 1)).await.unwrap();
        assert_eq!(earlier.control_record, proof.control_record);

        let inclusion = source_journal.inclusion(stream, through, through).await.unwrap();
        let committed = inclusion.verify(source_journal.anchor()).unwrap();
        let application = ApplicationStream { stream, anchor: source_journal.anchor() };
        let authorization = SignedAuthorization {
            journal: application.anchor.journal().0,
            stream,
            writer_epoch: committed.writer_epoch,
            at: through,
            payload_sha256: [9; 32],
            timing: AuthorizedTiming {
                exclusive_cutoff_micros: i64::MAX,
                receiver_certificate_sha256: [8; 32],
            },
        };
        let settle = |authorization, inclusion| verify_signed_settlement(
            identity, NAME, control_at, application, binding, authorization, Some(&proof), inclusion, None,
        ).unwrap();
        assert_eq!(settle(authorization, Some(&inclusion)), Settlement::Release);
        assert_eq!(settle(SignedAuthorization { at: Lsn(through.0 + 1), ..authorization }, None), Settlement::Pending);

        let (_, state) = authority.read(NAME).await.unwrap();
        let state = state.unwrap();
        assert!(state.keeps_lineage_floor(through));
        assert!(!state.keeps_lineage_floor(Lsn(through.0 - 1)));
    }
}
