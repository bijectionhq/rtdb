use super::{
    ActivationAuthority, Binding, Custody, Publication, State, VerifiedSuccessor,
    clock, conflict, legacy_journal_error as journal_error, unavailable,
};

use legacy_journal::{Epoch, Journal, JournalError, Lsn, SealReceipt, StreamId, WriterSessionId};
use rtdb_db::{AuthenticatedCut, HoldRef, InstallationAnchor, SalvageSource, SalvagedBackup, VerifiedBackup};
use rtdb_lineage::LineageSegment;
use rtdb_stream_journal::ConsensusJournal;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum LossPolicy {
    Lossless,
    AcceptUnknownTail,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Operation {
    pub(in crate::multi) predecessor: Binding,
    pub(in crate::multi) operation_id: Uuid,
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

/// The authenticated source cut a lineage installation inherits, and the
/// committed installation that anchors it in the destination journal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Authentication {
    pub(super) source: AuthenticatedCut,
    pub(super) anchor: InstallationAnchor,
}

impl Authentication {
    fn from_parts(source: Option<AuthenticatedCut>, anchor: Option<InstallationAnchor>) -> Option<Option<Self>> {
        match (source, anchor) {
            (Some(source), Some(anchor)) => Some(Some(Self { source, anchor })),
            (None, None) => Some(None),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "InstallationRecord", into = "InstallationRecord")]
pub(crate) struct Installation {
    pub(super) manifest_digest: [u8; 32],
    pub(super) source_cut: SourceCut,
    pub(super) key_hold: Option<rtdb_crypt::RecoveryKeyHold>,
    pub(super) hold: Option<HoldRef>,
    pub(super) objects_sha256: Option<[u8; 32]>,
    pub(super) authentication: Option<Authentication>,
    /// Which records the installation restored (section 4.8).
    pub(super) source: InstallationSource,
}

/// Where an installation's records came from: the survivor of a lost ensemble
/// and the certified cut it salvaged, or the newest portable backup.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum InstallationSource {
    #[default]
    Backup,
    Salvage { keeper: Uuid, cut: SalvagedCut },
}

/// A survivor's certified cut: where it ends and the root of its prefix. The
/// signed cut itself verified against the source anchor before it was chosen.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SalvagedCut {
    pub(crate) end: Lsn,
    pub(crate) root: [u8; 32],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct InstallationRecord {
    manifest_digest: [u8; 32],
    source_cut: SourceCut,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_hold: Option<rtdb_crypt::RecoveryKeyHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hold: Option<HoldRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    objects_sha256: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_head: Option<AuthenticatedCut>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    installation_anchor: Option<InstallationAnchor>,
    #[serde(default)]
    source: InstallationSource,
}

impl TryFrom<InstallationRecord> for Installation {
    type Error = &'static str;

    fn try_from(record: InstallationRecord) -> std::result::Result<Self, Self::Error> {
        Ok(Self {
            manifest_digest: record.manifest_digest,
            source_cut: record.source_cut,
            key_hold: record.key_hold,
            hold: record.hold,
            objects_sha256: record.objects_sha256,
            authentication: Authentication::from_parts(record.source_head, record.installation_anchor)
                .ok_or(UNPAIRED_AUTHENTICATION)?,
            source: record.source,
        })
    }
}

impl From<Installation> for InstallationRecord {
    fn from(installation: Installation) -> Self {
        Self {
            manifest_digest: installation.manifest_digest,
            source_cut: installation.source_cut,
            key_hold: installation.key_hold,
            hold: installation.hold,
            objects_sha256: installation.objects_sha256,
            source_head: installation.authentication.map(|authentication| authentication.source),
            installation_anchor: installation.authentication.map(|authentication| authentication.anchor),
            source: installation.source,
        }
    }
}

const UNPAIRED_AUTHENTICATION: &str = "an installation names its source cut without its anchor, or the reverse";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "PendingRecord", into = "PendingRecord")]
pub(super) struct Pending {
    intent: Intent,
    installation: Option<Installation>,
    seal: SourceSeal,
}

/// Where a lossless recovery sealed its predecessor's source journal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SourceSeal {
    Unsealed,
    /// The authenticated cut whose head ends the lineage segment.
    Cut(AuthenticatedCut),
}

impl SourceSeal {
    fn end(self) -> Option<Lsn> {
        match self {
            Self::Unsealed => None,
            Self::Cut(cut) => Some(cut.end()),
        }
    }

    fn cut(self) -> Option<AuthenticatedCut> {
        match self {
            Self::Cut(cut) => Some(cut),
            Self::Unsealed => None,
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PendingRecord {
    intent: Intent,
    installation: Option<Installation>,
    #[serde(rename = "final_source_lsn")]
    sealed_segment_end: Option<Lsn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sealed_head: Option<AuthenticatedCut>,
}

impl TryFrom<PendingRecord> for Pending {
    type Error = &'static str;

    fn try_from(record: PendingRecord) -> std::result::Result<Self, Self::Error> {
        let seal = match (record.sealed_segment_end, record.sealed_head) {
            (None, None) => SourceSeal::Unsealed,
            (Some(end), Some(cut)) if cut.end() == end => SourceSeal::Cut(cut),
            _ => return Err("a pending recovery's sealed head does not end at its sealed end"),
        };
        Ok(Self { intent: record.intent, installation: record.installation, seal })
    }
}

impl From<Pending> for PendingRecord {
    fn from(pending: Pending) -> Self {
        Self {
            intent: pending.intent,
            installation: pending.installation,
            sealed_segment_end: pending.seal.end(),
            sealed_head: pending.seal.cut(),
        }
    }
}

/// A published recovery. Its source cut is the publication's lineage
/// segment's, so it keeps only the anchor of its installation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Completed {
    pub(super) ranked_closure: Option<super::ranked::RankedClosure>,
    loss_policy: LossPolicy,
    source_cut: SourceCut,
    sealed_segment_end: Option<Lsn>,
    key_hold: Option<rtdb_crypt::RecoveryKeyHold>,
    hold: Option<HoldRef>,
    objects_sha256: Option<[u8; 32]>,
    anchor: Option<InstallationAnchor>,
    source: InstallationSource,
}

/// The persisted form of a publication, which older activation readers
/// parse: its recovery repeats the segment's source cut as `source_head`.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PublicationRecord {
    operation: Uuid,
    predecessor: Binding,
    manifest_digest: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    destination_cell: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovery: Option<CompletedRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    segment: Option<LineageSegment>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CompletedRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ranked_closure: Option<super::ranked::RankedClosure>,
    loss_policy: LossPolicy,
    source_cut: SourceCut,
    #[serde(rename = "final_source_lsn")]
    sealed_segment_end: Option<Lsn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_hold: Option<rtdb_crypt::RecoveryKeyHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hold: Option<HoldRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    objects_sha256: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_head: Option<AuthenticatedCut>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    installation_anchor: Option<InstallationAnchor>,
    #[serde(default)]
    source: InstallationSource,
}

impl TryFrom<PublicationRecord> for Publication {
    type Error = &'static str;

    fn try_from(record: PublicationRecord) -> std::result::Result<Self, Self::Error> {
        let source = record.segment.as_ref().map(|segment| segment.source);
        let recovery = record.recovery.map(|completed| {
            if completed.source_head != source {
                return Err("a recovery's source cut differs from its lineage segment's");
            }
            if Authentication::from_parts(completed.source_head, completed.installation_anchor).is_none() {
                return Err(UNPAIRED_AUTHENTICATION);
            }
            Ok(Completed {
                ranked_closure: completed.ranked_closure,
                loss_policy: completed.loss_policy,
                source_cut: completed.source_cut,
                sealed_segment_end: completed.sealed_segment_end,
                key_hold: completed.key_hold,
                hold: completed.hold,
                objects_sha256: completed.objects_sha256,
                anchor: completed.installation_anchor,
                source: completed.source,
            })
        }).transpose()?;
        Ok(Self {
            operation: record.operation,
            predecessor: record.predecessor,
            manifest_digest: record.manifest_digest,
            destination_cell: record.destination_cell,
            recovery,
            segment: record.segment,
        })
    }
}

impl From<Publication> for PublicationRecord {
    fn from(publication: Publication) -> Self {
        let source_head = publication.segment.as_ref().map(|segment| segment.source);
        Self {
            operation: publication.operation,
            predecessor: publication.predecessor,
            manifest_digest: publication.manifest_digest,
            destination_cell: publication.destination_cell,
            recovery: publication.recovery.map(|completed| CompletedRecord {
                ranked_closure: completed.ranked_closure,
                loss_policy: completed.loss_policy,
                source_cut: completed.source_cut,
                sealed_segment_end: completed.sealed_segment_end,
                key_hold: completed.key_hold,
                hold: completed.hold,
                objects_sha256: completed.objects_sha256,
                source_head,
                installation_anchor: completed.anchor,
                source: completed.source,
            }),
            segment: publication.segment,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(tag = "stage", rename_all = "kebab-case")]
pub(crate) enum Status {
    Pending {
        intent: Intent,
        candidate: Uuid,
        grants_closed: bool,
        installation: Option<Installation>,
        #[serde(rename = "final_source_lsn")]
        sealed_segment_end: Option<Lsn>,
        #[serde(skip_serializing_if = "Option::is_none")]
        ranked_closure: Option<super::ranked::RankedClosure>,
    },
    Published {
        intent: Intent,
        binding: Binding,
        installation: Installation,
        #[serde(rename = "final_source_lsn")]
        sealed_segment_end: Option<Lsn>,
        #[serde(skip_serializing_if = "Option::is_none")]
        ranked_closure: Option<super::ranked::RankedClosure>,
    },
}

#[cfg(unix)]
pub(super) enum CustodySettlement {
    Abandoned,
    Published(Installation),
    Unrecorded { hosted_custody: bool },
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
        (Some(_), None, None) => Some(Custody::Key),
        (Some(_), Some(_), None) => Some(Custody::Journal),
        (Some(_), Some(_), Some(digest)) if digest != [0; 32] => Some(Custody::Hosted),
        _ => None,
    }
}

impl State {
    fn installation_anchor(&self) -> Option<InstallationAnchor> {
        self.publication.as_ref()?.recovery.as_ref()?.anchor
    }

    /// Whether a cut through `end` keeps every append the serving
    /// incarnation already published as its lineage floor.
    pub(super) fn keeps_lineage_floor(&self, end: Lsn) -> bool {
        self.floor.as_ref().is_none_or(|floor| floor.end() <= end)
    }

    pub(super) fn valid_recovery(&self) -> bool {
        if self.custody < Custody::Intent {
            return self.recovery.is_none()
                && self.superseded_recoveries.is_empty()
                && self
                    .publication
                    .as_ref()
                    .is_none_or(|publication| publication.recovery.is_none());
        }
        let pending_valid = self.recovery.is_some_and(|pending| {
            pending.intent.operation.predecessor == self.binding
                && !pending.intent.operation.operation_id.is_nil()
                && !self
                    .superseded_recoveries
                    .contains(&pending.intent.operation.operation_id)
                && pending
                    .intent
                    .destination_cell
                    .is_none_or(|cell| !cell.is_nil())
                && (pending.seal == SourceSeal::Unsealed || self.grants_closed)
                && match pending.seal {
                    SourceSeal::Unsealed => true,
                    SourceSeal::Cut(cut) => cut.matches(*self.binding.incarnation.as_bytes(), cut.end()),
                }
                && pending.installation.is_none_or(|installation| {
                    installation.source_cut.lsn != 0
                        && installation.valid_authentication(self.binding, self.installation_anchor())
                        && installation_custody(installation.key_hold, installation.hold, installation.objects_sha256)
                            .is_some_and(|custody| self.custody >= custody)
                        && match pending.intent.loss_policy {
                            LossPolicy::Lossless => {
                                pending.seal.end() == Some(Lsn(installation.source_cut.lsn))
                            }
                            LossPolicy::AcceptUnknownTail => pending.seal == SourceSeal::Unsealed,
                        }
                })
        });
        let publication_valid = self.publication.as_ref().is_some_and(|publication| {
            if let Some(completed) = &publication.recovery {
                completed.source_cut.lsn != 0
                    && publication.installation()
                        .is_some_and(|installation| installation.valid_authentication(publication.predecessor, None))
                    && match (completed.source, publication.segment.as_ref()) {
                        (InstallationSource::Backup, Some(segment)) => {
                            segment.predecessor == publication.predecessor && segment.successor == self.binding
                                && segment.end() == Lsn(completed.source_cut.lsn)
                        }
                        // A salvaged cut is signed by the lost journal, not by the lineage's catalogue.
                        (InstallationSource::Salvage { .. }, None) => true,
                        _ => false,
                    }
                    && installation_custody(completed.key_hold, completed.hold, completed.objects_sha256)
                        .is_some_and(|custody| self.custody >= custody)
                    && completed.ranked_closure.is_none_or(|closure| {
                        self.ranked.is_some() && closure.valid_for(publication.predecessor.incarnation)
                    })
                    && publication.predecessor.revision.checked_add(1)
                        == Some(self.binding.revision)
                    && match completed.loss_policy {
                        LossPolicy::Lossless => {
                            completed.sealed_segment_end == Some(Lsn(completed.source_cut.lsn))
                        }
                        LossPolicy::AcceptUnknownTail => completed.sealed_segment_end.is_none(),
                    }
            } else {
                false
            }
        });
        (self.recovery.is_none() || pending_valid)
            && (self.recovery.is_some() || self.superseded_recoveries.is_empty())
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
        publication.recovery_status(self.binding).map(Some)
    }
}

impl Publication {
    fn recovery_status(&self, binding: Binding) -> Result<Status> {
        let completed = self.recovery.as_ref().ok_or_else(conflict)?;
        Ok(Status::Published {
            intent: Intent {
                operation: Operation { predecessor: self.predecessor, operation_id: self.operation },
                destination_cell: self.destination_cell,
                loss_policy: completed.loss_policy,
            },
            binding,
            installation: self.installation().ok_or_else(conflict)?,
            sealed_segment_end: completed.sealed_segment_end,
            ranked_closure: completed.ranked_closure,
        })
    }
}

impl Publication {
    fn installation(&self) -> Option<Installation> {
        let completed = self.recovery.as_ref()?;
        Some(Installation {
            manifest_digest: self.manifest_digest,
            source_cut: completed.source_cut,
            key_hold: completed.key_hold,
            hold: completed.hold,
            objects_sha256: completed.objects_sha256,
            authentication: self.segment.as_ref().zip(completed.anchor)
                .map(|(segment, anchor)| Authentication { source: segment.source, anchor }),
            source: completed.source,
        })
    }
}

impl Installation {
    #[cfg(feature = "backup-object-holds")]
    pub(in crate::multi) fn lineage_custody(self) -> Option<([u8; 32], rtdb_crypt::RecoveryKeyHold, [u8; 32], AuthenticatedCut)> {
        self.hold?;
        Some((self.manifest_digest, self.key_hold?, self.objects_sha256?, self.authentication?.source))
    }

    /// A backup installation carries the authenticated cut of its source and
    /// the anchor that commits it in the destination. A salvaged one carries
    /// the survivor's cut, which ends where the installation's source cut does.
    fn valid_authentication(self, predecessor: Binding, inherited: Option<InstallationAnchor>) -> bool {
        match (self.source, self.authentication) {
            (InstallationSource::Backup, Some(Authentication { source, anchor })) => anchor.valid()
                && source.matches(*predecessor.incarnation.as_bytes(), Lsn(self.source_cut.lsn))
                && inherited.is_none_or(|anchor| anchor.is_in(source)),
            (InstallationSource::Salvage { cut, .. }, None) => cut.end != Lsn(0) && cut.end == Lsn(self.source_cut.lsn),
            _ => false,
        }
    }
}

fn same_source_tree(left: AuthenticatedCut, right: AuthenticatedCut) -> bool {
    left.catalog_root == right.catalog_root && left.head.catalog == right.head.catalog
        && left.head.stream == right.head.stream && left.head.size == right.head.size && left.head.root == right.head.root
}

impl ActivationAuthority {
    pub(crate) async fn begin_recovery(
        &self,
        name: &str,
        intent: Intent,
        supersedes: Option<Uuid>,
    ) -> Result<Status> {
        let operation = intent.operation;
        self.candidate(name, intent)?;
        let state = self
            .change(name, |state| {
                let state = state.ok_or_else(unavailable)?;
                if let Some(Status::Published {
                    intent: published, ..
                }) = state.publication_status(operation)?
                {
                    if published != intent {
                        return Err(conflict());
                    }
                    return Ok(None);
                }
                state.require(operation.predecessor)?;
                if state
                    .superseded_recoveries
                    .contains(&operation.operation_id)
                {
                    return Err(conflict());
                }
                let mut next = state.clone();
                let mut seal = SourceSeal::Unsealed;
                if let Some(pending) = state.recovery {
                    if pending.intent == intent {
                        return Ok(None);
                    }
                    if supersedes != Some(pending.intent.operation.operation_id)
                        || operation.operation_id == pending.intent.operation.operation_id
                        || (pending.seal != SourceSeal::Unsealed
                            && intent.loss_policy != LossPolicy::Lossless)
                    {
                        return Err(conflict());
                    }
                    next.superseded_recoveries
                        .insert(pending.intent.operation.operation_id);
                    if intent.loss_policy == LossPolicy::Lossless {
                        seal = pending.seal;
                    }
                } else if supersedes.is_some() {
                    return Err(conflict());
                }
                next.custody = next.custody.max(Custody::Intent);
                next.recovery = Some(Pending {
                    intent,
                    installation: None,
                    seal,
                });
                Ok(Some(next))
            })
            .await?;
        self.recovery_status_at(name, &state, operation)
    }

    /// The recovery that published `incarnation`, while it is the database's
    /// current binding: the serving writer's cue to release the recovery's
    /// custody hold, whose `id` is that operation.
    pub(in crate::multi) async fn published_recovery(&self, name: &str, incarnation: Uuid) -> Result<Option<Uuid>> {
        let (_, state) = self.read(name).await?;
        Ok(state
            .filter(|state| state.binding.incarnation == incarnation)
            .and_then(|state| state.publication)
            .filter(|publication| publication.recovery.is_some())
            .map(|publication| publication.operation))
    }

    pub(crate) async fn recovery_status(&self, name: &str, operation: Operation) -> Result<Status> {
        let (_, state) = self.read(name).await?;
        self.recovery_status_at(name, &state.ok_or_else(unavailable)?, operation)
    }

    pub(in crate::multi) async fn recovery_status_for_predecessor(&self, name: &str, predecessor: Binding) -> Result<Status> {
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        if state.binding == predecessor {
            let pending = state.recovery.ok_or_else(conflict)?;
            return self.recovery_status_at(name, &state, pending.intent.operation);
        }
        if let Some(publication) = state.publication.as_ref().filter(|publication| publication.predecessor == predecessor) {
            return publication.recovery_status(state.binding);
        }
        let revision = predecessor.revision.checked_add(1).ok_or_else(conflict)?;
        if revision >= state.binding.revision {
            return Err(conflict());
        }
        let publication = self.archived_publication(name, predecessor).await?.ok_or_else(conflict)?;
        let incarnation = self.successor_incarnation_in_cell(
            name, predecessor, publication.operation, publication.destination_cell,
        )?;
        publication.recovery_status(Binding { incarnation, revision })
    }

    #[cfg(unix)]
    pub(super) async fn require_custody_release(
        &self, name: &str, operation: Operation, cell: Option<Uuid>, candidate: Uuid,
    ) -> Result<CustodySettlement> {
        let derived = self.successor_incarnation_in_cell(
            name, operation.predecessor, operation.operation_id, cell,
        )?;
        if derived != candidate { return Err(conflict()); }
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let custody = state.custody;
        if custody < Custody::Intent {
            return Err(conflict());
        }
        let selected_revision = operation.predecessor.revision.checked_add(1).ok_or_else(conflict)?;
        if state.binding == operation.predecessor
            && state.superseded_recoveries.contains(&operation.operation_id)
        {
            return Ok(CustodySettlement::Abandoned);
        }
        let unrecorded = CustodySettlement::Unrecorded {
            hosted_custody: custody >= Custody::Hosted,
        };
        let publication = match state.binding.revision.cmp(&selected_revision) {
            std::cmp::Ordering::Greater => match self.archived_publication(name, operation.predecessor).await? {
                Some(publication) => Some(publication),
                None => return Ok(unrecorded),
            },
            std::cmp::Ordering::Equal => state.publication.filter(|publication| publication.predecessor == operation.predecessor),
            std::cmp::Ordering::Less => None,
        };
        if let Some(publication) = publication {
            if publication.operation != operation.operation_id {
                return Ok(if publication.recovery.is_some() { CustodySettlement::Abandoned } else { unrecorded });
            }
            if publication.destination_cell == cell
                && (state.binding.revision > selected_revision || state.binding.incarnation == candidate)
                && let Some(installation) = publication.installation()
            {
                return Ok(CustodySettlement::Published(installation));
            }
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
            Ok(CustodySettlement::Abandoned) => return Ok(None),
            Ok(CustodySettlement::Published(installation)) => return Ok(Some(installation)),
            Ok(CustodySettlement::Unrecorded { .. }) => (),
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
            candidate: self.candidate(name, pending.intent)?,
            grants_closed: state.grants_closed,
            installation: pending.installation,
            sealed_segment_end: pending.seal.end(),
            ranked_closure: state.ranked.and_then(|ranked| ranked.closure),
        })
    }

    pub(crate) async fn freeze_recovery(&self, name: &str, operation: Operation) -> Result<Status> {
        let state = self
            .change(name, |state| {
                let state = state.ok_or_else(unavailable)?;
                if state.publication_status(operation)?.is_some() {
                    return Ok(None);
                }
                state.pending(operation)?;
                if state.grants_closed {
                    return Ok(None);
                }
                let mut next = state.clone();
                next.grants_closed = true;
                Ok(Some(next))
            })
            .await?;
        self.recovery_status_at(name, &state, operation)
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
            authentication: match installed.source {
                InstallationSource::Backup => Authentication::from_parts(installed.source_head, installed.installation_anchor)
                    .ok_or_else(conflict)?,
                InstallationSource::Salvage { .. } => None,
            },
            source: installed.source,
        };
        if installation.source_cut.lsn == 0 || !installation.valid_authentication(operation.predecessor, None) {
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
            if installed.predecessor != operation.predecessor.incarnation
                || installed.successor != self.candidate(name, intent)?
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
            if state.custody >= Custody::Journal && custody < state.custody {
                return Err(conflict());
            }
            let mut pending = state.pending(operation)?;
            if !installation.valid_authentication(operation.predecessor, state.installation_anchor())
                || pending.seal.cut().is_some_and(|sealed| {
                    installation.authentication.is_none_or(|authentication| !same_source_tree(sealed, authentication.source))
                })
                || pending.intent.loss_policy == LossPolicy::Lossless
                    && (installation.authentication.is_some() != pending.seal.cut().is_some())
            {
                return Err(conflict());
            }
            if let Some(prior) = pending.installation {
                return same_installation(prior, installation);
            }
            pending.installation = Some(installation);
            let mut next = state.clone();
            next.custody = next.custody.max(custody);
            next.recovery = Some(pending);
            Ok(Some(next))
        }).await?;
        self.recovery_status_at(name, &state, operation)
    }

    pub(super) async fn seal_recovery_source(
        &self,
        name: &str,
        operation: Operation,
        source: &dyn Journal,
        source_cell: Option<Uuid>,
        authenticated: &ConsensusJournal,
    ) -> Result<Status> {
        self.access.require_operator()?;
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        if let Some(status) = state.publication_status(operation)? {
            return Ok(status);
        }
        let pending = state.pending(operation)?;
        if !state.grants_closed
            || pending.intent.loss_policy != LossPolicy::Lossless
            || state.destination_cell() != source_cell
        {
            return Err(conflict());
        }
        if pending.seal != SourceSeal::Unsealed {
            return self.recovery_status_at(name, &state, operation);
        }
        authenticated.require_authenticated(StreamId(operation.predecessor.incarnation.as_u128())).await.map_err(journal_error)?;
        clock::wait_out(
            self.clock.as_ref(),
            clock::drain_window(state.grants_end.is_some()),
        )
        .await?;
        // The source verifier has opened this commissioned predecessor. A new quorum
        // writer fence orders all still in-flight writer requests before this cut.
        let seal = seal_predecessor(source, operation).await?;
        let sealed_segment_end = seal.sealed_head_lsn;
        let sealed = {
            let (head, certification) = authenticated.authenticated_head(seal.fence.stream, Some(sealed_segment_end.0)).await.map_err(journal_error)?;
            let catalog_root = certification.history.genesis.root();
            head.verify(catalog_root, &certification).map_err(|_| conflict())?;
            let cut = AuthenticatedCut { head: head.head, catalog_root };
            if !cut.matches(*operation.predecessor.incarnation.as_bytes(), sealed_segment_end) { return Err(conflict()); }
            SourceSeal::Cut(cut)
        };
        let state = self
            .change(name, |state| {
                let state = state.ok_or_else(unavailable)?;
                if let Some(Status::Published {
                    sealed_segment_end: prior,
                    ..
                }) = state.publication_status(operation)?
                {
                    return if prior == Some(sealed_segment_end) {
                        Ok(None)
                    } else {
                        Err(conflict())
                    };
                }
                let mut pending = state.pending(operation)?;
                if !state.grants_closed
                    || pending.intent.loss_policy != LossPolicy::Lossless
                    || state.destination_cell() != source_cell
                {
                    return Err(conflict());
                }
                if let Some(prior) = pending.seal.end() {
                    return if prior == sealed_segment_end { Ok(None) } else { Err(conflict()) };
                }
                pending.seal = sealed;
                let mut next = state.clone();
                next.recovery = Some(pending);
                Ok(Some(next))
            })
            .await?;
        self.recovery_status_at(name, &state, operation)
    }

    pub(crate) async fn publish_recovery(
        &self,
        name: &str,
        operation: Operation,
    ) -> Result<Status> {
        self.access.require_operator()?;
        let (_, frozen) = self.read_record(name).await?;
        let (frozen, _) = frozen.ok_or_else(unavailable)?;
        if let Some(status) = frozen.publication_status(operation)? {
            return Ok(status);
        }
        let pending = frozen.pending(operation)?;
        if !frozen.grants_closed {
            return Err(conflict());
        }
        let installation = pending.installation.ok_or_else(|| {
            Anomaly::incorrect(
                "rtdb/activation-installation-required",
                "Recovery requires a verified installation recorded by the authority",
            )
        })?;
        if !installation.valid_authentication(operation.predecessor, frozen.installation_anchor()) {
            return Err(conflict());
        }
        if !frozen.keeps_lineage_floor(Lsn(installation.source_cut.lsn)) {
            return Err(below_lineage_floor());
        }
        let ranked_closure = frozen.require_ranked_closure()?;
        let successor = self.candidate(name, pending.intent)?;
        let successor_binding = Binding {
            incarnation: successor,
            revision: operation.predecessor.revision.checked_add(1).ok_or_else(conflict)?,
        };
        let segment = installation.authentication.map(|Authentication { source, .. }| rtdb_lineage::LineageSegment {
            authority: self.identity,
            database: name.to_owned(),
            predecessor: operation.predecessor,
            successor: successor_binding,
            source,
            previous: frozen.publication.as_ref().and_then(|prior| prior.segment.as_ref()).map(|segment| segment.digest()),
        });
        if segment.as_ref().is_some_and(|segment| !segment.valid()) { return Err(conflict()); }
        let publication = Publication {
            operation: operation.operation_id,
            predecessor: operation.predecessor,
            manifest_digest: installation.manifest_digest,
            destination_cell: pending.intent.destination_cell,
            recovery: Some(Completed {
                ranked_closure,
                loss_policy: pending.intent.loss_policy,
                source_cut: installation.source_cut,
                sealed_segment_end: pending.seal.end(),
                key_hold: installation.key_hold,
                hold: installation.hold,
                objects_sha256: installation.objects_sha256,
                anchor: installation.authentication.map(|authentication| authentication.anchor),
                source: installation.source,
            }),
            segment,
        };
        clock::wait_out(
            self.clock.as_ref(),
            clock::drain_window(frozen.grants_end.is_some()),
        )
        .await?;
        let state = self
            .change(name, |state| {
                let state = state.ok_or_else(unavailable)?;
                if state.already_published(&publication, successor)? {
                    return Ok(None);
                }
                if state.pending(operation)? != pending
                    || state.require_ranked_closure()? != ranked_closure
                {
                    return Err(conflict());
                }
                Ok(Some(self.install_binding(name, state, &publication, successor)?))
            })
            .await?;
        self.recovery_status_at(name, &state, operation)
    }

    fn candidate(&self, name: &str, intent: Intent) -> Result<Uuid> {
        self.successor_incarnation_in_cell(
            name,
            intent.operation.predecessor,
            intent.operation.operation_id,
            intent.destination_cell,
        )
    }
}

fn below_lineage_floor() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/lineage-floor",
        "The recovery cut ends before the lineage floor already published for this incarnation. Restore a backup through the floor.",
    )
}

async fn seal_predecessor(source: &dyn Journal, operation: Operation) -> Result<SealReceipt> {
    let stream = StreamId(operation.predecessor.incarnation.as_u128());
    source
        .require_immutable(stream)
        .await
        .map_err(journal_error)?;
    let mut identity = Sha256::new();
    identity.update(b"rtdb.activation.source-seal.v1");
    identity.update(operation.predecessor.incarnation.as_bytes());
    identity.update(operation.predecessor.revision.to_be_bytes());
    identity.update(operation.operation_id.as_bytes());
    let digest = identity.finalize();
    let session = WriterSessionId(u128::from_be_bytes(digest[..16].try_into().unwrap()));
    let mut expected = Epoch(0);
    for _ in 0..super::ATTEMPTS {
        match source.seal_session(stream, expected, session).await {
            Ok(receipt) => return checked_seal(receipt, stream, session),
            Err(JournalError::Fenced { current }) if current != expected => {
                // Reopen the original receipt after a crash following the source seal.
                if let Some(previous) = current.0.checked_sub(1) {
                    match source.seal_session(stream, Epoch(previous), session).await {
                        Ok(receipt) => return checked_seal(receipt, stream, session),
                        Err(JournalError::Fenced { .. }) => (),
                        Err(error) => return Err(journal_error(error)),
                    }
                }
                expected = current;
            }
            Err(error) => return Err(journal_error(error)),
        }
    }
    Err(unavailable())
}

fn checked_seal(receipt: SealReceipt, stream: StreamId, session: WriterSessionId) -> Result<SealReceipt> {
    if receipt.fence.stream != stream || receipt.fence.writer_session_id != session
        || receipt.fence.writer_epoch == Epoch(0) || receipt.sealed_head_lsn == Lsn(0)
    {
        return Err(conflict());
    }
    Ok(receipt)
}

/// Which source recovery restores from (`--source`, section 4.8).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum SourceChoice {
    /// Salvage first, the newest backup when salvage is not usable.
    #[default]
    Auto,
    Salvage,
    Backup,
}

impl SourceChoice {
    pub(crate) fn parse(value: &str) -> Result<Self> {
        match value {
            "auto" => Ok(Self::Auto),
            "salvage" => Ok(Self::Salvage),
            "backup" => Ok(Self::Backup),
            _ => Err(Anomaly::incorrect("rtdb/recovery-source", "--source is auto, salvage or backup")),
        }
    }

    /// The install input of the chosen source. `lineage_floor` is the end of
    /// the cut the serving incarnation published (R4), and `backup` yields the
    /// newest portable backup, verified.
    ///
    /// Salvage that is merely unusable (no survivor, an unverifiable cut, an
    /// unreadable base, a cut below the floor, an unreachable keeper) falls
    /// back to the backup under `Auto`. A fault (`rtdb/recovery-source-conflict`,
    /// `rtdb/salvage-records`, a journal regression) never does. If neither
    /// source verifies, nothing installs.
    pub(crate) async fn choose(
        self,
        lineage_floor: Lsn,
        salvage: impl AsyncFnOnce(Lsn) -> Result<SalvagedBackup>,
        backup: impl AsyncFnOnce() -> Result<VerifiedBackup>,
    ) -> Result<Chosen> {
        let unusable = match self {
            Self::Backup => return Self::newest(lineage_floor, backup).await,
            Self::Salvage => return Self::salvaged(lineage_floor, salvage).await,
            Self::Auto => match Self::salvaged(lineage_floor, salvage).await {
                Err(error) if error.is_unusable_salvage() => error,
                chosen => return chosen,
            },
        };
        Self::newest(lineage_floor, backup).await.map_err(|error| match error.code.as_str() {
            "rtdb/lineage-floor" => error,
            _ => Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb/recovery-no-verifiable-cut",
                format!(
                    "Neither source verifies. Salvage: {} ({}). Backup: {} ({})",
                    unusable.code,
                    unusable.message.as_deref().unwrap_or(""),
                    error.code,
                    error.message.as_deref().unwrap_or(""),
                ),
            ),
        })
    }

    async fn salvaged(lineage_floor: Lsn, salvage: impl AsyncFnOnce(Lsn) -> Result<SalvagedBackup>) -> Result<Chosen> {
        let salvaged = salvage(lineage_floor).await?;
        let source = InstallationSource::Salvage {
            keeper: Uuid::from_u128(salvaged.keeper().keeper().0),
            cut: SalvagedCut { end: salvaged.cut().end(), root: salvaged.cut().root() },
        };
        Ok(Chosen { backup: salvaged.into_backup(), source })
    }

    async fn newest(lineage_floor: Lsn, backup: impl AsyncFnOnce() -> Result<VerifiedBackup>) -> Result<Chosen> {
        let backup = backup().await?;
        if backup.source_lsn() < lineage_floor {
            return Err(below_lineage_floor());
        }
        Ok(Chosen { backup, source: InstallationSource::Backup })
    }
}

trait SalvageOutcome {
    /// Whether salvage failed without contradicting a certified prefix.
    fn is_unusable_salvage(&self) -> bool;
}

impl SalvageOutcome for Anomaly {
    fn is_unusable_salvage(&self) -> bool {
        matches!(self.code.as_str(), "rtdb/salvage-no-survivor" | "rtdb/salvage-cut" | "rtdb/salvage-base" | "rtdb/lineage-floor")
            || self.category == AnomalyCategory::Unavailable
    }
}

/// The install input recovery chose and where it came from.
pub(crate) struct Chosen {
    pub(crate) backup: VerifiedBackup,
    pub(crate) source: InstallationSource,
}

/// The recovery's source: an installation the authority already recorded, or a
/// fresh choice to install.
pub(crate) enum Selection {
    Recorded(Installation),
    Chosen(Chosen),
}

impl ActivationAuthority {
    /// Picks the source of `operation`'s installation. A retry reaches the
    /// installation the authority recorded first, even when a later salvage
    /// would read a higher cut. Only an `AcceptUnknownTail` recovery chooses:
    /// a lossless one installs the cut its seal committed.
    pub(crate) async fn choose_recovery_source(
        &self,
        name: &str,
        operation: Operation,
        choice: SourceChoice,
        salvage: &SalvageSource<'_>,
        backup: impl AsyncFnOnce() -> Result<VerifiedBackup>,
    ) -> Result<Selection> {
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        match self.recovery_status_at(name, &state, operation)? {
            Status::Published { installation, .. } => return Ok(Selection::Recorded(installation)),
            Status::Pending { installation: Some(installation), .. } => return Ok(Selection::Recorded(installation)),
            Status::Pending { intent, .. } if intent.loss_policy != LossPolicy::AcceptUnknownTail => return Err(conflict()),
            Status::Pending { .. } => (),
        }
        let floor = state.floor.as_ref().map_or(Lsn(0), |floor| floor.end());
        choice.choose(floor, async |floor| SalvagedBackup::collect(salvage, floor).await, backup).await.map(Selection::Chosen)
    }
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
    use super::super::testing::{self, Control};
    use super::*;
    use bytes::Bytes;
    use std::{sync::Arc, time::Duration};
    use stream_logkeeper::stream::consensus::{CLUSTER_VERSION_CURRENT, testing::LocalCluster};

    fn recorded_installation() -> serde_json::Value {
        let head = rtdb_stream_journal::authenticated::Head {
            catalog: Uuid::from_u128(1),
            stream: StreamId(2),
            size: 3,
            root: [4; 32],
            timestamp_micros: 5,
            authority_sha256: [6; 32],
        };
        serde_json::json!({
            "manifest_digest": Some([7u8; 32]),
            "source_cut": SourceCut { lsn: 3, position: 1, system_time: 8 },
            "source_head": AuthenticatedCut { head, catalog_root: rtdb_db::CatalogRoot([9; 32]) },
            "installation_anchor": InstallationAnchor {
                catalog: Uuid::from_u128(10), catalog_root: rtdb_db::CatalogRoot([11; 32]), position: Lsn(12),
            },
            "source": InstallationSource::Backup,
        })
    }

    #[test]
    fn published_recovery_repeats_its_segments_source_cut() {
        let installation = recorded_installation();
        let source: AuthenticatedCut = serde_json::from_value(installation["source_head"].clone()).unwrap();
        let segment = LineageSegment {
            authority: Uuid::from_u128(13),
            database: "xtdb".into(),
            predecessor: Binding { incarnation: Uuid::from_u128(2), revision: 1 },
            successor: Binding { incarnation: Uuid::from_u128(14), revision: 2 },
            source,
            previous: None,
        };
        let recorded = serde_json::json!({
            "operation": Uuid::from_u128(15),
            "predecessor": segment.predecessor,
            "manifest_digest": installation["manifest_digest"],
            "recovery": {
                "loss_policy": "lossless",
                "source_cut": installation["source_cut"],
                "final_source_lsn": 3,
                "source_head": source,
                "installation_anchor": installation["installation_anchor"],
                "source": installation["source"],
            },
            "segment": segment,
        });
        let publication: Publication = serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(serde_json::to_value(&publication.installation().unwrap()).unwrap(), installation);
        assert_eq!(serde_json::to_value(&publication).unwrap(), recorded);

        let mut diverged = recorded.clone();
        diverged["recovery"]["source_head"]["catalog_root"] = serde_json::to_value([16u8; 32]).unwrap();
        assert!(serde_json::from_value::<Publication>(diverged).is_err());
        let mut unpaired = recorded;
        unpaired["recovery"].as_object_mut().unwrap().remove("installation_anchor");
        assert!(serde_json::from_value::<Publication>(unpaired).is_err());
    }

    #[test]
    fn pending_recovery_seals_at_its_heads_end() {
        let installation = recorded_installation();
        let intent = Intent {
            operation: Operation { predecessor: Binding { incarnation: Uuid::from_u128(2), revision: 1 }, operation_id: Uuid::from_u128(3) },
            destination_cell: None,
            loss_policy: LossPolicy::Lossless,
        };
        let recorded = serde_json::json!({
            "intent": intent,
            "installation": null,
            "final_source_lsn": 3,
            "sealed_head": installation["source_head"],
        });
        let pending: Pending = serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(pending.seal.end(), Some(Lsn(3)));
        assert!(pending.seal.cut().is_some());
        assert_eq!(serde_json::to_value(pending).unwrap(), recorded);

        let mut unsealed = recorded.clone();
        unsealed["final_source_lsn"] = serde_json::Value::Null;
        unsealed.as_object_mut().unwrap().remove("sealed_head");
        assert_eq!(serde_json::from_value::<Pending>(unsealed).unwrap().seal, SourceSeal::Unsealed);
        for end in [serde_json::Value::Null, serde_json::json!(4)] {
            let mut misplaced = recorded.clone();
            misplaced["final_source_lsn"] = end;
            assert!(serde_json::from_value::<Pending>(misplaced).is_err());
        }
    }

    #[test]
    fn recorded_installation_pairs_its_source_cut_with_its_anchor() {
        let recorded = recorded_installation();
        let installation: Installation = serde_json::from_value(recorded.clone()).unwrap();
        assert!(installation.authentication.is_some());
        assert_eq!(serde_json::to_value(installation).unwrap(), recorded);
        for field in ["source_head", "installation_anchor"] {
            let mut unpaired = recorded.clone();
            unpaired.as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<Installation>(unpaired).is_err(), "{field}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lineage_floor_settles_a_serving_incarnation_and_binds_later_cuts() {
        use std::{collections::BTreeSet, net::Ipv4Addr};
        use rtdb_crypt::FileKms;
        use rtdb_db::{ActivationScope, MultiDatabase, MultiOptions, Role};
        use rtdb_node::{Clock, SystemClock};
        use rtdb_storage::MemoryStore;
        use rtdb_tx::transact::Transact;
        use rtdb_lineage::{Authorization, ControlStream, Published, Settlement, verify_settlement};

        const NAME: &str = "floor";
        const PRINCIPAL: &str = "urn:logkeeper:client:lineage-floor";
        let control = Control::start().await;
        let source = LocalCluster::start_authenticated(&[PRINCIPAL]).await.unwrap();
        let source_journal = Arc::new(source.journal(PRINCIPAL, &source.journal_config(64 << 20, 4 << 20)).unwrap());
        source_journal.finalize_version(CLUSTER_VERSION_CURRENT).await.unwrap();
        let source_root = source.catalog_root().unwrap();
        let identity = Uuid::new_v4();
        let authority = control.authority(identity).await;
        let anchor = control.anchor();

        let directory = tempfile::tempdir().unwrap();
        let vault = directory.path().join("source");
        FileKms::create_directory(&vault).unwrap();
        let keys = Arc::new(FileKms::open(&vault, || SystemClock.now().0).unwrap());
        let node = Ipv4Addr::LOCALHOST.into();
        let binding = authority.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
        let control_stream = authority.commissioning_stream_id(NAME).await.unwrap();
        let control_at = ControlStream { stream: control_stream, anchor: &anchor };
        let mut database = MultiDatabase::new(
            MultiOptions { database: binding.incarnation, stream: rtdb_db::legacy_stream(binding.incarnation), node, lease_micros: 60_000_000, drift_micros: 0 },
            source_journal.clone(), Arc::new(MemoryStore::default()), keys, Arc::new(|| SystemClock.now()),
        ).unwrap().with_immutable_journal().with_authenticated_journal(source_journal.clone(), rtdb_db::NewStream::Authenticated)
            .with_activation_scope(ActivationScope::new(identity, NAME).unwrap()).unwrap();
        database.create().await.unwrap();
        assert!(matches!(database.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        database.transact(&Transact {
            custody_request_digest: None, request_memory: None, key: vec![7; 16], require: vec![],
            window: Default::default(), guards: vec![], requires: vec![], otherwise: vec![], ops: vec![],
        }).await.unwrap();

        let through = source_journal.head(StreamId(binding.incarnation.as_u128())).await.unwrap();
        let proof = authority.publish_lineage_floor(NAME, binding, &source_journal, through).await.unwrap();
        let stream = StreamId(binding.incarnation.as_u128());
        let Published::Open(floor) = proof.published(identity, NAME, control_at, Some(stream)).unwrap()
            else { panic!("expected an open lineage floor") };
        assert_eq!(floor.binding, binding);
        assert_eq!(floor.end(), through);
        assert_eq!(authority.publish_lineage_floor(NAME, binding, &source_journal, Lsn(through.0 - 1)).await.unwrap()
            .published(identity, NAME, control_at, Some(stream)).unwrap(), Published::Open(floor.clone()));

        let at = floor.end();
        let inclusion = source_journal.inclusion(stream, at, Some(at.0)).await.unwrap();
        let committed = inclusion.verify(source_root).unwrap();
        let authorization = Authorization {
            catalog: floor.source.head.catalog,
            stream,
            writer_epoch: committed.writer_epoch,
            at,
            payload_sha256: [9; 32],
            timing: rtdb_stream_journal::authenticated::Timing {
                exclusive_cutoff_micros: i64::MAX,
                receiver_certificate_sha256: [8; 32],
            },
        };
        let settle = |authorization, inclusion| verify_settlement(
            identity, NAME, control_at, source_root, authorization, Some(&proof), inclusion,
        ).unwrap();
        assert_eq!(settle(authorization, Some(&inclusion)), Settlement::Release);
        assert_eq!(settle(Authorization { at: Lsn(at.0 + 1), ..authorization }, None), Settlement::Pending);

        let (_, state) = authority.read(NAME).await.unwrap();
        let state = state.unwrap();
        assert!(state.keeps_lineage_floor(at));
        assert!(!state.keeps_lineage_floor(Lsn(at.0 - 1)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lineage_database_names_an_unauthenticated_application_catalog() {
        use rtdb_crypt::FileKms;
        use rtdb_db::{MultiDatabase, MultiOptions};
        use rtdb_node::{Clock, SystemClock};
        use rtdb_storage::MemoryStore;

        const PRINCIPAL: &str = "urn:logkeeper:client:lineage-legacy-application";
        let keepers = LocalCluster::start_replicated_catalog(&[PRINCIPAL]).await.unwrap();
        let journal = Arc::new(keepers.journal(PRINCIPAL, &keepers.journal_config(64 << 20, 4 << 20)).unwrap());
        journal.finalize_version(CLUSTER_VERSION_CURRENT).await.unwrap();
        let directory = tempfile::tempdir().unwrap();
        let vault = directory.path().join("keys");
        FileKms::create_directory(&vault).unwrap();
        let keys = Arc::new(FileKms::open(&vault, || SystemClock.now().0).unwrap());
        let unbound = Uuid::new_v4();
        let database = MultiDatabase::new(
            MultiOptions { database: unbound, stream: rtdb_db::legacy_stream(unbound), node: std::net::Ipv4Addr::LOCALHOST.into(), lease_micros: 60_000_000, drift_micros: 0 },
            journal.clone(), Arc::new(MemoryStore::default()), keys, Arc::new(|| SystemClock.now()),
        ).unwrap().with_immutable_journal().with_authenticated_journal(journal, rtdb_db::NewStream::Authenticated);
        assert_eq!(database.create().await.unwrap_err().code, "rtdb/lineage-application-catalog");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lineage_recovery_publishes_a_cut_after_source_loss_and_proves_it_from_the_control_history() {
        use std::{collections::BTreeSet, net::Ipv4Addr};
        use rtdb_crypt::FileKms;
        use rtdb_db::{ActivationScope, MultiDatabase, MultiOptions, PortableBackup, Role};
        use rtdb_lineage::ControlStream;
        use rtdb_node::{Clock, SystemClock};
        use rtdb_storage::MemoryStore;

        const NAME: &str = "lineage";
        const PRINCIPAL: &str = "urn:logkeeper:client:lineage-recovery";
        let control = Control::start().await;
        let mut source = LocalCluster::start_authenticated(&[PRINCIPAL]).await.unwrap();
        let mut destination = LocalCluster::start_authenticated(&[PRINCIPAL]).await.unwrap();
        let open = |cluster: &LocalCluster| {
            Arc::new(cluster.journal(PRINCIPAL, &cluster.journal_config(64 << 20, 4 << 20)).unwrap())
        };
        let source_journal = open(&source);
        let destination_journal = open(&destination);
        for journal in [&source_journal, &destination_journal] {
            journal.finalize_version(CLUSTER_VERSION_CURRENT).await.unwrap();
        }
        let source_root = source_journal.catalog_history().await.unwrap().genesis.root();
        let identity = Uuid::new_v4();
        let authority = testing::fast(control.authority(identity).await);
        let anchor = control.anchor();

        let directory = tempfile::tempdir().unwrap();
        let vault = |name| {
            let path = directory.path().join(name);
            FileKms::create_directory(&path).unwrap();
            Arc::new(FileKms::open(&path, || SystemClock.now().0).unwrap())
        };
        let source_vault = vault("source");
        let destination_vault = vault("destination");
        let node = Ipv4Addr::LOCALHOST.into();
        let scope = ActivationScope::new(identity, NAME).unwrap();
        let database = |incarnation, journal: Arc<ConsensusJournal>, keys: Arc<FileKms>| {
            MultiDatabase::new(
                MultiOptions { database: incarnation, stream: rtdb_db::legacy_stream(incarnation), node, lease_micros: 60_000_000, drift_micros: 0 },
                journal.clone(), Arc::new(MemoryStore::default()), keys, Arc::new(|| SystemClock.now()),
            ).unwrap().with_immutable_journal().with_authenticated_journal(journal, rtdb_db::NewStream::Authenticated)
                .with_activation_scope(scope).unwrap()
        };
        let predecessor = authority.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
        let mut original = database(predecessor.incarnation, source_journal, source_vault.clone());
        original.create().await.unwrap();
        assert!(matches!(original.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        let backup = original.portable_backup().await.unwrap().into_bytes();
        drop(original);
        source.shutdown().await.unwrap();

        let operation = Operation { predecessor, operation_id: Uuid::new_v4() };
        let intent = Intent { operation, destination_cell: None, loss_policy: LossPolicy::AcceptUnknownTail };
        let Status::Pending { candidate, .. } = authority.begin_recovery(NAME, intent, None).await.unwrap()
            else { panic!("expected a pending recovery") };
        let mut successor = database(candidate, destination_journal, destination_vault.clone());
        successor.create().await.unwrap();
        assert!(matches!(successor.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        let before_restore = successor.portable_backup().await.unwrap().into_bytes();
        let verified = PortableBackup::verify(&backup, source_vault).await.unwrap();
        let mut detached = verified.lineage_proof_bytes(&backup).unwrap().unwrap();
        let archive = rtdb_stream_journal::authenticated::Archive::read_from(&mut detached).unwrap();
        assert!(detached.is_empty());
        assert_eq!(archive.signed_head.head, verified.authenticated_cut().unwrap().head);
        archive.inclusion(verified.source_lsn()).unwrap().verify(source_root).unwrap();
        let mut different_backup = backup.clone();
        *different_backup.last_mut().unwrap() ^= 1;
        assert!(verified.lineage_proof_bytes(&different_backup).is_err());
        let installed = successor.install_portable_backup(verified).await.unwrap();
        let ready = VerifiedSuccessor::from_installation(&installed);
        for incomplete in [
            VerifiedSuccessor { source_head: None, ..ready },
            VerifiedSuccessor { installation_anchor: None, ..ready },
        ] {
            assert_eq!(authority.record_recovery_installation(NAME, operation, incomplete).await.unwrap_err().code,
                "rtdb/activation-conflict");
        }
        authority.record_recovery_installation(NAME, operation, ready).await.unwrap();
        authority.freeze_recovery(NAME, operation).await.unwrap();
        let Status::Published { binding, .. } = authority.publish_recovery(NAME, operation).await.unwrap()
            else { panic!("expected a published recovery") };
        let proof = authority.lineage_publication_proof(NAME, predecessor).await.unwrap();

        let next = Operation { predecessor: binding, operation_id: Uuid::new_v4() };
        let Status::Pending { candidate, .. } = authority.begin_recovery(NAME, Intent { operation: next, ..intent }, None).await.unwrap()
            else { panic!("expected a second pending recovery") };
        let before_restore = PortableBackup::verify(&before_restore, destination_vault).await.unwrap();
        assert_eq!(authority.record_recovery_installation(NAME, next, VerifiedSuccessor {
            predecessor: binding.incarnation,
            successor: candidate,
            manifest_digest: before_restore.manifest_sha256(),
            source_head: before_restore.authenticated_cut(),
            source_cut: SourceCut {
                lsn: before_restore.source_lsn().0,
                position: before_restore.source_basis().position(),
                system_time: before_restore.source_system_time().0,
            },
            ..ready
        }).await.unwrap_err().code, "rtdb/activation-conflict");

        // The control stream is never trimmed: the record that published the
        // first recovery is still in it, and its proof is the same later.
        let stream = authority.commissioning_stream_id(NAME).await.unwrap();
        let at = proof.control_inclusion.verify(&anchor).unwrap().at;
        let kept = authority.control.read(stream, at, 1, Duration::ZERO).await.unwrap();
        assert_eq!(kept.records, vec![(at, Bytes::from(proof.control_record.clone()))]);
        let archived = authority.lineage_publication_proof(NAME, predecessor).await.unwrap();
        assert_eq!(proof.control_record, archived.control_record);
        assert_eq!(at, archived.control_inclusion.verify(&anchor).unwrap().at);
        destination.shutdown().await.unwrap();

        let segment = archived.verify(identity, NAME, ControlStream { stream, anchor: &anchor }).unwrap();
        assert_eq!(segment.successor, binding);
        let application = PortableBackup::lineage_archive(&backup, source_root).unwrap().unwrap();
        assert_eq!(application.signed_head.head, segment.source.head);
        assert_eq!(application.inclusion(segment.end()).unwrap().verify(source_root).unwrap().at, segment.end());
    }

    /// Recovery custody is records in the candidate's own stream. The installer writes a
    /// `Hold` beside the restored checkpoint, the attester reads it and proves it included
    /// and writes nothing, the serving writer releases it once the authority publishes, and
    /// custody is over when a newer base replaces the restored one.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovery_custody_is_a_hold_the_attester_reads_and_the_serving_writer_releases() {
        use std::{collections::{BTreeMap, BTreeSet}, net::Ipv4Addr};
        use ring::signature::{Ed25519KeyPair, KeyPair};
        use rtdb_crypt::{FileKms, Generation, RecoveryKeyHold};
        use rtdb_db::{ActivationScope, MultiDatabase, MultiOptions, PortableBackup, Role};
        use rtdb_node::{Clock, SystemClock};
        use rtdb_storage::MemoryStore;
        use super::super::operator::{attest_database, attestation::{Attestation, Intent as Attested}};

        const NAME: &str = "custody";
        const PRINCIPAL: &str = "urn:logkeeper:client:recovery-custody";
        let control = Control::start().await;
        let mut source = LocalCluster::start_authenticated(&[PRINCIPAL]).await.unwrap();
        let mut destination = LocalCluster::start_authenticated(&[PRINCIPAL]).await.unwrap();
        let open = |cluster: &LocalCluster| {
            Arc::new(cluster.journal(PRINCIPAL, &cluster.journal_config(64 << 20, 4 << 20)).unwrap())
        };
        let (source_journal, destination_journal) = (open(&source), open(&destination));
        for journal in [&source_journal, &destination_journal] {
            journal.finalize_version(CLUSTER_VERSION_CURRENT).await.unwrap();
        }
        let identity = Uuid::new_v4();
        let cell = Uuid::new_v4();
        let fingerprint = [4; 32];
        let authority = testing::connected(testing::fast(control.authority(identity).await), fingerprint);

        let directory = tempfile::tempdir().unwrap();
        let vault = |name| {
            let path = directory.path().join(name);
            FileKms::create_directory(&path).unwrap();
            Arc::new(FileKms::open(&path, || SystemClock.now().0).unwrap())
        };
        let (source_vault, destination_vault) = (vault("source"), vault("destination"));
        let node = Ipv4Addr::LOCALHOST.into();
        let scope = ActivationScope::for_cell(identity, NAME, Some(cell)).unwrap();
        let store = Arc::new(MemoryStore::default());
        // Every handle on one candidate shares its object store, as one deployment does.
        let database = |incarnation, journal: Arc<ConsensusJournal>, keys: Arc<FileKms>, store: Arc<MemoryStore>| {
            MultiDatabase::new(
                MultiOptions { database: incarnation, stream: rtdb_db::legacy_stream(incarnation), node, lease_micros: 60_000_000, drift_micros: 0 },
                journal.clone(), store, keys, Arc::new(|| SystemClock.now()),
            ).unwrap().with_immutable_journal().with_authenticated_journal(journal, rtdb_db::NewStream::Authenticated)
                .with_activation_scope(scope).unwrap()
        };
        let predecessor = authority.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
        let mut original = database(predecessor.incarnation, source_journal, source_vault.clone(), Arc::new(MemoryStore::default()));
        original.create().await.unwrap();
        assert!(matches!(original.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        let backup = original.portable_backup().await.unwrap().into_bytes();
        drop(original);

        let signer = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
        let attestors: BTreeMap<Uuid, [u8; 32]> = BTreeMap::from([(cell, signer.public_key().as_ref().try_into().unwrap())]);
        let recover = |operation_id| {
            let operation = Operation { predecessor, operation_id };
            let intent = Intent { operation, destination_cell: Some(cell), loss_policy: LossPolicy::AcceptUnknownTail };
            let attested = Attested {
                authority_id: identity, database: NAME.into(), expected: predecessor, operation_id, cell: Some(cell),
            };
            (operation, intent, attested)
        };

        // An installer that wrote no hold leaves nothing for the attester to read, so it refuses.
        let (bare, bare_intent, bare_attested) = recover(Uuid::new_v4());
        let Status::Pending { candidate: bare_candidate, .. } = authority.begin_recovery(NAME, bare_intent, None).await.unwrap()
            else { panic!("expected a pending recovery") };
        let mut bare_successor = database(bare_candidate, destination_journal.clone(), destination_vault.clone(), store.clone());
        bare_successor.create().await.unwrap();
        assert!(matches!(bare_successor.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        let verified = PortableBackup::verify(&backup, source_vault.clone()).await.unwrap();
        let manifest = verified.manifest_sha256();
        bare_successor.install_portable_backup(verified).await.unwrap();
        assert_eq!(bare_successor.installed_hold().await.unwrap(), None);
        let bare_head = destination_journal.head(StreamId(bare_candidate.as_u128())).await.unwrap();
        let refused = attest_database(&mut bare_successor, bare_attested, manifest, &signer, Some(&authority)).await.unwrap_err();
        assert_eq!(refused.code, "rtdb/activation-journal-hold");
        assert_eq!(destination_journal.head(StreamId(bare_candidate.as_u128())).await.unwrap(), bare_head);
        drop(bare_successor);

        // The installer writes the `Hold` right after the restored checkpoint.
        let (operation, intent, attested) = recover(Uuid::new_v4());
        let Status::Pending { candidate, .. } = authority.begin_recovery(NAME, intent, Some(bare.operation_id)).await.unwrap()
            else { panic!("expected a pending recovery") };
        let stream = StreamId(candidate.as_u128());
        let mut successor = database(candidate, destination_journal.clone(), destination_vault.clone(), store.clone());
        successor.create().await.unwrap();
        assert!(matches!(successor.tick(&BTreeSet::from([node])).await.unwrap(), Role::Writer(_)));
        let key_hold = RecoveryKeyHold {
            authority: identity, authority_sha256: fingerprint, operation: operation.operation_id,
            generation: Generation { database: candidate, number: 1 }, installation_sha256: [11; 32],
        };
        let verified = PortableBackup::verify(&backup, source_vault.clone()).await.unwrap();
        let installed = successor.install_portable_backup_holding_key(verified, key_hold).await.unwrap();
        let head = destination_journal.head(stream).await.unwrap();

        // The attester has reader credentials only: it reads the hold, proves it, and writes nothing.
        let mut attester = database(candidate, destination_journal.clone(), destination_vault.clone(), store.clone());
        let attestation = attest_database(&mut attester, attested.clone(), manifest, &signer, Some(&authority)).await.unwrap();
        assert_eq!(destination_journal.head(stream).await.unwrap(), head);
        let hold = attester.installed_hold().await.unwrap().unwrap();
        assert_eq!(hold.id, operation.operation_id);
        assert_eq!(hold.at, Lsn(hold.checkpoint.at.0 + 1));
        assert!(!attester.hold_released(&hold).await.unwrap());
        assert_eq!(attestation.held_journal().unwrap(), hold);
        let wrong_operation = Attested { operation_id: Uuid::new_v4(), ..attested.clone() };
        assert_eq!(attest_database(&mut attester, wrong_operation, manifest, &signer, Some(&authority)).await.unwrap_err().code,
            "rtdb/activation-journal-hold");
        drop(attester);

        // The attestation names the hold, and the authority records it with the installation.
        let verified = attestation.verify(&attested, manifest, &attestors).unwrap();
        assert_eq!(verified.hold, Some(hold));
        let mut unheld = serde_json::to_value(&attestation).unwrap();
        unheld["evidence"].as_object_mut().unwrap().remove("hold");
        let unheld: Attestation = serde_json::from_value(unheld).unwrap();
        assert!(unheld.verify(&attested, manifest, &attestors).is_err(), "a hold is signed");
        assert_eq!(installed.source_lsn().0, verified.source_cut.lsn);
        authority.record_recovery_installation(NAME, operation, verified).await.unwrap();
        authority.freeze_recovery(NAME, operation).await.unwrap();
        assert_eq!(authority.published_recovery(NAME, candidate).await.unwrap(), None);
        let Status::Published { binding, installation, .. } = authority.publish_recovery(NAME, operation).await.unwrap()
            else { panic!("expected a published recovery") };
        assert_eq!(installation.hold, Some(hold));
        assert_eq!(binding.incarnation, candidate);
        assert_eq!(authority.published_recovery(NAME, candidate).await.unwrap(), Some(operation.operation_id));
        assert_eq!(authority.published_recovery(NAME, predecessor.incarnation).await.unwrap(), None);

        // The serving writer holds the restored checkpoint until it releases the hold,
        // and custody is over only once a newer base replaces the restored one.
        assert_eq!(successor.checkpoint(Vec::new()).await.unwrap_err().code, "rtdb/journal-held");
        assert!(!successor.hold_released(&hold).await.unwrap());
        assert!(successor.release_journal_hold(*operation.operation_id.as_bytes()).await.unwrap());
        assert!(!successor.release_journal_hold(*operation.operation_id.as_bytes()).await.unwrap());
        assert!(!successor.hold_released(&hold).await.unwrap(), "released, but the restored checkpoint is still the base");
        successor.checkpoint(Vec::new()).await.unwrap();
        assert!(successor.hold_released(&hold).await.unwrap());
        assert_eq!(successor.installed_hold().await.unwrap(), None);

        // A reader of the released journal sees the same, from the floor alone.
        let mut reader = database(candidate, destination_journal, destination_vault, store);
        assert!(reader.hold_released(&hold).await.unwrap());
        destination.shutdown().await.unwrap();
        source.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lossless_recovery_seals_source_before_accepting_cut() {
        const PRINCIPAL: &str = "urn:logkeeper:client:lossless-recovery";
        let mut keepers = LocalCluster::start_authenticated(&[PRINCIPAL])
            .await
            .unwrap();
        let config = keepers.journal_config(64 << 20, 4 << 20);
        let journal = keepers.journal(PRINCIPAL, &config).unwrap();
        journal
            .client()
            .finalize_version(CLUSTER_VERSION_CURRENT)
            .await
            .unwrap();
        let control = Control::start().await;
        let identity = Uuid::new_v4();
        let authority = testing::fast(control.authority(identity).await);

        let predecessor = authority.bootstrap("xtdb", Uuid::new_v4()).await.unwrap();
        let stream = StreamId(predecessor.incarnation.as_u128());
        journal.create_authenticated(stream).await.unwrap();
        let writer = journal
            .seal_session(stream, Epoch(0), WriterSessionId(1))
            .await
            .unwrap();
        journal
            .append_session_batch(writer.fence, Lsn(1), vec![Bytes::from_static(b"first")])
            .await
            .unwrap();

        let operation = Operation {
            predecessor,
            operation_id: Uuid::from_u128(writer.fence.writer_session_id.0),
        };
        let intent = Intent {
            operation,
            destination_cell: None,
            loss_policy: LossPolicy::Lossless,
        };
        let candidate = match authority
            .begin_recovery("xtdb", intent, None)
            .await
            .unwrap()
        {
            Status::Pending { candidate, .. } => candidate,
            other => panic!("expected a pending recovery, got {other:?}"),
        };
        let installed = |lsn, cut: Option<AuthenticatedCut>| {
            // The anchor commits the installation in the destination's catalog,
            // which is not the source's, and later cuts must lie within it.
            let (fabricated, anchor) = testing::authenticated(predecessor.incarnation, lsn);
            let source = cut.unwrap_or(fabricated);
            VerifiedSuccessor {
                predecessor: predecessor.incarnation,
                successor: candidate,
                manifest_digest: [7; 32],
                destination_cell: None,
                key_hold: None,
                hold: None,
                objects_sha256: None,
                source_head: Some(source),
                installation_anchor: Some(anchor),
                activation_scope: Some(rtdb_db::ActivationScope::new(identity, "xtdb").unwrap()),
                source_cut: SourceCut {
                    lsn,
                    position: 1,
                    system_time: 2,
                },
                source: InstallationSource::Backup,
            }
        };
        // A lossless recovery accepts only the cut its seal committed.
        assert_eq!(
            authority
                .record_recovery_installation("xtdb", operation, installed(1, None))
                .await
                .unwrap_err()
                .code,
            "rtdb/activation-conflict"
        );
        assert_eq!(
            authority
                .seal_recovery_source("xtdb", operation, &journal, None, &journal)
                .await
                .unwrap_err()
                .code,
            "rtdb/activation-conflict"
        );
        authority.freeze_recovery("xtdb", operation).await.unwrap();
        assert_eq!(
            authority
                .publish_recovery("xtdb", operation)
                .await
                .unwrap_err()
                .code,
            "rtdb/activation-installation-required"
        );
        // An admitted write can settle during the freeze window before the independent seal.
        journal
            .append_session_batch(writer.fence, Lsn(2), vec![Bytes::from_static(b"last")])
            .await
            .unwrap();
        let sealed = authority
            .seal_recovery_source("xtdb", operation, &journal, None, &journal)
            .await
            .unwrap();
        assert!(matches!(
            sealed,
            Status::Pending {
                sealed_segment_end: Some(Lsn(2)),
                ..
            }
        ));
        let late = journal
            .append_session_batch(writer.fence, Lsn(3), vec![Bytes::from_static(b"late")])
            .await;
        // An authenticated stream refuses the sealed writer's append with
        // `Unavailable` where a plain one says `Fenced`. Either way nothing commits.
        assert!(matches!(late, Err(JournalError::Fenced { .. } | JournalError::Unavailable)), "{late:?}");
        assert_eq!(journal.head(stream).await.unwrap(), Lsn(2));
        assert_eq!(
            authority
                .record_recovery_installation("xtdb", operation, installed(1, None))
                .await
                .unwrap_err()
                .code,
            "rtdb/activation-conflict"
        );
        let (head, certification) = journal.authenticated_head(stream, Some(2)).await.unwrap();
        let sealed_cut = AuthenticatedCut { head: head.head, catalog_root: certification.history.genesis.root() };

        let replacement = Operation {
            operation_id: Uuid::new_v4(),
            ..operation
        };
        let replacement_intent = Intent {
            operation: replacement,
            ..intent
        };
        let replacement_candidate = match authority
            .begin_recovery("xtdb", replacement_intent, Some(operation.operation_id))
            .await
            .unwrap()
        {
            Status::Pending {
                candidate,
                grants_closed: true,
                sealed_segment_end: Some(Lsn(2)),
                ..
            } => candidate,
            other => panic!("expected the sealed cut to survive supersession, got {other:?}"),
        };
        assert_eq!(
            authority
                .recovery_status("xtdb", operation)
                .await
                .unwrap_err()
                .code,
            "rtdb/activation-conflict"
        );
        let exact = VerifiedSuccessor {
            successor: replacement_candidate,
            ..installed(2, Some(sealed_cut))
        };
        let staged = authority
            .record_recovery_installation("xtdb", replacement, exact)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(authority.recovery_status_for_predecessor("xtdb", predecessor).await.unwrap()).unwrap(),
            serde_json::to_value(staged).unwrap(),
        );
        let published = authority
            .publish_recovery("xtdb", replacement)
            .await
            .unwrap();
        assert!(matches!(
            published,
            Status::Published { binding, sealed_segment_end: Some(Lsn(2)), .. }
                if binding.incarnation == replacement_candidate
        ));
        assert!(matches!(
            authority
                .publish_recovery("xtdb", replacement)
                .await
                .unwrap(),
            Status::Published {
                sealed_segment_end: Some(Lsn(2)),
                ..
            }
        ));
        let published = serde_json::to_value(published).unwrap();
        assert_eq!(
            serde_json::to_value(authority.recovery_status_for_predecessor("xtdb", predecessor).await.unwrap()).unwrap(),
            published,
        );
        #[cfg(unix)]
        {
            let current = authority.binding("xtdb").await.unwrap();
            let operation_after = Operation { predecessor: current, operation_id: Uuid::new_v4() };
            let intent_after = Intent {
                operation: operation_after, destination_cell: None, loss_policy: LossPolicy::AcceptUnknownTail,
            };
            let Status::Pending { candidate: successor, .. } =
                authority.begin_recovery("xtdb", intent_after, None).await.unwrap()
            else { panic!("expected recovery to start from the published successor"); };
            authority.record_recovery_installation(
                "xtdb", operation_after, testing::installed(&authority, "xtdb", current, successor, 3),
            ).await.unwrap();
            authority.freeze_recovery("xtdb", operation_after).await.unwrap();
            authority.publish_recovery("xtdb", operation_after).await.unwrap();

            let reopened = control.reader(identity).await;
            assert_eq!(
                serde_json::to_value(reopened.recovery_status_for_predecessor("xtdb", predecessor).await.unwrap()).unwrap(),
                published,
            );
            assert_eq!(
                reopened.recovery_status("xtdb", replacement).await.unwrap_err().code,
                "rtdb/activation-conflict",
            );
            for wrong in [
                Binding { incarnation: Uuid::new_v4(), ..predecessor },
                Binding { revision: predecessor.revision + 1, ..predecessor },
            ] {
                assert_eq!(
                    reopened.recovery_status_for_predecessor("xtdb", wrong).await.unwrap_err().code,
                    "rtdb/activation-conflict",
                );
            }
            assert!(matches!(
                reopened.require_custody_release("xtdb", operation, None, candidate).await.unwrap(),
                CustodySettlement::Abandoned
            ));
            assert!(matches!(
                reopened.require_custody_release("xtdb", replacement, None, replacement_candidate).await.unwrap(),
                CustodySettlement::Published(installation) if installation.source_cut.lsn == 2
            ));
            let untaken = Operation {
                predecessor: Binding { incarnation: Uuid::new_v4(), revision: predecessor.revision },
                ..operation
            };
            let unknown = reopened.successor_incarnation_in_cell("xtdb", untaken.predecessor, untaken.operation_id, None).unwrap();
            assert!(matches!(
                reopened.require_custody_release("xtdb", untaken, None, unknown).await.unwrap(),
                CustodySettlement::Unrecorded { .. }
            ));
        }
        keepers.shutdown().await.unwrap();
    }

    /// A database that wrote four transactions with a checkpoint between the
    /// second and third, took a portable backup, wrote two more, then lost two
    /// of its three keepers after two uncertified records (Logkeeper harness H9).
    mod salvage {
        use super::*;
        use std::{collections::BTreeSet, net::IpAddr};
        use legacy_journal::{ContractAsLegacy, Identity, reference::MemoryJournal};
        use rtdb_crypt::FileKms;
        use rtdb_db::{ActivationScope, MultiDatabase, MultiOptions, PortableBackup};
        use rtdb_storage::MemoryStore;
        use rtdb_stream_journal::{Journal as _, JournalBinding, JournalTrustAnchor, StreamJournal};
        use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
        use rtdb_types::{EntityId, StructFields, TableRef, Timestamp, Value, rtdb_v1::MAIN_BRANCH};
        use stream_logkeeper::stream::testing::{Cluster, Options};

        pub(super) const NAME: &str = "salvage";
        const WRITER: &str = "urn:logkeeper:client:app";
        const DATABASE: Uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);

        fn live(n: u8) -> BTreeSet<IpAddr> {
            BTreeSet::from([IpAddr::from([192, 0, 2, n])])
        }

        fn put(key: u8, id: i64, text: &str) -> Transact {
            Transact {
                custody_request_digest: None,
                request_memory: None,
                key: vec![key; 16],
                require: vec![],
                window: Window::default(),
                guards: vec![],
                ops: vec![Op::Put {
                    branch: MAIN_BRANCH.into(),
                    table: TableRef::new("public", "docs"),
                    rows: vec![Row {
                        id: EntityId::Integer(id),
                        valid: None,
                        custody_group: None,
                        protected_columns: Vec::new(),
                        custody_payload: None,
                        cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8(text.into())))]),
                    }],
                    if_absent: false,
                }],
                otherwise: vec![],
                requires: vec![],
            }
        }

        fn options(database: Uuid, stream: StreamId, node: u8) -> MultiOptions {
            MultiOptions {
                database,
                stream,
                node: IpAddr::from([192, 0, 2, node]),
                lease_micros: 100,
                drift_micros: 5,
            }
        }

        fn vault(directory: &tempfile::TempDir, name: &str) -> Arc<FileKms> {
            let path = directory.path().join(name);
            FileKms::create_directory(&path).unwrap();
            Arc::new(FileKms::open(&path, || 10).unwrap())
        }

        pub(super) struct Lost {
            pub(super) cluster: Cluster,
            pub(super) journal: StreamJournal,
            pub(super) stream: StreamId,
            pub(super) directory: tempfile::TempDir,
            pub(super) kms: Arc<FileKms>,
            pub(super) store: Arc<MemoryStore>,
            pub(super) head: Lsn,
            /// A portable backup of the first four transactions.
            pub(super) backup: Vec<u8>,
        }

        impl Lost {
            pub(super) async fn new() -> Self {
                let cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
                let mut source = Self::seed(cluster).await;
                source.append_uncertified_tail().await;
                let keepers = source.cluster.keepers();
                source.cluster.lose(&keepers[1..]).await.unwrap();
                source
            }

            async fn restarted_replacement() -> Self {
                let cluster = Cluster::start(Options::new([WRITER]).spares(1))
                    .await
                    .unwrap();
                let mut source = Self::seed(cluster).await;
                source.cluster.move_stream(source.stream).await.unwrap();
                let replacement = source.cluster.spares()[0];
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        if let Ok(survivors) = source.journal.survivors(source.stream).await
                            && survivors.iter().any(|survivor| {
                                survivor.keeper.keeper() == replacement && survivor.cut.end() == source.head
                            })
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                })
                .await
                .expect("the replacement never stored the certified cut");
                source.append_uncertified_tail().await;

                for keeper in source.cluster.keepers() {
                    source.cluster.stop(keeper).await.unwrap();
                }
                source.cluster.restart(replacement).await.unwrap();
                let binding = JournalBinding {
                    url: source.cluster.url(),
                    anchor: JournalTrustAnchor::read(&source.cluster.anchor_file()).unwrap(),
                    root: source.stream,
                    root_genesis: source.cluster.genesis(1),
                    tls_dir: source.cluster.credentials_dir(WRITER),
                };
                source.journal = StreamJournal::connect(&binding, Duration::from_secs(5))
                    .await
                    .unwrap();
                source
            }

            async fn seed(cluster: Cluster) -> Self {
                let journal = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
                let stream = journal.create(cluster.genesis(1)).await.unwrap();
                let directory = tempfile::tempdir().unwrap();
                let kms = vault(&directory, "source");
                let store = Arc::new(MemoryStore::default());
                let mut writer = MultiDatabase::new(
                    options(DATABASE, stream, 1),
                    Arc::new(ContractAsLegacy::bound(journal.clone())),
                    store.clone(),
                    kms.clone(),
                    Arc::new(|| Timestamp(10)),
                )
                .unwrap();
                writer.create().await.unwrap();
                writer.tick(&live(1)).await.unwrap();
                writer.transact(&put(1, 1, "one")).await.unwrap();
                writer.transact(&put(2, 2, "two")).await.unwrap();
                writer.checkpoint(Vec::new()).await.unwrap();
                writer.transact(&put(3, 3, "three")).await.unwrap();
                writer.transact(&put(4, 4, "four")).await.unwrap();
                let backup = writer.portable_backup().await.unwrap().into_bytes();
                writer.transact(&put(5, 5, "five")).await.unwrap();
                let head = journal.head(stream).await.unwrap();
                for _ in 0..400 {
                    if let Ok(survivors) = journal.survivors(stream).await
                        && survivors.len() == 3
                        && survivors.iter().all(|survivor| survivor.cut.end() == head)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Self { cluster, journal, stream, directory, kms, store, head, backup }
            }

            async fn append_uncertified_tail(&self) {
                assert!(self.cluster.uncertified_tail(self.stream, 2).await.unwrap() > self.head);
            }

            pub(super) fn source(&self) -> SalvageSource<'_> {
                SalvageSource {
                    journal: &self.journal,
                    stream: self.stream,
                    database: DATABASE,
                    activation_scope: None,
                    kms: self.kms.clone(),
                    store: self.store.as_ref(),
                }
            }

            pub(super) async fn backup(&self) -> Result<VerifiedBackup> {
                PortableBackup::verify(&self.backup, self.kms.clone()).await
            }

            pub(super) async fn forge(&mut self) {
                for keeper in self.cluster.keepers() {
                    // Only the survivor answers; the lost keepers refuse the forgery.
                    let _ = self.cluster.forge_certified_head(keeper, self.stream).await;
                }
            }

            /// Installs `backup` into a fresh successor database as the activation
            /// recovery of `operation` would, and reports it as `source`.
            pub(super) async fn install(
                &self,
                authority: &ActivationAuthority,
                predecessor: Binding,
                candidate: Uuid,
                backup: VerifiedBackup,
                source: InstallationSource,
            ) -> VerifiedSuccessor {
                let keys = vault(&self.directory, &format!("destination-{candidate}"));
                let mut successor = MultiDatabase::new(
                    options(candidate, rtdb_db::legacy_stream(candidate), 2),
                    Arc::new(MemoryJournal::default().handle(Identity::from_static("urn:rtdb:test:2"))),
                    Arc::new(MemoryStore::default()),
                    keys,
                    Arc::new(|| Timestamp(10)),
                )
                .unwrap();
                successor.create().await.unwrap();
                successor.tick(&live(2)).await.unwrap();
                let installed = successor.install_portable_backup(backup).await.unwrap();
                assert_eq!(Uuid::from_bytes(installed.source_basis().incarnation()), predecessor.incarnation);
                VerifiedSuccessor {
                    activation_scope: Some(ActivationScope::new(authority.identity(), NAME).unwrap()),
                    ..VerifiedSuccessor::from_installation(&installed)
                }
                .from_source(source)
            }
        }

        pub(super) struct Recovering {
            pub(super) authority: Arc<ActivationAuthority>,
            pub(super) predecessor: Binding,
            pub(super) operation: Operation,
            pub(super) candidate: Uuid,
            _control: Control,
        }

        impl Recovering {
            pub(super) async fn begin() -> Self {
                let control = Control::start().await;
                let authority = testing::fast(control.authority(Uuid::new_v4()).await);
                let predecessor = authority.bootstrap(NAME, DATABASE).await.unwrap();
                let operation = Operation { predecessor, operation_id: Uuid::new_v4() };
                let intent = Intent { operation, destination_cell: None, loss_policy: LossPolicy::AcceptUnknownTail };
                let Status::Pending { candidate, .. } = authority.begin_recovery(NAME, intent, None).await.unwrap()
                    else { panic!("expected a pending recovery") };
                Self { authority, predecessor, operation, candidate, _control: control }
            }

            pub(super) async fn choose(&self, lost: &Lost, choice: SourceChoice) -> Result<Selection> {
                self.authority
                    .choose_recovery_source(NAME, self.operation, choice, &lost.source(), async || lost.backup().await)
                    .await
            }
        }

        fn chosen(selection: Selection) -> Chosen {
            match selection {
                Selection::Chosen(chosen) => chosen,
                Selection::Recorded(_) => panic!("nothing was recorded yet"),
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_fresh_reader_salvages_and_publishes_the_restarted_replacements_cut() {
            let lost = Lost::restarted_replacement().await;
            let recovering = Recovering::begin().await;
            let survivors = lost.journal.survivors(lost.stream).await.unwrap();
            let [survivor] = survivors.as_slice() else { panic!("expected one survivor: {survivors:?}") };
            assert_eq!(survivor.keeper.keeper(), lost.cluster.spares()[0]);
            if let Err(error) = recovering.choose(&lost, SourceChoice::Salvage).await {
                panic!("salvage alone failed: {error:?}");
            }
            let Chosen { backup, source } = chosen(recovering.choose(&lost, SourceChoice::Auto).await.unwrap());
            let InstallationSource::Salvage { keeper, cut } = source else { panic!("salvage is preferred: {source:?}") };
            assert_eq!(keeper, Uuid::from_u128(survivor.keeper.keeper().0));
            assert_eq!(cut, SalvagedCut { end: survivor.cut.end(), root: survivor.cut.root() });
            assert_eq!(cut.end, lost.head, "the loss point is the survivor's cut, not the uncertified tail");
            assert_eq!(backup.source_lsn(), lost.head);

            let installed = lost
                .install(&recovering.authority, recovering.predecessor, recovering.candidate, backup, source)
                .await;
            let recorded = recovering.authority.record_recovery_installation(NAME, recovering.operation, installed).await.unwrap();
            let Status::Pending { installation: Some(installation), .. } = recorded else { panic!("expected a recorded installation") };
            assert_eq!((installation.source, installation.source_cut.lsn), (source, lost.head.0));
            recovering.authority.freeze_recovery(NAME, recovering.operation).await.unwrap();
            let Status::Published { installation: published, binding, .. } =
                recovering.authority.publish_recovery(NAME, recovering.operation).await.unwrap()
                else { panic!("expected a published recovery") };
            assert_eq!(published, installation);
            assert_eq!(binding.incarnation, recovering.candidate);
            assert_eq!(published.source_cut.lsn, cut.end.0, "Completed declares the survivor's cut as the loss point");
            // A salvaged cut is not a lineage segment: the control stream proves none.
            assert_eq!(
                recovering.authority.lineage_publication_proof(NAME, recovering.predecessor).await.unwrap_err().code,
                "rtdb/activation-conflict"
            );
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn no_survivor_falls_back_to_the_newest_backup() {
            let mut lost = Lost::new().await;
            lost.forge().await;
            let recovering = Recovering::begin().await;
            let Chosen { backup, source } = chosen(recovering.choose(&lost, SourceChoice::Auto).await.unwrap());
            assert_eq!(source, InstallationSource::Backup);
            assert_eq!(backup.manifest_sha256(), lost.backup().await.unwrap().manifest_sha256());
            assert!(backup.source_lsn() < lost.head, "a backup loses everything after its cut");
            // Salvage alone does not fall back, and a backup alone does not look.
            assert_eq!(recovering.choose(&lost, SourceChoice::Salvage).await.err().unwrap().code, "rtdb/salvage-no-survivor");
            let survivor = lost.journal.survivors(lost.stream).await;
            assert!(survivor.is_ok_and(|survivors| survivors.is_empty()));
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_survivor_cut_below_the_lineage_floor_falls_back_and_a_backup_below_it_is_refused() {
            let lost = Lost::new().await;
            let backup_end = lost.backup().await.unwrap().source_lsn();
            let floor = Lsn(lost.head.0 + 1);
            let salvage = lost.source();
            let collect = async |floor| SalvagedBackup::collect(&salvage, floor).await;
            let backup = async || lost.backup().await;
            let error = SourceChoice::Auto.choose(floor, collect, backup).await.err().unwrap();
            assert_eq!(error.code, "rtdb/lineage-floor", "both sources end before the floor");
            let chosen = SourceChoice::Auto.choose(Lsn(backup_end.0), collect, backup).await.unwrap();
            assert!(matches!(chosen.source, InstallationSource::Salvage { .. }));
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn when_neither_source_verifies_nothing_installs() {
            let mut lost = Lost::new().await;
            lost.forge().await;
            lost.backup[8] ^= 1;
            let recovering = Recovering::begin().await;
            let error = recovering.choose(&lost, SourceChoice::Auto).await.err().unwrap();
            assert_eq!(error.code, "rtdb/recovery-no-verifiable-cut");
            assert!(
                matches!(
                    recovering.authority.recovery_status(NAME, recovering.operation).await.unwrap(),
                    Status::Pending { installation: None, .. }
                ),
                "no installation was recorded"
            );
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_retry_reaches_the_recorded_installation() {
            let lost = Lost::new().await;
            let recovering = Recovering::begin().await;
            let Chosen { backup, source } = chosen(recovering.choose(&lost, SourceChoice::Auto).await.unwrap());
            let installed = lost
                .install(&recovering.authority, recovering.predecessor, recovering.candidate, backup, source)
                .await;
            recovering.authority.record_recovery_installation(NAME, recovering.operation, installed).await.unwrap();
            // The retry does not read the survivor again, and the first record wins.
            for choice in [SourceChoice::Auto, SourceChoice::Backup] {
                let Selection::Recorded(installation) = recovering.choose(&lost, choice).await.unwrap()
                    else { panic!("a recorded installation is final") };
                assert_eq!(installation.source, source);
            }
            recovering.authority.freeze_recovery(NAME, recovering.operation).await.unwrap();
            recovering.authority.publish_recovery(NAME, recovering.operation).await.unwrap();
            let Selection::Recorded(installation) = recovering.choose(&lost, SourceChoice::Auto).await.unwrap()
                else { panic!("a published installation is final") };
            assert_eq!(installation.source, source);
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_salvage_fault_never_falls_back_to_the_backup() {
            let lost = Lost::new().await;
            let asked = std::sync::atomic::AtomicBool::new(false);
            for (code, falls_back) in [
                ("rtdb/recovery-source-conflict", false),
                ("rtdb/salvage-records", false),
                ("rtdb/salvage-no-survivor", true),
                ("rtdb/salvage-cut", true),
                ("rtdb/salvage-base", true),
                ("rtdb/lineage-floor", true),
            ] {
                asked.store(false, std::sync::atomic::Ordering::SeqCst);
                let result = SourceChoice::Auto
                    .choose(
                        Lsn(0),
                        async |_| Err(Anomaly::fault(code, "injected")),
                        async || {
                            asked.store(true, std::sync::atomic::Ordering::SeqCst);
                            lost.backup().await
                        },
                    )
                    .await;
                assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), falls_back, "{code}");
                match result {
                    Ok(chosen) => assert!(falls_back && chosen.source == InstallationSource::Backup, "{code}"),
                    Err(error) => assert!(!falls_back && error.code == code, "{code}: {error:?}"),
                }
            }
        }

        #[test]
        fn the_source_flag_names_three_choices() {
            assert_eq!(SourceChoice::default(), SourceChoice::Auto);
            assert_eq!(SourceChoice::parse("auto").unwrap(), SourceChoice::Auto);
            assert_eq!(SourceChoice::parse("salvage").unwrap(), SourceChoice::Salvage);
            assert_eq!(SourceChoice::parse("backup").unwrap(), SourceChoice::Backup);
            assert_eq!(SourceChoice::parse("newest").unwrap_err().code, "rtdb/recovery-source");
        }

        #[test]
        fn an_installation_records_its_source_and_a_salvage_names_its_cut() {
            let salvaged = InstallationSource::Salvage { keeper: Uuid::from_u128(5), cut: SalvagedCut { end: Lsn(9), root: [3; 32] } };
            let text = serde_json::to_string(&salvaged).unwrap();
            assert_eq!(serde_json::from_str::<InstallationSource>(&text).unwrap(), salvaged);
            let mut record = recorded_installation();
            assert_eq!(serde_json::from_value::<Installation>(record.clone()).unwrap().source, InstallationSource::Backup);
            record["source"] = serde_json::to_value(salvaged).unwrap();
            let installation = serde_json::from_value::<Installation>(record).unwrap();
            assert_eq!(installation.source, salvaged);
            assert!(
                !installation.valid_authentication(Binding { incarnation: Uuid::from_u128(1), revision: 1 }, None),
                "a salvage with a backup's authentication, or at another cut, is not an installation"
            );
        }
    }
}
