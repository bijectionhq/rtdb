use std::{cmp::Reverse, collections::BTreeMap, num::NonZeroUsize, sync::Arc};

use bytes::{BufMut, Bytes, BytesMut};
use rtdb_columnar::object_keys::PhysicalObjectName;
use {
    rtdb_budget::kernel::{Digest, DatabaseId, Name, Src},
    crate::{Edges, Epoch, Grant, Owner, Position, Reason, RecoveryEdges, Refusal, RootId, SourcePosition, State, Target, erase::{arm::{ArmAttempt, ArmPolicy, ArmSample, CommittedErase, LedgerArm, RecordedErase, arm_in_ledger, confirm_arm}, clip::{EraseClip, ForkRetarget, clip_for_commit}, rotation::{ManifestEntry, RotationPlan, RotationReadback, record_applied_rotation}, state::{Erase, ErasureIdentity, ErasureState}}},
};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_budget::kernel::KeyName};
use uuid::Uuid;

use rtdb_blob::{error::Error, key::ObjectKey};
use rtdb_store::{DeleteOutcome};
use rtdb_unit_store::ledger::{CasObserver, CasOutcome, Ledger, LedgerSnapshot};
use rtdb_unit_store::cipher::Cipher;
use {rtdb_budget::kernel::Edge, rtdb_columnar::object_keys::legacy_database_id};
use super::{
    ErasureKeyBirth, deletion::ConfirmedDeletion, erasure::encode_erasure_state,
    history::{self, Certification, CertifiedHistory},
    image::{self, KeySettlements}, names::ObjectCoordinate,
    trace::{CasChange, CasObservation, SessionObservation, SessionTransition, observe_grant},
};

/// The authenticated state of one database's reclamation ledger.
pub struct ReclamationLedger {
    storage: Ledger,
    database: DatabaseId,
    cipher: Arc<Cipher>,
}

/// A read of the reclamation state and erasure subrecord at the same CAS revision.
pub struct ReclamationSnapshot {
    storage: LedgerSnapshot,
    state: State,
    renewals: BTreeMap<DatabaseId, u64>,
    key_settlements: KeySettlements,
    erasure: Bytes,
    history: CertifiedHistory,
    cipher: Arc<Cipher>,
}

/// The latest renewal of a process session in one database id.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionRenewal {
    database: DatabaseId,
    session: DatabaseId,
    revision: u64,
}

impl SessionRenewal {
    pub fn database(self) -> DatabaseId {
        self.database
    }

    pub fn session(self) -> DatabaseId {
        self.session
    }

    pub fn revision(self) -> u64 {
        self.revision
    }
}

impl ErasureKeyBirth {
    fn apply(self, state: State, epoch: Epoch) -> Result<State> {
        let installed = state.require_installed(epoch).map_err(refused)?;
        state
            .allocate_key(installed, self.producer, state.database(), self.generation)
            .map_err(refused)
    }
}

/// A confirmed checkpoint and its authenticated recovery closure at a replica cut.
pub struct RecoveryCheckpoint<'a> {
    /// Stable ordered identity from this checkpoint's applied history confirmation.
    pub id: u128,
    pub root: RootId,
    pub through: Position,
    pub cover: &'a (dyn RecoveryEdges + Sync),
}

/// Hold changes decoded from one confirmed history prefix.
/// The caller supplies every hold change in record order under the publication lock.
pub struct AppliedHoldChanges<'a> {
    pub after: Position,
    pub through: Position,
    pub changes: &'a [AppliedHoldChange],
}

/// The reachability effect of an ordered hold record.
pub enum AppliedHoldChange {
    Retain {
        id: u128,
        root: RootId,
        target: Target,
    },
    Release {
        id: u128,
    },
}

/// Evidence that the writer epoch was installed in this database's ledger.
#[derive(Debug, Eq, PartialEq)]
pub struct InstalledEpoch {
    database: DatabaseId,
    epoch: Epoch,
    revision: u64,
}

impl InstalledEpoch {
    pub fn database(&self) -> DatabaseId {
        self.database
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }
}

/// An authenticated inclusive replica trim floor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommittedReplicaTrim {
    database: DatabaseId,
    through: Position,
    revision: u64,
}

impl CommittedReplicaTrim {
    pub fn database(self) -> DatabaseId {
        self.database
    }

    pub fn through(self) -> Position {
        self.through
    }

    pub fn revision(self) -> u64 {
        self.revision
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicaTrimOutcome {
    Committed(CommittedReplicaTrim),
    Baseline,
    Conflict,
}

/// An authenticated inclusive trim floor for one source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommittedSourceTrim {
    database: DatabaseId,
    source: Src,
    through: SourcePosition,
    revision: u64,
}

impl CommittedSourceTrim {
    pub fn database(&self) -> DatabaseId {
        self.database
    }

    pub fn source(&self) -> &Src {
        &self.source
    }

    pub fn through(&self) -> SourcePosition {
        self.through
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }
}

/// A grant observed in a committed, authenticated ledger revision.
/// A collector mirrors it in history before deleting the physical object.
#[derive(Debug, Eq, PartialEq)]
pub struct CommittedGrant(Grant);

impl CommittedGrant {
    pub fn grant(&self) -> &Grant {
        &self.0
    }

    /// Resolves the canonical provider key from the grant's recorded identity.
    pub fn object_key(&self) -> rtdb_blob::error::Result<ObjectKey> {
        ObjectCoordinate::from_grant(&self.0)
            .ok_or_else(|| Error::Closed("The grant does not address a stored object".into()))?
            .key()
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum GrantOutcome {
    Committed {
        revision: u64,
        grants: Vec<CommittedGrant>,
    },
    NoEligibleObjects,
    Conflict,
}

#[derive(Debug, Eq, PartialEq)]
pub enum RecordedArm {
    Proposed(ArmAttempt),
    Acknowledged { generation: u64, due: i64 },
    Conflict,
}

impl ReclamationLedger {
    /// Uses the database id's stable ledger cipher across writer turnover and data key erasure.
    pub fn new(storage: Ledger, database: DatabaseId, cipher: Arc<Cipher>) -> Self {
        Self {
            storage,
            database,
            cipher,
        }
    }

    pub fn database(&self) -> DatabaseId {
        self.database
    }

    pub async fn read(&self) -> Result<ReclamationSnapshot> {
        let storage = self.storage.read().await?;
        let sealed = storage
            .bytes()
            .ok_or_else(|| invalid("The database's reclamation ledger is missing"))?;
        let revision = storage.revision();
        let binding = associated(self.database, revision);
        let plaintext = self.cipher.open(&binding, sealed).map_err(invalid)?;
        let (state, renewals, key_settlements, erasure, history) = decode(self.database, revision, plaintext)?;
        Ok(ReclamationSnapshot {
            storage,
            state,
            renewals,
            key_settlements,
            erasure,
            history,
            cipher: Arc::clone(&self.cipher),
        })
    }

    /// Creates the ledger at the first installed epoch of a new database id.
    pub async fn initialize(&self, epoch: Epoch, erasure: Bytes) -> Result<InstalledEpoch> {
        self.initialize_with_erasure(epoch, None, erasure).await
    }

    pub async fn initialize_erasure(&self, epoch: Epoch, profile: rtdb_budget::kernel::ErasureProfile) -> Result<InstalledEpoch> {
        let state = ErasureState::new(self.database, 0, profile);
        let birth = ErasureKeyBirth { producer: self.database, generation: state.current() };
        self.initialize_with_erasure(epoch, Some(birth), encode_erasure_state(&state)?).await
    }

    /// The caller encodes the generation from `birth` in the initial erasure image.
    pub(in crate::ledger) async fn initialize_with_erasure(
        &self,
        epoch: Epoch,
        birth: Option<ErasureKeyBirth>,
        erasure: Bytes,
    ) -> Result<InstalledEpoch> {
        let storage = self.storage.read().await?;
        if storage.bytes().is_some() {
            return Err(already_initialized());
        }
        let state = State::new(self.database);
        let installed = install_state(&state, epoch)?;
        let installed = match birth {
            Some(birth) => birth.apply(installed, epoch)?,
            None => installed,
        };
        let snapshot = ReclamationSnapshot {
            storage,
            state,
            renewals: BTreeMap::new(),
            key_settlements: BTreeMap::new(),
            erasure,
            history: CertifiedHistory::default(),
            cipher: Arc::clone(&self.cipher),
        };
        match snapshot.cas(installed, "install", &[]).await? {
            CasOutcome::Committed { revision } => Ok(InstalledEpoch {
                database: self.database,
                epoch,
                revision,
            }),
            CasOutcome::Conflict => Err(already_initialized()),
        }
    }

    pub async fn install(&self, epoch: Epoch) -> Result<InstalledEpoch> {
        loop {
            let snapshot = self.read().await?;
            let revision = if snapshot.state.epoch() == Some(epoch) {
                snapshot.revision()
            } else {
                let state = install_state(&snapshot.state, epoch)?;
                match snapshot.cas(state, "install", &[]).await? {
                    CasOutcome::Committed { revision } => revision,
                    CasOutcome::Conflict => continue,
                }
            };
            return Ok(InstalledEpoch {
                database: self.database,
                epoch,
                revision,
            });
        }
    }
}

fn install_state(state: &State, epoch: Epoch) -> Result<State> {
    crate::install(state, epoch).map_err(refused)
}

pub(in crate::ledger) fn refused(refusal: Refusal) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.storage/reclaim-ledger-refused",
        format!("The reclaim ledger refused the transition: {refusal:?}"),
    )
}

fn already_initialized() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.storage/reclaim-ledger-exists",
        "The reclamation ledger already exists for this database id",
    )
}

pub(in crate::ledger) enum SessionWrite {
    Written(CasOutcome),
    Refused(Refusal),
}

impl ReclamationSnapshot {
    pub fn state(&self) -> &State {
        &self.state
    }

    pub fn erasure(&self) -> &Bytes {
        &self.erasure
    }

    pub fn revision(&self) -> u64 {
        self.storage.revision()
    }

    pub fn certified_edges(&self) -> impl Edges + Sync + '_ {
        self.history.at(self.state.head())
    }

    /// Commits the installed authority's evidence against the same snapshot used for reclaim decisions.
    pub async fn record_certification(mut self, epoch: Epoch, evidence: Certification) -> Result<CasOutcome> {
        self.state.require_installed(epoch).map_err(refused)?;
        self.history.record(self.state.head(), evidence)?;
        let state = self.state.clone();
        self.cas(state, "certify_history", &[]).await
    }

    pub fn plan_disposal(&self) -> std::result::Result<crate::erase::disposal::DisposalPlan, crate::erase::clip::EraseProgressError> {
        crate::erase::disposal::plan_disposal_in_ledger(&self.state, &self.certified_edges())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn arm_recorded_erase(
        mut self, epoch: Epoch, producer: DatabaseId, recorded: RecordedErase, erase: Erase,
        readback: CommittedErase, sample: ArmSample, policy: ArmPolicy,
    ) -> Result<RecordedArm> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        let current = self.erasure_state(self.state.database())?;
        let arm = arm_in_ledger(installed, &current, producer, recorded, erase, readback, sample, policy)
            .map_err(erasure_transition)?;
        match arm {
            LedgerArm::Acknowledged(due) => Ok(RecordedArm::Acknowledged {
                generation: current.armed()[&readback.position].to, due,
            }),
            LedgerArm::Propose { ledger, erase, attempt } => {
                self.erasure = encode_erasure_state(&erase)?;
                match self.cas(*ledger, "arm_recorded_erase", &[]).await? {
                    CasOutcome::Committed { .. } => Ok(RecordedArm::Proposed(attempt)),
                    CasOutcome::Conflict => Ok(RecordedArm::Conflict),
                }
            }
        }
    }

    pub async fn confirm_erase_arm(mut self, epoch: Epoch, attempt: ArmAttempt, monotonic_end_ns: u64) -> Result<CasOutcome> {
        self.state.require_installed(epoch).map_err(refused)?;
        let before = self.erasure_state(self.state.database())?;
        let after = confirm_arm(&before, attempt, monotonic_end_ns).map_err(erasure_transition)?;
        self.erasure = encode_erasure_state(&after)?;
        let state = self.state.clone();
        self.cas(state, "confirm_erase_arm", &[]).await
    }

    pub async fn commit_erase_rotation(
        mut self, epoch: Epoch, readback: RotationReadback, manifest: &BTreeMap<Name, ManifestEntry<'_>>,
        plan: &RotationPlan<Name>, replacements: &BTreeMap<Name, std::collections::BTreeSet<Name>>,
    ) -> Result<CasOutcome> {
        self.state.require_installed(epoch).map_err(refused)?;
        let before = self.erasure_state(self.state.database())?;
        let after = record_applied_rotation(&before, &self.state, &self.certified_edges(), readback, manifest, plan, replacements)
            .map_err(erasure_transition)?;
        self.erasure = encode_erasure_state(&after)?;
        let state = self.state.clone();
        self.cas(state, "apply_erase_rotation", &[]).await
    }

    #[cfg(test)]
    /// Prepares the subrecord from this snapshot before submitting the CAS.
    /// A birth and its prepared image must name the same generation.
    /// The preparation only computes bytes. Provider effects follow confirmed publication.
    pub(in crate::ledger) async fn commit_erasure(
        self,
        epoch: Epoch,
        birth: Option<ErasureKeyBirth>,
        prepare: impl FnOnce(&State, &Bytes) -> Result<Bytes>,
    ) -> Result<CasOutcome> {
        self.commit_erasure_change(epoch, birth, "erasure".into(), prepare)
            .await
    }

    #[cfg(test)]
    /// Commits erasure state with an observation checked against the prepared subrecord.
    pub(in crate::ledger) async fn commit_erasure_change(
        mut self,
        epoch: Epoch,
        birth: Option<ErasureKeyBirth>,
        change: CasChange,
        prepare: impl FnOnce(&State, &Bytes) -> Result<Bytes>,
    ) -> Result<CasOutcome> {
        self.state.require_installed(epoch).map_err(refused)?;
        let arm = match (&change, &birth) {
            (CasChange::Other("erasure"), _) => None,
            (
                CasChange::TerminalArm {
                    terminal,
                    attempt,
                    deadline_micros,
                    acknowledged,
                },
                None,
            ) => Some((terminal, *attempt, *deadline_micros, *acknowledged)),
            _ => {
                return Err(invalid(
                    "The change cannot accompany this erasure comparison",
                ));
            }
        };
        let state = match birth {
            Some(birth) => birth.apply(self.state.clone(), epoch)?,
            None => self.state.clone(),
        };
        self.erasure = prepare(&self.state, &self.erasure)?;
        if let Some((terminal, attempt, deadline_micros, acknowledged)) = arm {
            let state = self.erasure_state(self.state.database())?;
            let arm = state
                .erasure_image()
                .disposal
                .ok_or_else(|| invalid("The prepared erasure subrecord has no terminal arm"))?;
            let recorded = (
                &arm.terminal,
                arm.deadline.attempt,
                arm.deadline.due_micros,
                arm.deadline.acknowledged,
            );
            if recorded != (terminal, attempt, deadline_micros, acknowledged) {
                return Err(invalid(
                    "The terminal observation differs from its erasure arm",
                ));
            }
        }
        self.cas(state, change, &[]).await
    }

    /// Derives and commits the clip and erasure subrecord from this snapshot.
    /// The installed writer holds its publication lock and supplies its wall-clock sample.
    /// Each fork target must be authenticated as the
    /// replacement representation of that fork's original prefix.
    pub async fn commit_erasure_clip(
        mut self,
        identity: ErasureIdentity,
        epoch: Epoch,
        plan: EraseClip,
        forks: &BTreeMap<RootId, ForkRetarget>,
    ) -> Result<CasOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        let erasure = self.erasure_state(identity)?;
        let (clip, new_erasure) = clip_for_commit(installed, &erasure, &self.certified_edges(), plan, forks)
            .map_err(erasure_transition)?;
        let state = clip.for_snapshot(&self.state).ok_or_else(|| {
            invalid("The erasure clip belongs to a different reclamation snapshot")
        })?;
        self.erasure = encode_erasure_state(&new_erasure)?;
        self.cas(state, "erasure_clip", &[]).await
    }

    pub fn pending_grants(&self) -> impl Iterator<Item = CommittedGrant> + '_ {
        self.state
            .pending_grants()
            .map(|grant| self.read_back_grant(grant))
    }

    pub fn retry_grant(&self, name: &Name) -> Option<CommittedGrant> {
        self.state
            .retry_grant(name)
            .map(|grant| self.read_back_grant(grant))
    }

    fn read_back_grant(&self, grant: Grant) -> CommittedGrant {
        observe_grant(&grant, self.revision());
        CommittedGrant(grant)
    }

    pub(in crate::ledger) async fn register_allocation(
        self,
        name: PhysicalObjectName,
        digest: Digest,
        children: &[Edge],
        edges: &(dyn Edges + Sync),
    ) -> Result<CasOutcome> {
        let state = crate::create(
            &self.state,
            edges,
            legacy_database_id(name.database_id),
            &ObjectCoordinate::Default(name).name(),
            digest,
            children,
        )
        .map_err(refused)?;
        self.cas(state, "allocate", &[]).await
    }

    pub(in crate::ledger) async fn release_allocation(
        self,
        producer: DatabaseId,
        name: PhysicalObjectName,
    ) -> Result<bool> {
        let name = ObjectCoordinate::Default(name).name();
        let state =
            crate::release_allocation(&self.state, producer, &name).map_err(refused)?;
        if self.state == state {
            return Ok(true);
        }
        Ok(matches!(
            self.cas(state, "release_allocation", &[]).await?,
            CasOutcome::Committed { .. }
        ))
    }

    /// Records a newer applied head under the writer's publication lock.
    /// The caller folds the durable roots from the confirmed history before recording its head.
    /// The prefix contains no ordered hold changes. Apply a prefix with a hold or release
    /// through [Self::advance_head_with_holds].
    pub async fn advance_head(
        self,
        epoch: Epoch,
        head: Position,
        edges: &(dyn Edges + Sync),
    ) -> Result<CasOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        let state = crate::advance_head(installed, edges, head).map_err(refused)?;
        self.cas(state, "advance_head", &[]).await
    }

    /// Advances the applied head and projects the ordered hold changes in the same revision.
    /// The writer holds its publication lock and supplies edges from the same applied history
    /// through `applied.through`.
    /// The acknowledged revision protects the archive hold's reachable allocations and log suffix.
    pub async fn advance_head_with_holds(
        self,
        epoch: Epoch,
        edges: &(dyn Edges + Sync),
        applied: AppliedHoldChanges<'_>,
    ) -> Result<CasOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        if self.state.head() != applied.after {
            return Ok(CasOutcome::Conflict);
        }
        if applied.after >= applied.through {
            return Err(invalid(
                "The hold changes need a new applied history prefix",
            ));
        }
        let mut state =
            crate::advance_head(installed, edges, applied.through).map_err(refused)?;
        for change in applied.changes {
            state = match change {
                AppliedHoldChange::Retain { id, root, target } => crate::retain(
                    state.require_installed(epoch).map_err(refused)?,
                    edges,
                    Owner::Hold(*id),
                    *root,
                    target.clone(),
                ),
                AppliedHoldChange::Release { id } => {
                    crate::end(&state, Owner::Hold(*id), Reason::Released)
                }
            }
            .map_err(refused)?;
        }
        self.cas(state, "advance_head", &[]).await
    }

    /// Admits the replacement before dropping any older recovery roots in the same revision.
    /// The caller holds the writer publication lock and binds the ID, cut and authenticated cover to the same applied confirmation.
    pub async fn retain_checkpoint(
        self,
        epoch: Epoch,
        checkpoint: RecoveryCheckpoint<'_>,
        keep: NonZeroUsize,
        history: &(dyn Edges + Sync),
    ) -> Result<CasOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        if self
            .state
            .roots()
            .any(|(_, root)| root.owner == Owner::Recovery(checkpoint.id))
        {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.storage/reclaim-checkpoint-held",
                "The checkpoint already has an active recovery root",
            ));
        }
        let mut state = crate::retain_recovery(
            installed,
            history,
            checkpoint.id,
            checkpoint.root,
            checkpoint.through,
            checkpoint.cover,
        )
        .map_err(refused)?;
        let mut checkpoints: Vec<_> = state
            .roots()
            .filter_map(|(id, root)| {
                let Owner::Recovery(checkpoint) = root.owner else {
                    return None;
                };
                Some((root.target.cuts?.first(), checkpoint, id))
            })
            .collect();
        checkpoints.sort_unstable_by_key(|&coordinate| Reverse(coordinate));
        let superseded = checkpoints.into_iter().skip(keep.get()).collect::<Vec<_>>();
        if superseded.iter().any(|&(_, _, id)| id == checkpoint.root) {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.storage/reclaim-checkpoint-stale",
                "The proposed checkpoint precedes the retained recovery set",
            ));
        }
        for (_, _, id) in superseded {
            state = crate::release(&state, id, Reason::Released).map_err(refused)?;
        }
        self.cas(state, "retain_checkpoint", &[]).await
    }

    pub(in crate::ledger) fn has_session_root(
        &self,
        session: DatabaseId,
        id: RootId,
        target: &Target,
    ) -> bool {
        session_cut_roots(&self.state, session)
            .any(|(own, root)| own == id && &root.target == target)
    }

    pub(in crate::ledger) async fn register_session(
        mut self,
        session: DatabaseId,
        root: RootId,
        target: Target,
        edges: &(dyn Edges + Sync),
    ) -> Result<CasOutcome> {
        let state = crate::retain_session(&self.state, edges, session, root, target)
            .map_err(refused)?;
        self.renewals.insert(session, self.storage.next_revision()?);
        self.cas(
            state,
            CasChange::Session {
                session,
                transition: SessionTransition::Register,
            },
            &[],
        )
        .await
    }

    pub fn session_renewals(&self) -> impl Iterator<Item = SessionRenewal> + '_ {
        self.renewals
            .iter()
            .map(|(&session, &revision)| SessionRenewal {
                database: self.state.database(),
                session,
                revision,
            })
    }

    pub(in crate::ledger) async fn renew_session(
        mut self,
        session: DatabaseId,
    ) -> Result<CasOutcome> {
        if !self.renewals.contains_key(&session)
            || session_cut_roots(&self.state, session).next().is_none()
        {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.storage/reclaim-session-ended",
                "The session has no live registration",
            ));
        }
        self.renewals.insert(session, self.storage.next_revision()?);
        let same = self.state.clone();
        self.cas(
            same,
            CasChange::Session {
                session,
                transition: SessionTransition::Renew,
            },
            &[],
        )
        .await
    }

    /// Ends a silent session while the observed renewal still matches this revision.
    /// The installed writer decides when the observed session is due for expiry.
    pub async fn expire_session(
        mut self,
        epoch: Epoch,
        observed: SessionRenewal,
    ) -> Result<CasOutcome> {
        self.state.require_installed(epoch).map_err(refused)?;
        if observed.database != self.state.database()
            || self.renewals.get(&observed.session) != Some(&observed.revision)
        {
            return Ok(CasOutcome::Conflict);
        }
        let state = crate::end(
            &self.state,
            Owner::Session(observed.session),
            Reason::SessionExpired,
        )
        .map_err(refused)?;
        self.renewals.remove(&observed.session);
        self.cas(
            state,
            CasChange::Session {
                session: observed.session,
                transition: SessionTransition::Expire {
                    observed_renewal_revision: observed.revision,
                },
            },
            &[],
        )
        .await
    }

    pub(in crate::ledger) fn has_session_coverage(
        &self,
        session: DatabaseId,
        targets: &[Target],
    ) -> bool {
        let current = session_cut_roots(&self.state, session)
            .map(|(_, entry)| &entry.target)
            .collect::<Vec<_>>();
        current.len() == targets.len() && targets.iter().all(|target| current.contains(&target))
    }

    pub(in crate::ledger) async fn replace_session(
        mut self,
        session: DatabaseId,
        edges: &(dyn Edges + Sync),
        targets: &[Target],
    ) -> Result<SessionWrite> {
        let mut state = self.state.clone();
        for target in targets {
            let root = RootId(Uuid::new_v4().as_u128());
            state = match crate::retain_session(&state, edges, session, root, target.clone())
            {
                Ok(state) => state,
                Err(reason) => return Ok(SessionWrite::Refused(reason)),
            };
        }
        for (root, _) in session_cut_roots(&self.state, session) {
            state = match crate::release(&state, root, Reason::Released) {
                Ok(state) => state,
                Err(reason) => return Ok(SessionWrite::Refused(reason)),
            };
        }
        self.renewals.insert(session, self.storage.next_revision()?);
        Ok(SessionWrite::Written(
            self.cas(
                state,
                CasChange::Session {
                    session,
                    transition: SessionTransition::Replace,
                },
                &[],
            )
            .await?,
        ))
    }

    pub(in crate::ledger) async fn fence_session_attempt(
        self,
        session: DatabaseId,
    ) -> Result<CasOutcome> {
        let same = self.state.clone();
        self.cas(
            same,
            CasChange::Session {
                session,
                transition: SessionTransition::Fence,
            },
            &[],
        )
        .await
    }

    /// Reopens an advanced replica trim floor after an uncertain CAS.
    pub fn committed_replica_trim(&self) -> Option<CommittedReplicaTrim> {
        let through = self.state.trim_floor();
        (through != 0).then(|| CommittedReplicaTrim {
            database: self.state.database(),
            through,
            revision: self.revision(),
        })
    }

    /// Reopens the durable trim floor for the named source.
    pub fn committed_source_trim(&self, source: &Src) -> Option<CommittedSourceTrim> {
        self.state
            .source_trim_floor(source)
            .map(|through| CommittedSourceTrim {
                database: self.state.database(),
                source: source.clone(),
                through,
                revision: self.revision(),
            })
    }

    /// The caller holds the writer publication lock.
    /// After an uncertain return, reopen the durable floor.
    pub async fn grant_replica_trim(
        self,
        epoch: Epoch,
        through: Position,
    ) -> Result<ReplicaTrimOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        if through == 0 && self.state.trim_floor() == 0 {
            return Ok(ReplicaTrimOutcome::Baseline);
        }
        let (state, grant) =
            crate::grant_trim(installed, &self.certified_edges(), through).map_err(refused)?;
        let Some(revision) = self
            .commit_trim(state, CasChange::TrimReplica(grant.through()))
            .await?
        else {
            return Ok(ReplicaTrimOutcome::Conflict);
        };
        Ok(ReplicaTrimOutcome::Committed(CommittedReplicaTrim {
            database: grant.database(),
            through: grant.through(),
            revision,
        }))
    }

    /// The caller holds the writer publication lock.
    /// A comparison conflict returns `None`. After an uncertain return, reopen the durable floor.
    pub async fn grant_source_trim(
        self,
        epoch: Epoch,
        source: Src,
        through: SourcePosition,
    ) -> Result<Option<CommittedSourceTrim>> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        let (state, grant) =
            crate::grant_trim_src(installed, &self.certified_edges(), source, through).map_err(refused)?;
        Ok(self
            .commit_trim(
                state,
                CasChange::TrimSource {
                    source: grant.source().clone(),
                    through: grant.through(),
                },
            )
            .await?
            .map(|revision| CommittedSourceTrim {
                database: grant.database(),
                source: grant.source().clone(),
                through: grant.through(),
                revision,
            }))
    }

    async fn commit_trim(self, state: State, change: CasChange) -> Result<Option<u64>> {
        if state == self.state {
            return Ok(Some(self.revision()));
        }
        Ok(match self.cas(state, change, &[]).await? {
            CasOutcome::Committed { revision } => Some(revision),
            CasOutcome::Conflict => None,
        })
    }

    /// Commits grants against the history certified in the same revision as the allocations.
    pub async fn grant(
        self,
        epoch: Epoch,
        candidates: &[Name],
    ) -> Result<GrantOutcome> {
        let installed = self.state.require_installed(epoch).map_err(refused)?;
        let (state, grants) = crate::grant(installed, &self.certified_edges(), candidates);
        if grants.is_empty() {
            return Ok(GrantOutcome::NoEligibleObjects);
        }
        match self.cas(state, "grant", &grants).await? {
            CasOutcome::Committed { revision } => Ok(GrantOutcome::Committed {
                revision,
                grants: grants.into_iter().map(CommittedGrant).collect(),
            }),
            CasOutcome::Conflict => Ok(GrantOutcome::Conflict),
        }
    }

    /// The first committed settlement revision for this exact key, if recorded.
    pub fn key_settlement_revision(&self, key: &KeyName) -> Option<u64> {
        self.key_settlements.get(key).copied()
    }

    pub async fn settle(self, deletion: &ConfirmedDeletion) -> Result<CasOutcome> {
        self.settle_confirmed_effect(deletion.grant(), deletion.outcome())
            .await
    }

    async fn settle_confirmed_effect(
        mut self,
        grant: &Grant,
        outcome: DeleteOutcome,
    ) -> Result<CasOutcome> {
        let state = crate::settle(&self.state, grant, outcome).map_err(refused)?;
        if let Name::Key(key) = grant.name()
            && !self.state.is_settled(grant.name())
        {
            self.key_settlements
                .insert(*key, self.storage.next_revision()?);
        }
        self.cas(state, "settle", std::slice::from_ref(grant)).await
    }

    async fn cas(
        self,
        state: State,
        change: impl Into<CasChange>,
        grants: &[Grant],
    ) -> Result<CasOutcome> {
        let database = self.state.database();
        let revision = self.storage.next_revision()?;
        let binding = associated(database, revision);
        let plaintext = encode(&state, &self.renewals, &self.key_settlements, &self.erasure, &self.history)?;
        let sealed = self.cipher.seal(&binding, &plaintext)?;
        let observation = rtdb_observe::diagnostic_trace::enabled().then(|| {
            let change = change.into();
            let session = if let CasChange::Session { session, .. } = &change {
                let mut cuts: Vec<_> = session_cut_roots(&state, *session)
                    .filter_map(|(_, root)| root.target.cuts)
                    .collect();
                cuts.sort_unstable_by_key(|cuts| (cuts.first(), cuts.last()));
                Some(SessionObservation {
                    renewal_revision: self.renewals.get(session).copied(),
                    cuts,
                })
            } else {
                None
            };
            CasObservation {
                database,
                epoch: state.epoch(),
                head: state.head(),
                change,
                session,
                grants: grants.to_vec(),
            }
        });
        self.storage.cas_observed(sealed, observation.map(|event| Box::new(event) as Box<dyn CasObserver>)).await
    }
}

fn session_cut_roots(
    state: &State,
    session: DatabaseId,
) -> impl Iterator<Item = (RootId, &crate::Root)> {
    state.roots().filter(move |(_, entry)| {
        entry.owner == Owner::Session(session)
            && entry.target.cuts.is_some()
            && entry.target.names.is_empty()
            && entry.target.from.is_none()
    })
}

fn associated(database: DatabaseId, revision: u64) -> String {
    format!(
        "rtdb.reclaim/ledger-v3/{}/{revision}",
        rtdb_value::ordered_hex::hex_bytes(&database.0)
    )
}

const SESSION_RECORD_BYTES: usize = 40;

fn encode(
    state: &State,
    renewals: &BTreeMap<DatabaseId, u64>,
    key_settlements: &KeySettlements,
    erasure: &[u8],
    history: &CertifiedHistory,
) -> Result<Bytes> {
    let history = history::encode(state.database(), history)?;
    let state = image::encode(state, key_settlements)?;
    let mut buffer = BytesMut::new();
    buffer.put_u64(state.len() as u64);
    buffer.put_u64(renewals.len() as u64);
    buffer.put_u64(history.len() as u64);
    buffer.put_slice(&state);
    for (session, revision) in renewals {
        buffer.put_slice(&session.0);
        buffer.put_u64(*revision);
    }
    buffer.put_slice(&history);
    buffer.put_slice(erasure);
    Ok(buffer.freeze())
}

type DecodedLedger = (State, BTreeMap<DatabaseId, u64>, KeySettlements, Bytes, CertifiedHistory);

fn decode(database: DatabaseId, revision: u64, plaintext: Bytes) -> Result<DecodedLedger> {
    let header = plaintext
        .first_chunk::<24>()
        .ok_or_else(|| invalid("The authenticated ledger header is incomplete"))?;
    let read_size = |bytes: &[u8]| {
        usize::try_from(u64::from_be_bytes(
            bytes.try_into().expect("header field width"),
        ))
    };
    let state_end = read_size(&header[..8])
        .ok()
        .and_then(|size| size.checked_add(header.len()))
        .filter(|&end| end <= plaintext.len())
        .ok_or_else(|| invalid("The authenticated ledger has an invalid state extent"))?;
    let renewals_end = read_size(&header[8..16])
        .ok()
        .and_then(|count| count.checked_mul(SESSION_RECORD_BYTES))
        .and_then(|length| state_end.checked_add(length))
        .filter(|&end| end <= plaintext.len())
        .ok_or_else(|| invalid("The authenticated ledger has an invalid session renewal extent"))?;
    let history_end = read_size(&header[16..])
        .ok()
        .and_then(|length| renewals_end.checked_add(length))
        .filter(|&end| end <= plaintext.len())
        .ok_or_else(|| invalid("The authenticated ledger has an invalid certified history extent"))?;
    let mut renewals = BTreeMap::new();
    for record in plaintext[state_end..renewals_end].chunks_exact(SESSION_RECORD_BYTES) {
        let (identity, coordinate) = record.split_at(32);
        let session = DatabaseId(identity.try_into().expect("session identity width"));
        let renewed = u64::from_be_bytes(coordinate.try_into().expect("session revision width"));
        if renewed == 0 || renewed > revision || renewals.insert(session, renewed).is_some() {
            return Err(invalid(
                "The authenticated ledger has an invalid session renewal",
            ));
        }
    }
    let (state, key_settlements) =
        image::decode(database, revision, &plaintext[header.len()..state_end])?;
    let history = history::decode(database, state.head(), &plaintext[renewals_end..history_end])?;
    Ok((
        state,
        renewals,
        key_settlements,
        plaintext.slice(history_end..),
        history,
    ))
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.storage/reclaim-ledger-envelope", error.to_string())
}

fn erasure_transition(refusal: impl std::fmt::Debug) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict, "rtdb.storage/erasure-transition",
        format!("The ledger refused the erasure transition: {refusal:?}"),
    )
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use rtdb_store::ObjectRead;
    use std::ops::RangeInclusive;

    use {crate::{Cuts, EdgeSet, Position, RootError, SourcePosition, SourceWatermarks, create, release_allocation}, rtdb_budget::kernel::Src};
    use rtdb_budget::kernel::ObjectName;

    use super::*;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::{HeldView, IoRegion, ObjectStore, retirement::Retirement};
    use crate::ledger::{
        allocate::{AllocationWriter, CompletedFile},
        deletion::ReclamationDeleter,
        history::{EdgeRange, IntakeWatermark, SourceInventory},
        roots::{CoverageUpdate, SessionRegistration, SessionRoots},
    };

    struct EmptyEdges;

    struct CheckpointEdges(Edge);

    impl RecoveryEdges for CheckpointEdges {
        fn cover_edges(&self) -> EdgeSet {
            EdgeSet::Known(vec![self.0.clone()])
        }
    }

    impl SourceWatermarks for EmptyEdges {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for EmptyEdges {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            static EMPTY_HEADS: BTreeMap<Src, SourcePosition> = BTreeMap::new();
            Some(&EMPTY_HEADS)
        }
    }

    impl ReclamationSnapshot {
        fn with_fixture_history(mut self, edges: &dyn Edges) -> Self {
            let head = self.state.head();
            let mut history = CertifiedHistory::default();
            for at in 0..=head {
                if let EdgeSet::Known(rows) = edges.catalog(at..=at) {
                    let range = EdgeRange::checked(at, at, [1; 32], [(at, rows)].into()).unwrap();
                    history.record(head, Certification::Catalog(range)).unwrap();
                }
                if at > 0 && let EdgeSet::Known(rows) = edges.replica(at..=at) {
                    let range = EdgeRange::checked(at, at, [2; 32], [(at, rows)].into()).unwrap();
                    history.record(head, Certification::Replica(range)).unwrap();
                }
            }
            if let Some(heads) = edges.source_heads() {
                history.record(head, Certification::SourceInventory(SourceInventory {
                    through: head, evidence: [3; 32], heads: heads.clone(),
                })).unwrap();
                for (source, &last) in heads {
                    let first = SourcePosition::FIRST;
                    if let EdgeSet::Known(rows) = edges.source(source, first..=last) {
                        let range = EdgeRange::checked(first, last, [4; 32], [(last, rows)].into()).unwrap();
                        history.record(head, Certification::Source(source.clone(), range)).unwrap();
                    }
                    for through in 0..=head {
                        if let Some(resolved) = edges.intake_at(source, through) {
                            history.record(head, Certification::Intake(IntakeWatermark {
                                through, source: source.clone(), resolved, evidence: [5; 32],
                            })).unwrap();
                        }
                    }
                }
            }
            self.history = history;
            self
        }
    }

    #[tokio::test]
    async fn disposal_requires_intake_certified_at_the_current_cut() {
        let database = DatabaseId([10; 32]);
        let ledger = ReclamationLedger::new(Ledger::memory(), database, Arc::new(Cipher::new(&[2; 32]).unwrap()));
        ledger.initialize_erasure(1, rtdb_budget::kernel::ErasureProfile::Qualified).await.unwrap();
        let source = Src::External("orders".into());
        let resolved = SourcePosition::from_parts(4, 10);
        let snapshot = ledger.read().await.unwrap();
        let unknown = crate::erase::clip::EraseProgressError::UnknownIntakeCoverage;
        assert_eq!(snapshot.plan_disposal(), Err(unknown.clone()));
        snapshot.record_certification(1, Certification::SourceInventory(SourceInventory {
            through: 0, evidence: [1; 32], heads: [(source.clone(), resolved)].into(),
        })).await.unwrap();
        let snapshot = ledger.read().await.unwrap();
        assert_eq!(snapshot.plan_disposal(), Err(unknown.clone()));
        let previous = ledger.read().await.unwrap();
        ledger.install(2).await.unwrap();
        let mark = IntakeWatermark { through: 0, source: source.clone(), resolved, evidence: [2; 32] };
        assert_eq!(previous.record_certification(1, Certification::Intake(mark.clone())).await.unwrap(), CasOutcome::Conflict);
        ledger.read().await.unwrap().record_certification(2, Certification::Intake(mark)).await.unwrap();

        let snapshot = ledger.read().await.unwrap();
        assert_eq!(snapshot.certified_edges().intake_at(&source, 0), Some(resolved));
        assert_eq!(snapshot.certified_edges().intake_at(&source, 1), None);
        assert_eq!(snapshot.plan_disposal().unwrap().through, 0);
        snapshot.advance_head(2, 1, &EmptyEdges).await.unwrap();
        assert_eq!(ledger.read().await.unwrap().plan_disposal(), Err(unknown));
    }

    async fn acknowledged_session() -> (Arc<ReclamationLedger>, Arc<SessionRoots>) {
        acknowledged_session_at(Ledger::memory()).await
    }

    async fn acknowledged_session_at(
        storage: Ledger,
    ) -> (Arc<ReclamationLedger>, Arc<SessionRoots>) {
        let ledger = Arc::new(ReclamationLedger::new(
            storage,
            DatabaseId([10; 32]),
            Arc::new(Cipher::new(&[1; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let snapshot = ledger.read().await.unwrap();
        let installed = snapshot.state().require_installed(1).unwrap();
        let advanced = crate::advance_head(installed, &EmptyEdges, 4).unwrap();
        let installed = advanced.require_installed(1).unwrap();
        let state = crate::clip(installed, 2, 2).unwrap();
        snapshot.cas(state, "fixture", &[]).await.unwrap();
        let roots = SessionRegistration::new(Arc::clone(&ledger), 2)
            .register(4, &EmptyEdges)
            .await
            .unwrap();
        (ledger, roots)
    }

    #[tokio::test]
    async fn io_region_a_catalog_permit_requires_the_exact_database_id_and_cut() {
        use {rtdb_budget::kernel::Cut, rtdb_value::coord::Version};

        let (ledger, roots) = acknowledged_session().await;
        let older = roots.admit(2, 0).unwrap();
        let newer = roots.admit(3, 0).unwrap();
        let earlier_catalog = Cut {
            database_id: ledger.database(),
            through: Version(2),
        };
        let later_catalog = Cut {
            through: Version(3),
            ..earlier_catalog
        };
        let mut foreign_catalog = earlier_catalog;
        foreign_catalog.database_id.0[0] ^= 1;

        assert!(matches!(
            older.begin_io_for(later_catalog),
            Err(Error::Closed(_))
        ));
        assert!(matches!(
            older.begin_io_for(foreign_catalog),
            Err(Error::Closed(_))
        ));
        assert!(matches!(
            newer.begin_io_for(earlier_catalog),
            Err(Error::Closed(_))
        ));
        older.close();
        assert!(matches!(
            older.begin_io_for(earlier_catalog),
            Err(Error::Closed(_))
        ));

        let permit = newer.begin_io_for(later_catalog).unwrap();
        newer.close();
        assert!(roots.holds_local());
        drop(permit);
        assert!(!roots.holds_local());
    }

    #[tokio::test]
    async fn io_region_releases_a_closed_root_after_cancelled_provider_work_drains() {
        let (_, roots) = acknowledged_session().await;
        let root = roots.admit(2, 0).unwrap();
        let view = HeldView::rooted(Arc::new(()), root.clone());
        let region = IoRegion::new();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (finish, finished) = tokio::sync::oneshot::channel();
        let read = tokio::spawn(IoRegion::reading(view.clone(), {
            let region = region.clone();
            async move {
                region
                    .run_async(async {
                        entered.send(()).unwrap();
                        finished.await.unwrap();
                        Ok(())
                    })
                    .await
            }
        }));
        started.await.unwrap();
        read.abort();
        assert!(read.await.unwrap_err().is_cancelled());
        root.close();
        assert!(roots.holds_local());
        let inner = HeldView::rooted(Arc::new(()), roots.admit(2, 0).unwrap());
        let retry = IoRegion::reading(
            view,
            IoRegion::reading(inner, region.run_async(async { Ok(()) })),
        )
        .await;
        assert!(matches!(retry, Err(rtdb_blob::error::Error::Closed(_))));
        finish.send(()).unwrap();
        region.close_and_wait().await;
        assert!(!roots.holds_local());
    }

    #[tokio::test]
    async fn io_region_published_coverage_keeps_active_cuts_as_exact_roots() {
        let (_, roots) = acknowledged_session().await;
        assert!(matches!(roots.admit(1, 0), Err(RootError::NeedsExact)));
        assert!(roots.refresh(4, 10, 5, Some(1), &EmptyEdges).await.is_err());
        let root = roots.admit(2, 0).unwrap();
        assert_eq!(
            roots.refresh(4, 10, 5, None, &EmptyEdges).await.unwrap(),
            CoverageUpdate::Adopted
        );
        assert!(roots.admit(2, 10).is_ok());
        assert!(roots.admit(4, 10).is_ok());
        assert!(matches!(roots.admit(3, 10), Err(RootError::NeedsExact)));
        root.close();
        assert!(!roots.holds_local());
        assert_eq!(
            roots.refresh(4, 10, 5, None, &EmptyEdges).await.unwrap(),
            CoverageUpdate::Adopted
        );
        assert!(matches!(roots.admit(2, 10), Err(RootError::NeedsExact)));
    }

    #[tokio::test]
    async fn io_region_coverage_write_requires_edges_at_the_ledger_head() {
        let (ledger, roots) = acknowledged_session().await;
        let before = ledger.read().await.unwrap().revision();
        let mut another = SessionRegistration::new(Arc::clone(&ledger), 2);
        assert!(another.register(3, &EmptyEdges).await.is_err());
        assert_eq!(
            roots.refresh(3, 10, 5, None, &EmptyEdges).await.unwrap(),
            CoverageUpdate::Conflict
        );
        assert_eq!(ledger.read().await.unwrap().revision(), before);
        assert!(another.register(4, &EmptyEdges).await.is_ok());
        assert_eq!(
            roots.refresh(4, 10, 5, None, &EmptyEdges).await.unwrap(),
            CoverageUpdate::Adopted
        );
    }

    #[tokio::test]
    async fn ledger_renewals_preserve_the_entire_session_id() {
        let ledger = ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        );
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let same_suffix = [8; 32];
        let mut distinct = same_suffix;
        distinct[0] = 9;
        let first = DatabaseId(same_suffix);
        let second = DatabaseId(distinct);
        for (root, session) in [(RootId(1), first), (RootId(2), second)] {
            let target = Target {
                cuts: Some(Cuts::suffix(0)),
                ..Target::default()
            };
            assert!(matches!(
                ledger
                    .read()
                    .await
                    .unwrap()
                    .register_session(session, root, target, &EmptyEdges)
                    .await
                    .unwrap(),
                CasOutcome::Committed { .. }
            ));
        }
        let read_back = ledger.read().await.unwrap();
        let sessions = read_back
            .session_renewals()
            .map(|renewal| renewal.session())
            .collect::<Vec<_>>();
        assert_eq!(sessions, vec![first, second]);
    }

    #[tokio::test]
    async fn io_region_session_renewal_uses_durable_coordinates_only_while_holding_roots() {
        let (ledger, roots) = acknowledged_session().await;
        let old = ledger.read().await.unwrap();
        let initial = old.session_renewals().next().unwrap();
        assert_eq!(roots.renew().await.unwrap(), None);
        let read = roots.admit(2, 0).unwrap();
        assert!(matches!(
            roots.renew().await.unwrap(),
            Some(CasOutcome::Committed { .. })
        ));
        let next = ledger.read().await.unwrap();
        let renewed = next.session_renewals().next().unwrap();
        assert_eq!(renewed.database(), ledger.database());
        assert_eq!(renewed.session(), initial.session());
        assert_eq!(renewed.revision(), next.revision());
        assert!(renewed.revision() > initial.revision());
        read.close();
        assert_eq!(roots.renew().await.unwrap(), None);
        assert_eq!(ledger.read().await.unwrap().revision(), next.revision());
    }

    #[tokio::test]
    async fn io_region_classifies_a_missing_object_using_the_current_session_coverage() {
        let directory = tempfile::tempdir().unwrap();
        let local = rtdb_testkit::filesystem::open(directory.path()).unwrap();
        let (ledger, roots) = acknowledged_session_at(local.ledger().unwrap()).await;
        let root = roots.admit(2, 0).unwrap();
        let view = HeldView::rooted(Arc::new(()), root.clone());
        let key = ObjectKey::new("missing").unwrap();
        let absence = IoRegion::reading(view.clone(), local.read_object(&key, ObjectRead::Whole)).await;
        assert!(matches!(absence, Err(rtdb_blob::error::Error::MissingObject(_))));
        assert_eq!(
            root.classify_missing().await.unwrap(),
            crate::ReadOutcome::Fault
        );

        let before = ledger.read().await.unwrap();
        let renewal = before.session_renewals().next().unwrap();
        assert_eq!(
            roots.refresh(4, 10, 5, None, &EmptyEdges).await.unwrap(),
            CoverageUpdate::Adopted
        );
        let after = ledger.read().await.unwrap();
        let active = after.session_renewals().next().unwrap();
        assert!(active.revision() > renewal.revision());
        assert_eq!(
            after.expire_session(1, renewal).await.unwrap(),
            CasOutcome::Conflict
        );
        assert_eq!(
            root.classify_missing().await.unwrap(),
            crate::ReadOutcome::Fault
        );

        let latest = ledger.read().await.unwrap();
        assert!(matches!(
            latest.expire_session(1, active).await.unwrap(),
            CasOutcome::Committed { .. }
        ));
        root.close();
        let classified = IoRegion::reading(view, root.classify_missing())
            .await
            .unwrap();
        assert_eq!(
            classified,
            crate::ReadOutcome::Refusal(Reason::SessionExpired)
        );
    }

    #[tokio::test]
    async fn ledger_native_trace_captures_session_coverage_expiry_and_drain() {
        capture_native_trace();
        let directory = tempfile::tempdir().unwrap();
        let local = rtdb_testkit::filesystem::open(directory.path()).unwrap();
        let ledger = Arc::new(ReclamationLedger::new(
            local.ledger().unwrap(),
            DatabaseId([11; 32]),
            Arc::new(Cipher::new(&[1; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        assert!(matches!(
            ledger
                .read()
                .await
                .unwrap()
                .advance_head(1, 4, &EmptyEdges)
                .await
                .unwrap(),
            CasOutcome::Committed { .. }
        ));
        let roots = SessionRegistration::new(Arc::clone(&ledger), 2)
            .register(4, &EmptyEdges)
            .await
            .unwrap();
        let root = roots.admit(2, 0).unwrap();
        let view = HeldView::rooted(Arc::new(()), root.clone());
        let region = IoRegion::new();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (finish, finished) = tokio::sync::oneshot::channel();
        let read = tokio::spawn(IoRegion::reading(view, {
            let region = region.clone();
            async move {
                region
                    .run_async(async {
                        entered.send(()).unwrap();
                        finished.await.unwrap();
                        Ok(())
                    })
                    .await
            }
        }));
        started.await.unwrap();
        assert_eq!(
            roots.refresh(4, 10, 5, None, &EmptyEdges).await.unwrap(),
            CoverageUpdate::Adopted
        );
        let before = ledger
            .read()
            .await
            .unwrap()
            .session_renewals()
            .next()
            .unwrap();
        assert!(matches!(
            roots.renew().await.unwrap(),
            Some(CasOutcome::Committed { .. })
        ));
        let snapshot = ledger.read().await.unwrap();
        let renewed = snapshot.session_renewals().next().unwrap();
        assert!(renewed.revision() > before.revision());
        assert_eq!(
            snapshot.expire_session(1, before).await.unwrap(),
            CasOutcome::Conflict
        );
        let snapshot = ledger.read().await.unwrap();
        assert!(matches!(
            snapshot.expire_session(1, renewed).await.unwrap(),
            CasOutcome::Committed { .. }
        ));
        root.close();
        assert!(roots.holds_local());
        finish.send(()).unwrap();
        read.await.unwrap().unwrap();
        region.close_and_wait().await;
        assert!(!roots.holds_local());
        assert_eq!(
            root.classify_missing().await.unwrap(),
            crate::ReadOutcome::Refusal(Reason::SessionExpired)
        );
    }

    #[tokio::test]
    async fn io_region_session_writers_share_the_registered_producer_and_sequence() {
        let (ledger, roots) = acknowledged_session().await;
        let objects: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let first = roots.allocations(Arc::clone(&objects));
        let second = roots.allocations(objects);
        let body = Bytes::from_static(b"same bytes");
        let a = first
            .put_at(4, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        let b = second.put_at(4, &EmptyEdges, &[], body).await.unwrap();
        assert_eq!(first.producer(), roots.session());
        assert_eq!(second.producer(), roots.session());
        assert_eq!(a.name.database_id, b.name.database_id);
        assert_eq!(a.name.sequence + 1, b.name.sequence);
        let state = ledger.read().await.unwrap().state().to_image();
        for allocation in [a, b] {
            let name = ObjectCoordinate::Default(allocation.name).name();
            assert_eq!(state.allocations[&name].producer, roots.session());
        }
    }

    #[tokio::test]
    async fn io_region_refused_coverage_fences_a_delayed_replace() {
        let (ledger, roots) = acknowledged_session().await;
        let delayed = ledger.read().await.unwrap();
        let fence = ledger.read().await.unwrap();
        assert_eq!(fence.revision(), delayed.revision());
        assert!(matches!(
            fence.fence_session_attempt(roots.session()).await.unwrap(),
            CasOutcome::Committed { .. }
        ));
        let newer = Target {
            cuts: Some(Cuts::suffix(4)),
            ..Target::default()
        };
        assert!(matches!(
            delayed
                .replace_session(roots.session(), &EmptyEdges, &[newer])
                .await
                .unwrap(),
            SessionWrite::Written(CasOutcome::Conflict)
        ));
        let original = Target {
            cuts: Some(Cuts::suffix(2)),
            ..Target::default()
        };
        let snapshot = ledger.read().await.unwrap();
        assert!(snapshot.has_session_coverage(roots.session(), &[original]));
        assert!(roots.admit(2, 0).is_ok());
    }

    #[tokio::test]
    async fn ledger_keeps_the_newest_confirmed_recovery_roots() {
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([3; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let writer = AllocationWriter::new(Arc::clone(&ledger), store);
        ledger.initialize(1, Bytes::new()).await.unwrap();
        ledger
            .read()
            .await
            .unwrap()
            .advance_head(1, 3, &EmptyEdges)
            .await
            .unwrap();
        let keep = super::super::DEFAULT_RECOVERY_ROOTS;
        let mut covers = Vec::new();
        for (coordinate, root, through) in [(1, 100, 1), (2, 90, 2), (3, 80, 2), (4, 70, 2)] {
            let allocation = writer
                .put_at(3, &EmptyEdges, &[], Bytes::from(vec![through as u8]))
                .await
                .unwrap();
            let cover = CheckpointEdges(Edge {
                name: ObjectCoordinate::Default(allocation.name).name(),
                digest: allocation.digest,
            });
            let checkpoint = RecoveryCheckpoint {
                id: coordinate,
                root: RootId(root),
                through,
                cover: &cover,
            };
            assert!(matches!(
                ledger
                    .read()
                    .await
                    .unwrap()
                    .retain_checkpoint(1, checkpoint, keep, &EmptyEdges)
                    .await
                    .unwrap(),
                CasOutcome::Committed { .. }
            ));
            writer.release(&allocation).await.unwrap();
            covers.push(cover);
        }
        let snapshot = ledger.read().await.unwrap();
        let revision = snapshot.revision();
        assert_eq!(
            snapshot
                .state()
                .roots()
                .map(|(id, _)| id)
                .collect::<Vec<_>>(),
            [RootId(70), RootId(80)]
        );
        for (id, through, code) in [
            (2, 2, "rtdb.storage/reclaim-checkpoint-stale"),
            (4, 2, "rtdb.storage/reclaim-checkpoint-held"),
        ] {
            let checkpoint = RecoveryCheckpoint {
                id,
                root: RootId(id + 10),
                through,
                cover: &covers[id as usize - 1],
            };
            let error = ledger
                .read()
                .await
                .unwrap()
                .retain_checkpoint(1, checkpoint, keep, &EmptyEdges)
                .await
                .unwrap_err();
            assert_eq!(error.code, code);
        }
        assert_eq!(ledger.read().await.unwrap().revision(), revision);
    }

    #[tokio::test]
    async fn allocation_writer_registers_distinct_names_for_equal_bytes() {
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&store));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let body = Bytes::from_static(b"same page bytes");
        assert!(
            writer
                .put_at(1, &EmptyEdges, &[], body.clone())
                .await
                .is_err()
        );
        assert!(store.list(None).await.unwrap().is_empty());
        assert_eq!(ledger.read().await.unwrap().revision(), 1);

        let first = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        let second = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        assert_eq!(first.digest, second.digest);
        assert_ne!(first.name, second.name);
        assert_eq!(second.revision, first.revision + 1);
        let snapshot = ledger.read().await.unwrap();
        let allocations = snapshot.state().to_image().allocations;
        for allocated in [first, second] {
            let coordinate = ObjectCoordinate::Default(allocated.name);
            assert_eq!(
                allocations[&coordinate.name()].digest,
                Some(allocated.digest)
            );
            assert_eq!(store.read_object(&coordinate.key().unwrap(), ObjectRead::Whole).await.unwrap(), body);
        }
    }

    #[tokio::test]
    async fn ledger_allocates_the_completed_file_at_its_bound_length_and_digest() {
        let objects: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let initialized = ledger.initialize(1, Bytes::new()).await.unwrap();
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&objects));
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("completed.arrow");
        let original = b"one immutable completed file";
        std::fs::write(&path, original).unwrap();
        let length = original.len() as u64;
        for invalid in [length - 1, length + 1] {
            let error = writer
                .put_file_at(
                    0,
                    &EmptyEdges,
                    &[],
                    CompletedFile {
                        path: &path,
                        length: invalid,
                    },
                )
                .await
                .unwrap_err();
            assert_eq!(error.code, "rtdb.storage/allocation-file-length");
        }
        assert_eq!(
            ledger.read().await.unwrap().revision(),
            initialized.revision()
        );
        let stored = writer
            .put_file_at(
                0,
                &EmptyEdges,
                &[],
                CompletedFile {
                    path: &path,
                    length,
                },
            )
            .await
            .unwrap();
        std::fs::write(path, b"rewritten completed file").unwrap();
        let selected = ObjectCoordinate::Default(stored.name).key().unwrap();
        assert_eq!(stored.length, length);
        assert_eq!(
            stored.digest,
            rtdb_format::catalog::publication_digest(original)
        );
        assert_eq!(objects.read_object(&selected, ObjectRead::Whole).await.unwrap().as_ref(), original);
    }

    #[tokio::test]
    async fn allocated_create_rejects_equal_bytes_at_an_existing_name() {
        let directory = tempfile::tempdir().unwrap();
        let stores: Vec<Arc<dyn ObjectStore>> = vec![
            Arc::new(MemoryStore::default()),
            Arc::new(rtdb_testkit::filesystem::open(directory.path()).unwrap()),
        ];
        #[cfg(feature = "remote")]
        let stores = {
            let mut stores = stores;
            stores.push(Arc::new(rtdb_unit_store::remote::RemoteStore::new(
                Arc::new(object_store::memory::InMemory::new()),
                None,
            )));
            stores
        };
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let body = Bytes::from_static(b"identical");
        for store in stores {
            let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&store));
            let name = PhysicalObjectName {
                database_id: uuid::Uuid::from_bytes(writer.producer().0[16..].try_into().unwrap()),
                sequence: 0,
            };
            let key = ObjectCoordinate::Default(name).key().unwrap();
            store.put(&key, body.clone()).await.unwrap();
            let error = writer
                .put_at(0, &EmptyEdges, &[], body.clone())
                .await
                .unwrap_err();
            assert_eq!(error.code, "rtdb.storage/immutable-object-conflict");
            assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap(), body);
        }
    }

    fn capture_native_trace() {
        if std::env::var_os("RTDB_CAPTURE_RECLAMATION_TRACE").is_some() {
            rtdb_testkit::node::enable_diagnostic_recording();
        }
    }

    #[tokio::test]
    async fn delete_granted_retires_late_bytes_without_deleting_an_equal_allocation() {
        capture_native_trace();
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(rtdb_testkit::filesystem::open(directory.path()).unwrap());
        let ledger = Arc::new(ReclamationLedger::new(
            local.ledger().unwrap(),
            DatabaseId([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let store: Arc<dyn ObjectStore> = local.clone();
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&store));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let body = Bytes::from_static(b"same page bytes");
        let first = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        let second = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        let retired = ObjectCoordinate::Default(first.name);
        let survivor = ObjectCoordinate::Default(second.name);
        let snapshot = ledger.read().await.unwrap();
        let released =
            release_allocation(snapshot.state(), writer.producer(), &retired.name()).unwrap();
        assert!(matches!(
            snapshot
                .cas(released, "release_allocation", &[])
                .await
                .unwrap(),
            CasOutcome::Committed { .. }
        ));
        let GrantOutcome::Committed { grants, .. } = ledger
            .read()
            .await
            .unwrap()
            .with_fixture_history(&EmptyEdges).grant(1, &[retired.name(), survivor.name()])
            .await
            .unwrap()
        else {
            panic!("the released allocation needs a committed grant");
        };
        let [grant] = grants.as_slice() else {
            panic!("only the released allocation is grantable");
        };
        assert_eq!(grant.object_key().unwrap(), retired.key().unwrap());
        let retired_key = retired.key().unwrap();
        let foreign = ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([5; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        );
        let other = Arc::new(MemoryStore::default());
        other.put(&retired_key, body.clone()).await.unwrap();
        let other_deleter = ReclamationDeleter::new(&foreign, other.clone());
        assert!(other_deleter.delete_grant(grant).await.is_err());
        assert_eq!(other.read_object(&retired_key, ObjectRead::Whole).await.unwrap(), body);

        let deleter = ReclamationDeleter::new(&ledger, local);
        let deleted = deleter.delete_grant(grant).await.unwrap();
        assert_eq!(deleted.outcome(), DeleteOutcome::Deleted);
        assert!(matches!(
            store.read_object(&retired_key, ObjectRead::Whole).await,
            Err(rtdb_blob::error::Error::MissingObject(_))
        ));
        store.put(&retired_key, body.clone()).await.unwrap();
        assert!(matches!(
            ledger.read().await.unwrap().settle(&deleted).await.unwrap(),
            CasOutcome::Committed { .. }
        ));
        assert_eq!(store.read_object(&retired_key, ObjectRead::Whole).await.unwrap(), body);
        let snapshot = ledger.read().await.unwrap();
        assert_eq!(snapshot.pending_grants().count(), 0);
        let late = snapshot.retry_grant(&retired.name()).unwrap();
        deleter.delete_grant(&late).await.unwrap();
        assert!(matches!(
            store.read_object(&retired_key, ObjectRead::Whole).await,
            Err(rtdb_blob::error::Error::MissingObject(_))
        ));
        assert_eq!(store.read_object(&survivor.key().unwrap(), ObjectRead::Whole).await.unwrap(), body);
    }

    #[tokio::test]
    async fn the_ledger_refuses_old_revisions_without_certified_history() {
        let storage = Ledger::memory();
        let database = DatabaseId([10; 32]);
        let cipher = Arc::new(Cipher::new(&[2; 32]).unwrap());
        let state = image::encode(
            &install_state(&State::new(database), 1).unwrap(),
            &KeySettlements::new(),
        )
        .unwrap();
        let erasure = Bytes::from_static(b"erasure subrecord");
        let mut body = BytesMut::new();
        body.put_u64(state.len() as u64);
        body.put_u64(0);
        body.put_slice(&state);
        body.put_slice(&erasure);
        let legacy = format!("rtdb.reclaim/ledger-v2/session-policy/{}/1", rtdb_value::ordered_hex::hex_bytes(&database.0));
        let sealed = cipher.seal(&legacy, &body).unwrap();
        assert_eq!(
            storage.read().await.unwrap().cas(sealed).await.unwrap(),
            CasOutcome::Committed { revision: 1 }
        );

        let ledger = ReclamationLedger::new(storage, database, cipher);
        assert_eq!(ledger.read().await.err().unwrap().code, "rtdb.storage/reclaim-ledger-envelope");
    }

    #[tokio::test]
    async fn ledger_key_settlement_retains_its_first_confirmed_revision() {
        let database = DatabaseId([11; 32]);
        let producer = DatabaseId([12; 32]);
        let storage = Ledger::memory();
        let cipher = Arc::new(Cipher::new(&[8; 32]).unwrap());
        let ledger = ReclamationLedger::new(storage.clone(), database, Arc::clone(&cipher));
        let key = KeyName {
            domain: database,
            generation: 1,
        };
        let name = Name::Key(key);
        ledger
            .initialize_with_erasure(
                1,
                Some(ErasureKeyBirth {
                    producer,
                    generation: 1,
                }),
                Bytes::new(),
            )
            .await
            .unwrap();
        let snapshot = ledger.read().await.unwrap();
        let released = release_allocation(snapshot.state(), producer, &name).unwrap();
        snapshot
            .cas(released, "release_allocation", &[])
            .await
            .unwrap();
        let GrantOutcome::Committed { grants, .. } = ledger
            .read()
            .await
            .unwrap()
            .with_fixture_history(&EmptyEdges).grant(1, std::slice::from_ref(&name))
            .await
            .unwrap()
        else {
            panic!("the released key needs a committed grant");
        };
        let [grant] = grants.as_slice() else {
            panic!("expected the exact key grant");
        };

        let stale = ledger.read().await.unwrap();
        assert_eq!(stale.key_settlement_revision(&key), None);
        ledger.install(2).await.unwrap();
        assert_eq!(
            stale
                .settle_confirmed_effect(grant.grant(), DeleteOutcome::Deleted)
                .await
                .unwrap(),
            CasOutcome::Conflict,
        );
        let before = ledger.read().await.unwrap();
        assert!(!before.state().is_settled(&name));
        assert_eq!(before.key_settlement_revision(&key), None);
        let first = before.revision() + 1;
        assert_eq!(
            before
                .settle_confirmed_effect(grant.grant(), DeleteOutcome::Deleted)
                .await
                .unwrap(),
            CasOutcome::Committed { revision: first },
        );

        let reopened = ReclamationLedger::new(storage, database, cipher);
        let installed = reopened.install(3).await.unwrap();
        let after = reopened.read().await.unwrap();
        assert!(after.state().is_settled(&name));
        assert_eq!(after.key_settlement_revision(&key), Some(first));
        assert_eq!(
            after
                .settle_confirmed_effect(grant.grant(), DeleteOutcome::Absent)
                .await
                .unwrap(),
            CasOutcome::Committed {
                revision: installed.revision() + 1
            },
        );
        let retried = reopened.read().await.unwrap();
        assert_eq!(retried.revision(), installed.revision() + 1);
        assert_eq!(retried.key_settlement_revision(&key), Some(first));

        let legacy = image::encode(retried.state(), &KeySettlements::new()).unwrap();
        let (legacy_state, legacy_settlements) =
            image::decode(database, retried.revision(), &legacy).unwrap();
        assert!(legacy_state.is_settled(&name));
        assert!(legacy_settlements.is_empty());
        let future = image::encode(
            retried.state(),
            &KeySettlements::from([(key, retried.revision() + 1)]),
        )
        .unwrap();
        assert!(image::decode(database, retried.revision(), &future).is_err());
    }

    #[tokio::test]
    async fn ledger_key_destructor_requires_a_committed_grant_and_exact_provider_confirmation() {
        use rtdb_unit_store::crypt::KeyService;
        use rtdb_testkit::local_key_service::LocalKeyService;

        use crate::ledger::deletion::destroy_key_grant;

        let database = DatabaseId([14; 32]);
        let producer = DatabaseId([15; 32]);
        let cipher = Arc::new(Cipher::new(&[8; 32]).unwrap());
        let ledger = ReclamationLedger::new(Ledger::memory(), database, Arc::clone(&cipher));
        let foreign = ReclamationLedger::new(Ledger::memory(), DatabaseId([16; 32]), cipher);
        let key = KeyName {
            domain: database,
            generation: 1,
        };
        let name = Name::Key(key);
        ledger
            .initialize_with_erasure(
                1,
                Some(ErasureKeyBirth {
                    producer,
                    generation: 1,
                }),
                Bytes::new(),
            )
            .await
            .unwrap();
        foreign.initialize(1, Bytes::new()).await.unwrap();
        let snapshot = ledger.read().await.unwrap();
        let released = release_allocation(snapshot.state(), producer, &name).unwrap();
        snapshot
            .cas(released, "release_allocation", &[])
            .await
            .unwrap();
        let GrantOutcome::Committed { grants, .. } = ledger
            .read()
            .await
            .unwrap()
            .with_fixture_history(&EmptyEdges).grant(1, std::slice::from_ref(&name))
            .await
            .unwrap()
        else {
            panic!("the released key needs a committed grant");
        };
        let [grant] = grants.as_slice() else {
            panic!("expected the exact key grant");
        };

        let (service, retirement) = LocalKeyService::default().with_retirement();
        let other = KeyName {
            generation: 2,
            ..key
        };
        service.create(key).await.unwrap();
        service.create(other).await.unwrap();
        assert!(destroy_key_grant(&foreign, grant, async |key| Ok(retirement.destroy(key).await?.generation)).await.is_err());
        assert!(!service.destroyed(key).await.unwrap());
        assert_eq!(
            ledger.read().await.unwrap().key_settlement_revision(&key),
            None,
        );

        let wrong = destroy_key_grant(&ledger, grant, async |_| Ok(other)).await.unwrap_err();
        assert_eq!(wrong.code, "rtdb.storage/key-destruction-generation");
        assert!(!service.destroyed(key).await.unwrap());

        let confirmed = destroy_key_grant(&ledger, grant, async |key| Ok(retirement.destroy(key).await?.generation)).await.unwrap();
        assert!(service.destroyed(key).await.unwrap());
        assert!(!service.destroyed(other).await.unwrap());
        let before = ledger.read().await.unwrap();
        let first = before.revision() + 1;
        assert_eq!(
            before.settle(&confirmed).await.unwrap(),
            CasOutcome::Committed { revision: first }
        );
        assert_eq!(
            ledger.read().await.unwrap().key_settlement_revision(&key),
            Some(first)
        );
    }

    #[tokio::test]
    async fn ledger_epoch_install_preserves_the_erasure_subrecord() {
        let ledger = ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([0xff; 32]),
            Arc::new(Cipher::new(&[0x42; 32]).unwrap()),
        );
        let erasure = Bytes::from_static(b"the erasure subrecord");
        assert!(ledger.install(6).await.is_err());
        let initial = ledger.initialize(6, erasure.clone()).await.unwrap();
        assert_eq!(initial.revision(), 1);
        assert!(ledger.initialize(7, Bytes::new()).await.is_err());
        let installed = ledger.install(7).await.unwrap();
        assert_eq!(installed.database(), DatabaseId([0xff; 32]));
        assert_eq!(installed.epoch(), 7);
        assert_eq!(installed.revision(), 2);
        assert_eq!(ledger.install(7).await.unwrap(), installed);
        assert!(ledger.install(6).await.is_err());
        let snapshot = ledger.read().await.unwrap();
        assert_eq!(snapshot.erasure(), &erasure);
        assert!(snapshot.state().require_installed(7).is_ok());
    }

    #[tokio::test]
    async fn ledger_bytes_are_bound_to_the_database_and_revision() {
        let storage = Ledger::memory();
        let cipher = Arc::new(Cipher::new(&[3; 32]).unwrap());
        let first =
            ReclamationLedger::new(storage.clone(), DatabaseId([1; 32]), Arc::clone(&cipher));
        first.initialize(1, Bytes::new()).await.unwrap();
        let other = ReclamationLedger::new(storage.clone(), DatabaseId([2; 32]), cipher);
        assert!(other.read().await.is_err());

        let raw = storage.read().await.unwrap();
        let replay = raw.bytes().unwrap().clone();
        assert_eq!(
            raw.cas(replay).await.unwrap(),
            CasOutcome::Committed { revision: 2 }
        );
        assert!(first.read().await.is_err());
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn ledger_grant_reaches_the_configured_remote_provider_at_its_scoped_path() {
        use object_store::{
            ObjectStore as ProviderStore, ObjectStoreExt, memory::InMemory, path::Path,
        };

        use rtdb_unit_store::remote::{ExactAllocationDeletion, RemoteStore};

        struct Provider(Arc<dyn ProviderStore>);

        #[async_trait::async_trait]
        impl ExactAllocationDeletion for Provider {
            async fn erase(
                &self,
                key: &ObjectKey,
                path: &Path,
            ) -> rtdb_blob::error::Result<DeleteOutcome> {
                assert_eq!(path, &Path::from(format!("part/{key}")));
                self.0.delete(path).await.unwrap();
                assert!(matches!(
                    self.0.head(path).await,
                    Err(object_store::Error::NotFound { .. })
                ));
                Ok(DeleteOutcome::Deleted)
            }
        }

        let provider: Arc<dyn ProviderStore> = Arc::new(InMemory::new());
        let ordinary = RemoteStore::new(provider.clone(), Some(ObjectKey::new("part").unwrap()));
        let granted = ordinary
            .clone()
            .with_exact_allocation_deletion(Arc::new(Provider(provider)));
        let ledger = Arc::new(ReclamationLedger::new(
            ordinary.reclamation_ledger().unwrap(),
            DatabaseId([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::new(ordinary.clone()));
        let body = Bytes::from_static(b"same bytes");
        let retired = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        let kept = writer
            .put_at(0, &EmptyEdges, &[], body.clone())
            .await
            .unwrap();
        writer.release(&retired).await.unwrap();
        let retired = ObjectCoordinate::Default(retired.name);
        let kept = ObjectCoordinate::Default(kept.name);
        let GrantOutcome::Committed { grants, .. } = ledger
            .read()
            .await
            .unwrap()
            .with_fixture_history(&EmptyEdges).grant(1, &[retired.name()])
            .await
            .unwrap()
        else {
            panic!("the released name must receive a grant");
        };
        let ordinary = ReclamationDeleter::new(&ledger, Arc::new(ordinary));
        assert!(ordinary.delete_grant(&grants[0]).await.is_err());
        let provider = ReclamationDeleter::new(&ledger, Arc::new(granted.clone()));
        assert_eq!(
            provider.delete_grant(&grants[0]).await.unwrap().outcome(),
            DeleteOutcome::Deleted
        );
        assert!(matches!(
            granted.read_object(&retired.key().unwrap(), ObjectRead::Whole).await,
            Err(Error::MissingObject(_))
        ));
        assert_eq!(granted.read_object(&kept.key().unwrap(), ObjectRead::Whole).await.unwrap(), body);
    }

    #[tokio::test]
    async fn ledger_terminal_arm_emits_only_the_prepared_ledger_record() {
        use crate::erase::{
            arm::{Arm, ArmPolicy, ArmSample},
            disposal::{DisposalRecord, TerminalReadback, arm_disposal, disposal_inventory},
            state::ErasureState,
        };

        let database = DatabaseId([19; 32]);
        let ledger = ReclamationLedger::new(
            Ledger::memory(),
            database,
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        );
        let initial = ErasureState::new(database, 1, rtdb_budget::kernel::ErasureProfile::Qualified);
        ledger
            .initialize_with_erasure(
                1,
                Some(ErasureKeyBirth {
                    producer: database,
                    generation: 1,
                }),
                encode_erasure_state(&initial).unwrap(),
            )
            .await
            .unwrap();
        ledger
            .read()
            .await
            .unwrap()
            .advance_head(1, 3, &EmptyEdges)
            .await
            .unwrap();
        let plan = disposal_inventory(2, [1], |_| Default::default());
        let op = plan.disposal_op::<()>(database, |_| [6; 32]);
        let receipt = DisposalRecord::from_readback(plan, 3, [7; 32], &op, |_| [6; 32]).unwrap();
        let terminal = TerminalReadback {
            database_id: database,
            final_database_position: 3,
            last_record_digest: [7; 32],
            terminal_digest: [9; 32],
        };
        let Arm::Propose { next, .. } = arm_disposal(
            &initial,
            receipt,
            terminal,
            ArmSample {
                wall_micros: 10_000_000,
                monotonic_ns: 500,
            },
            ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap(),
        )
        .unwrap() else {
            panic!("a new disposal arm must propose a deadline");
        };
        let arm = next.erasure_image().disposal.unwrap();
        let change = |acknowledged| CasChange::TerminalArm {
            terminal,
            attempt: arm.deadline.attempt,
            deadline_micros: arm.deadline.due_micros,
            acknowledged,
        };

        let before = ledger.read().await.unwrap();
        let revision = before.revision();
        assert!(
            before
                .commit_erasure_change(1, None, change(true), |_, _| encode_erasure_state(&next),)
                .await
                .is_err()
        );
        let before = ledger.read().await.unwrap();
        assert_eq!(before.revision(), revision);
        assert!(before.erasure_state(database).unwrap().disposal().is_none());
        assert_eq!(
            before
                .commit_erasure_change(1, None, change(false), |_, _| encode_erasure_state(&next),)
                .await
                .unwrap(),
            CasOutcome::Committed {
                revision: revision + 1
            },
        );
        assert_eq!(
            ledger
                .read()
                .await
                .unwrap()
                .erasure_state(database)
                .unwrap(),
            *next
        );
    }

    #[tokio::test]
    async fn ledger_commits_erasure_and_key_birth_without_replacing_existing_grants() {
        let database = DatabaseId([4; 32]);
        let producer = DatabaseId([5; 32]);
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            database,
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let birth = |generation| ErasureKeyBirth {
            producer,
            generation,
        };
        let initialize = Bytes::from_static(b"generation 1");
        let rotate = Bytes::from_static(b"generation 2");
        ledger
            .initialize_with_erasure(1, Some(birth(1)), initialize.clone())
            .await
            .unwrap();
        let initial = ledger.read().await.unwrap();
        assert_eq!(initial.revision(), 1);
        assert_eq!(initial.erasure(), &initialize);
        assert!(
            initial
                .state()
                .to_image()
                .allocations
                .contains_key(&Name::Key(KeyName {
                    domain: database,
                    generation: 1
                }))
        );

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let writer = AllocationWriter::new(Arc::clone(&ledger), store);
        let retired = writer
            .put_at(0, &EmptyEdges, &[], Bytes::from_static(b"retired"))
            .await
            .unwrap();
        writer.release(&retired).await.unwrap();
        let name = ObjectCoordinate::Default(retired.name).name();
        let GrantOutcome::Committed { grants, .. } = ledger
            .read()
            .await
            .unwrap()
            .with_fixture_history(&EmptyEdges).grant(1, &[name])
            .await
            .unwrap()
        else {
            panic!("the released object must receive its grant");
        };

        let stale = ledger.read().await.unwrap();
        let installed = ledger.install(2).await.unwrap();
        assert_eq!(
            stale
                .commit_erasure(1, Some(birth(2)), |_, _| Ok(rotate.clone()))
                .await
                .unwrap(),
            CasOutcome::Conflict
        );

        let current = ledger.read().await.unwrap();
        assert_eq!(current.revision(), installed.revision());
        assert_eq!(current.erasure(), &initialize);
        let next = current.revision() + 1;
        assert_eq!(
            current
                .commit_erasure(2, Some(birth(2)), |_, erasure| {
                    assert_eq!(erasure, &initialize);
                    Ok(rotate.clone())
                })
                .await
                .unwrap(),
            CasOutcome::Committed { revision: next }
        );
        let reopened = ledger.read().await.unwrap();
        assert_eq!(reopened.revision(), next);
        assert_eq!(reopened.erasure(), &rotate);
        assert_eq!(reopened.pending_grants().collect::<Vec<_>>(), grants);
        let allocations = reopened.state().to_image().allocations;
        for generation in [1, 2] {
            assert!(allocations.contains_key(&Name::Key(KeyName {
                domain: database,
                generation
            })));
        }
    }

    #[tokio::test]
    async fn ledger_erasure_clip_commits_the_cut_and_erasure_state_together() {
        use crate::erase::{
            arm::admit_erase_recorded,
            state::Scope,
            rotation::plan_rotation,
            clip::clipped_key_candidates,
        };
        use {rtdb_value::id::{Iid, TableRef}, crate::erase::settlement::Erasure};

        let database = DatabaseId([4; 32]);
        let producer = DatabaseId([5; 32]);
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            database,
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let initial = ErasureState::new(database, 1, rtdb_budget::kernel::ErasureProfile::Qualified);
        let birth = |generation| ErasureKeyBirth {
            producer,
            generation,
        };
        ledger
            .initialize_with_erasure(1, Some(birth(1)), encode_erasure_state(&initial).unwrap())
            .await
            .unwrap();
        let erase_at = 9;
        let rotation_cut = 12;
        let head = 13;
        ledger
            .read()
            .await
            .unwrap()
            .advance_head(1, head, &EmptyEdges)
            .await
            .unwrap();
        let pending = Some((erase_at + 1, Some(Erasure::Pending)));
        let record = admit_erase_recorded(database, erase_at + 1, erase_at, erase_at, pending).unwrap();
        assert!(admit_erase_recorded(database, erase_at + 1, erase_at, erase_at - 1, pending).is_err());
        let wrong_record = admit_erase_recorded(database, erase_at + 1, erase_at + 1, erase_at + 1, pending).unwrap();
        let foreign_record = admit_erase_recorded(DatabaseId([8; 32]), erase_at + 1, erase_at, erase_at, pending).unwrap();
        let erase = Erase {
            at: erase_at,
            bound: erase_at,
            scope: Scope::from_entities([(TableRef::new("public", "people"), Iid([1; 16]))]),
        };
        let readback = CommittedErase { database_id: database, position: erase_at, digest: [3; 32] };
        let sample = ArmSample { wall_micros: 0, monotonic_ns: 0 };
        let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
        let snapshot = ledger.read().await.unwrap();
        assert!(snapshot.arm_recorded_erase(1, producer, foreign_record, erase.clone(), readback, sample, policy).await.is_err());
        let snapshot = ledger.read().await.unwrap();
        assert!(snapshot.arm_recorded_erase(1, producer, wrong_record, erase.clone(), readback, sample, policy).await.is_err());
        let snapshot = ledger.read().await.unwrap();
        assert_eq!(snapshot.erasure_state(database).unwrap().current(), 1);
        let RecordedArm::Proposed(attempt) = snapshot.arm_recorded_erase(
            1, producer, record, erase.clone(), readback, sample, policy,
        ).await.unwrap() else { panic!("the recorded erase must allocate a generation") };
        let proposed = ledger.read().await.unwrap();
        assert_eq!(proposed.erasure_state(database).unwrap().current(), 2);
        assert!(proposed.erasure_state(database).unwrap().armed()[&erase_at].deadline.acknowledged_at().is_none());
        proposed.confirm_erase_arm(1, attempt, 1).await.unwrap();
        let snapshot = ledger.read().await.unwrap();
        let armed = snapshot.erasure_state(database).unwrap();
        let due = armed.armed()[&erase_at].deadline.acknowledged_at().unwrap();
        let revision = snapshot.revision();
        assert_eq!(snapshot.arm_recorded_erase(1, producer, record, erase, readback, sample, policy).await.unwrap(),
            RecordedArm::Acknowledged { generation: 2, due });
        assert_eq!(ledger.read().await.unwrap().revision(), revision);

        let key = |generation| {
            Name::Key(KeyName {
                domain: database,
                generation,
            })
        };
        let producer = AllocationWriter::new(Arc::clone(&ledger), Arc::new(MemoryStore::default()));
        let manifest = producer
            .put_at(
                head,
                &EmptyEdges,
                &[Edge {
                    name: key(2),
                    digest: [0; 32],
                }],
                Bytes::from_static(b"rotation checkpoint"),
            )
            .await
            .unwrap();
        let manifest_name = ObjectCoordinate::Default(manifest.name).name();
        let cover = CheckpointEdges(Edge {
            name: manifest_name.clone(),
            digest: manifest.digest,
        });
        ledger
            .read()
            .await
            .unwrap()
            .retain_checkpoint(
                1,
                RecoveryCheckpoint {
                    id: 1,
                    root: RootId(1),
                    through: rotation_cut,
                    cover: &cover,
                },
                crate::ledger::DEFAULT_RECOVERY_ROOTS,
                &EmptyEdges,
            )
            .await
            .unwrap();
        ledger
            .read()
            .await
            .unwrap()
            .with_fixture_history(&EmptyEdges)
            .commit_erase_rotation(
                1,
                RotationReadback {
                    database_id: database, through: rotation_cut, generation: 2,
                    manifest: manifest_name, manifest_digest: manifest.digest,
                },
                &BTreeMap::new(), &plan_rotation(&armed, &BTreeMap::new()).unwrap(), &BTreeMap::new(),
            )
            .await
            .unwrap();

        let plan = EraseClip {
            at: erase_at,
            now_micros: due,
        };
        let stale = ledger.read().await.unwrap();
        let before = stale.erasure().clone();
        let installed = ledger.install(2).await.unwrap();
        assert_eq!(
            stale
                .with_fixture_history(&EmptyEdges).commit_erasure_clip(database, 1, plan.clone(), &BTreeMap::new())
                .await
                .unwrap(),
            CasOutcome::Conflict,
        );
        let current = ledger.read().await.unwrap();
        assert_eq!(current.state().cut_floor(), 0);
        assert_eq!(current.erasure(), &before);
        assert_eq!(
            current
                .with_fixture_history(&EmptyEdges).commit_erasure_clip(database, 2, plan, &BTreeMap::new())
                .await
                .unwrap(),
            CasOutcome::Committed {
                revision: installed.revision() + 1
            },
        );
        let committed = ledger.read().await.unwrap();
        assert_eq!(committed.state().cut_floor(), rotation_cut);
        assert_eq!(
            clipped_key_candidates(
                &committed.erasure_state(database).unwrap(),
                committed.state()
            ),
            [key(1)].into(),
        );
    }

    #[tokio::test]
    async fn ledger_advances_the_applied_head_with_an_ordered_hold_and_release() {
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([4; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::new(MemoryStore::default()));
        let stored = writer
            .put_at(0, &EmptyEdges, &[], Bytes::from_static(b"archive input"))
            .await
            .unwrap();
        writer.release(&stored).await.unwrap();
        let name = ObjectCoordinate::Default(stored.name).name();
        let id = 19;
        let create = [AppliedHoldChange::Retain {
            id,
            root: RootId(7),
            target: Target {
                names: [name.clone()].into(),
                cuts: None,
                from: Some(1),
            },
        }];
        let release = [AppliedHoldChange::Release { id }];
        let release_prefix = || AppliedHoldChanges {
            after: 1,
            through: 2,
            changes: &release,
        };
        let initial = ledger.read().await.unwrap();
        let revision = initial.revision();
        assert_eq!(
            ledger
                .read()
                .await
                .unwrap()
                .advance_head_with_holds(1, &EmptyEdges, release_prefix())
                .await
                .unwrap(),
            CasOutcome::Conflict,
        );
        assert_eq!(
            initial
                .advance_head_with_holds(
                    1,
                    &EmptyEdges,
                    AppliedHoldChanges {
                        after: 0,
                        through: 1,
                        changes: &create
                    },
                )
                .await
                .unwrap(),
            CasOutcome::Committed {
                revision: revision + 1
            },
        );
        let held = ledger.read().await.unwrap();
        assert_eq!(held.state().head(), 1);
        assert!(
            held.state()
                .roots()
                .any(|(root, value)| { root == RootId(7) && value.owner == Owner::Hold(id) })
        );
        assert!(matches!(
            held.with_fixture_history(&EmptyEdges).grant(1, std::slice::from_ref(&name))
                .await
                .unwrap(),
            GrantOutcome::NoEligibleObjects,
        ));
        assert!(
            ledger
                .read()
                .await
                .unwrap()
                .with_fixture_history(&EmptyEdges).grant_replica_trim(1, 1)
                .await
                .is_err()
        );

        let after = ledger.read().await.unwrap();
        assert_eq!(
            after
                .advance_head_with_holds(1, &EmptyEdges, release_prefix())
                .await
                .unwrap(),
            CasOutcome::Committed {
                revision: revision + 2
            },
        );
        let released = ledger.read().await.unwrap();
        assert_eq!(released.state().head(), 2);
        assert!(
            !released
                .state()
                .roots()
                .any(|(_, root)| root.owner == Owner::Hold(id))
        );
        assert!(matches!(
            released.with_fixture_history(&EmptyEdges).grant(1, &[name]).await.unwrap(),
            GrantOutcome::Committed { .. },
        ));
    }

    #[tokio::test]
    async fn ledger_reopens_the_same_storage_through_an_object_store() {
        let database = DatabaseId([4; 32]);
        let cipher = Arc::new(Cipher::new(&[2; 32]).unwrap());
        let directory = tempfile::tempdir().unwrap();
        let memory: Arc<dyn Retirement> = Arc::new(MemoryStore::default());
        let local: Arc<dyn Retirement> = Arc::new(rtdb_testkit::filesystem::open(directory.path()).unwrap());
        let local_reopened: Arc<dyn Retirement> =
            Arc::new(rtdb_testkit::filesystem::open(directory.path()).unwrap());
        for (original, reopened) in [(Arc::clone(&memory), memory), (local, local_reopened)] {
            let first = ReclamationLedger::new(original.ledger().unwrap(), database, Arc::clone(&cipher));
            let second = ReclamationLedger::new(reopened.ledger().unwrap(), database, Arc::clone(&cipher));
            let installed = first.initialize(7, Bytes::new()).await.unwrap();
            let observed = second.read().await.unwrap();
            assert_eq!(observed.revision(), installed.revision());
            assert_eq!(observed.state().epoch(), Some(7));
            assert!(second.initialize(8, Bytes::new()).await.is_err());
            let wrong_database = ReclamationLedger::new(reopened.ledger().unwrap(), DatabaseId([5; 32]), Arc::clone(&cipher));
            assert!(wrong_database.read().await.is_err());
        }
    }

    #[tokio::test]
    async fn ledger_trim_witnesses_require_a_committed_cover_and_the_exact_source() {
        capture_native_trace();
        let database = DatabaseId([4; 32]);
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            database,
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        let source = Src::External("source".into());
        let intake = SourcePosition::from_parts(20, 0);
        let edges = IntakeHistory(BTreeMap::from([(source.clone(), intake)]));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        assert_eq!(
            ledger
                .read()
                .await
                .unwrap()
                .with_fixture_history(&edges).grant_replica_trim(1, 0)
                .await
                .unwrap(),
            ReplicaTrimOutcome::Baseline,
        );
        assert!(
            ledger
                .read()
                .await
                .unwrap()
                .with_fixture_history(&edges).grant_replica_trim(1, 1)
                .await
                .is_err()
        );
        ledger
            .read()
            .await
            .unwrap()
            .advance_head(1, 3, &edges)
            .await
            .unwrap();
        let objects: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let writer = AllocationWriter::new(Arc::clone(&ledger), objects);
        let checkpoint = writer
            .put_at(3, &edges, &[], Bytes::from_static(b"checkpoint"))
            .await
            .unwrap();
        let cover = CheckpointEdges(Edge {
            name: ObjectCoordinate::Default(checkpoint.name).name(),
            digest: checkpoint.digest,
        });
        ledger
            .read()
            .await
            .unwrap()
            .retain_checkpoint(
                1,
                RecoveryCheckpoint {
                    id: 2,
                    root: RootId(2),
                    through: 2,
                    cover: &cover,
                },
                super::super::DEFAULT_RECOVERY_ROOTS,
                &edges,
            )
            .await
            .unwrap();

        let stale = ledger.read().await.unwrap();
        ledger.install(2).await.unwrap();
        assert_eq!(
            stale.with_fixture_history(&edges).grant_replica_trim(1, 2).await.unwrap(),
            ReplicaTrimOutcome::Conflict,
        );
        assert!(
            ledger
                .read()
                .await
                .unwrap()
                .with_fixture_history(&edges).grant_replica_trim(2, 3)
                .await
                .is_err()
        );
        let ReplicaTrimOutcome::Committed(replica) = ledger
            .read()
            .await
            .unwrap()
            .with_fixture_history(&edges).grant_replica_trim(2, 2)
            .await
            .unwrap()
        else {
            panic!("the covered cut must advance the floor");
        };
        assert_eq!((replica.database(), replica.through()), (database, 2));
        let current = ledger.read().await.unwrap();
        assert_eq!(current.committed_replica_trim(), Some(replica));
        assert!(current.committed_source_trim(&source).is_none());
        let source_floor = current
            .with_fixture_history(&edges).grant_source_trim(2, source.clone(), intake)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                source_floor.database(),
                source_floor.source(),
                source_floor.through()
            ),
            (database, &source, intake)
        );

        let current = ledger.read().await.unwrap();
        assert_eq!(
            current.committed_source_trim(&source),
            Some(source_floor.clone())
        );
        assert!(current.committed_source_trim(&Src::Source).is_none());
        assert_eq!(
            current
                .with_fixture_history(&edges).grant_source_trim(2, source.clone(), intake)
                .await
                .unwrap(),
            Some(source_floor.clone()),
        );
        assert_eq!(
            ledger.read().await.unwrap().revision(),
            source_floor.revision()
        );
    }

    struct IntakeHistory(BTreeMap<Src, SourcePosition>);

    impl SourceWatermarks for IntakeHistory {
        fn intake_at(&self, source: &Src, at: Position) -> Option<SourcePosition> {
            self.0.get(source).copied().filter(|_| at == 2)
        }
    }

    impl Edges for IntakeHistory {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.0)
        }
    }

    #[tokio::test]
    async fn ledger_reopens_with_the_same_grant_after_fencing_the_old_writer() {
        let database = DatabaseId([0xff; 32]);
        let producer = DatabaseId([0xfe; 32]);
        let object = Name::Obj(ObjectName {
            database_id: producer,
            seq: u64::MAX - 1,
        });
        let directory = tempfile::tempdir().unwrap();
        let cipher = Arc::new(Cipher::new(&[5; 32]).unwrap());
        let open = || {
            let store = rtdb_testkit::filesystem::open(directory.path()).unwrap();
            ReclamationLedger::new(store.ledger().unwrap(), database, Arc::clone(&cipher))
        };
        let first = open();
        first.initialize(1, Bytes::new()).await.unwrap();
        let snapshot = first.read().await.unwrap();
        let allocated = create(
            snapshot.state(),
            &EmptyEdges,
            producer,
            &object,
            [0x42; 32],
            &[],
        )
        .unwrap();
        let released = release_allocation(&allocated, producer, &object).unwrap();
        assert_eq!(
            snapshot
                .cas(released, "release_allocation", &[])
                .await
                .unwrap(),
            CasOutcome::Committed { revision: 2 },
        );
        let GrantOutcome::Committed {
            revision: 3,
            grants,
        } = first
            .read()
            .await
            .unwrap()
            .with_fixture_history(&EmptyEdges).grant(1, &[object.clone()])
            .await
            .unwrap()
        else {
            panic!("the released object needs a committed grant");
        };
        let stale = first.read().await.unwrap();
        let successor = open();
        assert_eq!(successor.install(2).await.unwrap().revision(), 4);
        let old_state = stale.state().clone();
        assert_eq!(
            stale.cas(old_state, "stale_fixture", &[]).await.unwrap(),
            CasOutcome::Conflict
        );
        let recovered = successor.read().await.unwrap();
        assert!(recovered.state().require_installed(1).is_err());
        assert_eq!(recovered.pending_grants().collect::<Vec<_>>(), grants);
        assert_eq!(recovered.retry_grant(&object).as_ref(), grants.first());
    }
}
