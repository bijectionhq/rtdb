//! Admission and drain records held by the credential-separated custody owner.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use ring::{
    digest::{SHA256, digest},
    signature::{ED25519, UnparsedPublicKey},
};
use rtdb_storage::{Error, ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::History;

const MAX_RECORD_BYTES: u64 = 1 << 20;
const MAX_ATTEMPTS: usize = 8;
pub(crate) const DUTY_LEASE: Duration = Duration::from_secs(60);
pub(crate) const DUTY_RENEW_INTERVAL: Duration = Duration::from_secs(20);
const DUTY_LEASE_MS: i64 = 60_000;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[repr(u8)]
pub enum CustodyWork {
    Plaintext = 1,
    Egress = 2,
    Copy = 3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct CustodyPlacement {
    pub deployment: Uuid,
    pub incarnation: Uuid,
    pub group: Uuid,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Root {
    pub history: [u8; 32],
    pub verification_key: [u8; 32],
    pub admission_key: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Duty {
    pub root: Uuid,
    pub history: [u8; 32],
    pub kind: CustodyWork,
    pub verification_key: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Operation {
    pub domain: Uuid,
    pub generation: u64,
    pub erase: Uuid,
    pub target: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlIntent {
    pub placement: CustodyPlacement,
    pub transaction: rtdb_types::TransactionKey,
    pub position: rtdb_types::ReplicaPosition,
}

impl SqlIntent {
    pub fn target(self) -> Result<[u8; 32]> {
        sql_target(self.placement, self.transaction, self.position)
    }

    pub(crate) fn signing_bytes(self, domain: Uuid, generation: u64) -> Result<Vec<u8>> {
        statement(b"rtdb.custody/sql-intent/v1\0", &(domain, generation, self))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceErasure {
    pub operation: Operation,
    pub placement: CustodyPlacement,
    pub history: [u8; 32],
    pub original_head: [u8; 32],
    pub selectors: [u8; 32],
    pub first_marker: Option<(rtdb_types::TransactionKey, rtdb_types::ReplicaPosition)>,
    pub signature: Vec<u8>,
}

impl SourceErasure {
    pub fn signing_bytes(&self) -> Result<Vec<u8>> {
        statement(b"rtdb.custody/erasure-projection/v2\0",
            &(self.operation, self.placement, self.history, self.original_head, self.selectors, self.first_marker))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootPrepared {
    pub original_head: [u8; 32],
    pub successor: [u8; 32],
    pub selection: Option<[u8; 32]>,
}

impl RootPrepared {
    pub fn signing_bytes(self, operation: Operation, root: Uuid, history: [u8; 32]) -> Result<Vec<u8>> {
        statement(b"rtdb.custody/root-prepared/v2\0", &(operation, root, history, self))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootDrain {
    pub original_head: [u8; 32],
    pub successor: [u8; 32],
    pub ordered_switch: [u8; 32],
    pub joined_custody: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedRootDrain {
    pub drain: RootDrain,
    pub signature: Vec<u8>,
}

impl RootDrain {
    pub fn signing_bytes(
        self,
        operation: Operation,
        root: Uuid,
        history: [u8; 32],
    ) -> Result<Vec<u8>> {
        statement(
            b"rtdb.custody/root-drain/v1\0",
            &(operation, root, history, self),
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootDestruction {
    pub domain_drain: [u8; 32],
    pub provider_disposition: [u8; 32],
    pub signature: Vec<u8>,
}

impl RootDestruction {
    pub fn signing_bytes(
        &self,
        operation: Operation,
        root: Uuid,
        history: [u8; 32],
    ) -> Result<Vec<u8>> {
        statement(
            b"rtdb.custody/root-destruction/v1\0",
            &(
                operation,
                root,
                history,
                self.domain_drain,
                self.provider_disposition,
            ),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Completion {
    pub operation: Operation,
    pub evidence: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkJoin {
    pub observation: [u8; 32],
    pub signature: Vec<u8>,
}

impl WorkJoin {
    pub fn signing_bytes(
        domain: Uuid,
        generation: u64,
        duty_id: Uuid,
        duty: Duty,
        observation: [u8; 32],
    ) -> Result<Vec<u8>> {
        statement(
            b"rtdb.custody/work-joined/v1\0",
            &(domain, generation, duty_id, duty, observation),
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Work {
    duty: Duty,
    join: Option<WorkJoin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expires_at_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    domain: Uuid,
    generation: u64,
    revision: u64,
    roots: BTreeMap<Uuid, Root>,
    duties: BTreeMap<Uuid, Work>,
    operation: Option<Operation>,
    sql_trigger: Option<SqlIntent>,
    selections: BTreeMap<Uuid, SourceErasure>,
    completed_sql: BTreeMap<Uuid, SqlIntent>,
    sql_intents: BTreeMap<Uuid, SqlIntent>,
    root_preparations: BTreeMap<Uuid, RootPrepared>,
    root_drains: BTreeMap<Uuid, SignedRootDrain>,
    destruction: BTreeMap<Uuid, RootDestruction>,
    last_completed: Option<Completion>,
    completed_operations: BTreeSet<Uuid>,
}

impl State {
    fn new(domain: Uuid) -> Self {
        Self {
            domain,
            generation: 1,
            revision: 0,
            roots: BTreeMap::new(),
            duties: BTreeMap::new(),
            operation: None,
            sql_trigger: None,
            selections: BTreeMap::new(),
            completed_sql: BTreeMap::new(),
            sql_intents: BTreeMap::new(),
            root_preparations: BTreeMap::new(),
            root_drains: BTreeMap::new(),
            destruction: BTreeMap::new(),
            last_completed: None,
            completed_operations: BTreeSet::new(),
        }
    }

    fn require_open(&self, generation: u64) -> Result<()> {
        if generation != self.generation || self.operation.is_some() {
            return Err(conflict("The custody generation no longer admits work"));
        }
        Ok(())
    }

    fn sql_root(&self, source: Uuid) -> Option<&Root> {
        if self.roots.len() != 1 {
            return None;
        }
        self.roots.get(&source)
    }

    fn selection(&self) -> Result<Option<[u8; 32]>> {
        if self.sql_trigger.is_some() && self.selections.len() == self.roots.len() {
            return fingerprint(b"rtdb.custody/sql-selection/v1\0", &self.selections).map(Some);
        }
        Ok(None)
    }

    fn view(&self) -> Result<View> {
        let membership = fingerprint(b"rtdb.custody/domain-roots/v3\0", &self.roots)?;
        let roster = self
            .duties
            .iter()
            .map(|(id, work)| (*id, work.duty))
            .collect::<BTreeMap<_, _>>();
        let roster = fingerprint(b"rtdb.custody/domain-roster/v1\0", &roster)?;
        let drained = match self.operation {
            Some(operation)
                if self.root_drains.len() == self.roots.len()
                    && self.duties.values().all(|work| work.join.is_some())
                    && (self.sql_trigger.is_none() || self.root_preparations.len() == self.roots.len()) =>
            {
                Some(fingerprint(
                    b"rtdb.custody/domain-drain/v2\0",
                    &(
                        operation,
                        membership,
                        roster,
                        self.selection()?,
                        &self.root_drains,
                        &self.duties,
                    ),
                )?)
            }
            _ => None,
        };
        Ok(View {
            generation: self.generation,
            operation: self.operation,
            selecting_sql: self.sql_trigger.is_some(),
            next_sql: self.sql_intents.values().copied().find(|intent| self.operation.is_none_or(|operation|
                intent.target().ok() == Some(operation.target))),
            selection: self.selection()?,
            local_selectors: None,
            automatic_sql_source: self.sql_intents.keys().next().copied()
                .filter(|source| self.sql_root(*source).is_some()),
            successors_ready: self.operation.is_some() && self.root_preparations.len() == self.roots.len(),
            ready_to_complete: self.operation.is_some() && self.destruction.len() == self.roots.len(),
            membership,
            roster,
            drained,
            last_completed: self.last_completed,
        })
    }

    fn authorize_root(&self, operation: Operation, root: Uuid, history: [u8; 32]) -> Result<()> {
        if self.operation != Some(operation) || self.roots.get(&root).is_none_or(|enrolled| enrolled.history != history) {
            return Err(conflict("The root is outside the closing custody operation"));
        }
        Ok(())
    }

    fn view_for(&self, action: &Action) -> Result<View> {
        let mut view = self.view()?;
        if let Action::AuthorizeRoot { root, .. } = action {
            view.local_selectors = self.selections.get(root).map(|selected| selected.selectors);
        }
        Ok(view)
    }

    fn reconcile_expired_duties(&mut self, now_ms: i64) {
        self.duties.retain(|_, work| {
            work.join.is_some() || work.expires_at_ms.is_none_or(|until| now_ms < until)
        });
    }

    fn apply(&mut self, action: &Action) -> Result<()> {
        self.apply_at(action, None)
    }

    fn apply_at(&mut self, action: &Action, now_ms: Option<i64>) -> Result<()> {
        if let Some(now_ms) = now_ms {
            self.reconcile_expired_duties(now_ms);
        }
        match action {
            Action::Status => (),
            Action::AuthorizeRoot { operation, root, history } => {
                self.authorize_root(*operation, *root, *history)?;
            }
            Action::Enroll {
                generation,
                root,
                enrollment,
            } => {
                if let Some(prior) = self
                    .roots
                    .get(root)
                    .filter(|_| *generation == self.generation)
                {
                    return if prior == enrollment {
                        Ok(())
                    } else {
                        Err(conflict("A different root history is enrolled"))
                    };
                }
                self.require_open(*generation)?;
                if root.is_nil()
                    || enrollment.history == [0; 32]
                    || enrollment.verification_key == [0; 32]
                    || enrollment.admission_key == [0; 32]
                    || enrollment.admission_key == enrollment.verification_key
                {
                    return Err(conflict("A root needs an exact history and custody signer"));
                }
                self.roots.insert(*root, *enrollment);
            }
            Action::RecordSql { generation, intent, signature } => {
                if *generation != self.generation {
                    return Err(conflict("The SQL initiation belongs to a closed custody generation"));
                }
                let root = intent.placement.deployment;
                let enrollment = self.roots.get(&root)
                    .ok_or_else(|| conflict("The SQL source is outside the custody membership"))?;
                if enrollment.history != installed_history(intent.placement)? {
                    return Err(conflict("The committed erase addresses a different root history"));
                }
                verify(enrollment.admission_key, &intent.signing_bytes(self.domain, *generation)?, signature)?;
                if self.completed_sql.get(&root).is_some_and(|prior|
                    prior.placement == intent.placement && prior.position >= intent.position)
                {
                    return Ok(());
                }
                if self.selections.get(&root).is_some_and(|cut|
                    cut.first_marker != Some((intent.transaction, intent.position)))
                {
                    return Err(conflict("The committed SQL marker differs from the selected root cut"));
                }
                if let Some(prior) = self.sql_intents.get(&root) {
                    if *prior != *intent {
                        return Err(conflict("An earlier committed erase still owns this root's next cut"));
                    }
                } else {
                    self.sql_intents.insert(root, *intent);
                }
            }
            Action::BeginSql { operation, intent, verification_key } => {
                if operation.target != intent.target()? || operation.domain != self.domain
                    || self.sql_intents.get(&intent.placement.deployment) != Some(intent)
                    || self.sql_root(intent.placement.deployment)
                        .is_none_or(|root| root.verification_key != *verification_key)
                {
                    return Err(conflict("The committed SQL erase requires its exact installed root"));
                }
                if self.operation == Some(*operation) && self.sql_trigger != Some(*intent) {
                    return Err(conflict("The closed operation was not initiated by this SQL marker"));
                }
                self.apply(&Action::Begin {
                    operation: operation.erase, target: operation.target, generation: operation.generation,
                })?;
                self.sql_trigger = Some(*intent);
            }
            Action::Begin {
                operation,
                target,
                generation,
            } => {
                let closing = Operation {
                    domain: self.domain,
                    generation: *generation,
                    erase: *operation,
                    target: *target,
                };
                if self.operation == Some(closing) {
                    return Ok(());
                }
                self.require_open(*generation)?;
                if self.roots.is_empty()
                    || operation.is_nil()
                    || *target == [0; 32]
                    || self.completed_operations.contains(operation)
                {
                    return Err(conflict(
                        "Erasure requires enrolled roots and an exact target",
                    ));
                }
                self.operation = Some(closing);
            }
            Action::SelectSourceErasure { source } => {
                if self.operation != Some(source.operation) || self.sql_trigger.is_none()
                    || source.original_head == [0; 32] || source.selectors == [0; 32]
                {
                    return Err(conflict("The authenticated SQL selection belongs to another operation"));
                }
                let deployment = source.placement.deployment;
                let history = installed_history(source.placement)?;
                let root = self.roots.get(&deployment)
                    .filter(|root| root.history == source.history && root.history == history)
                    .ok_or_else(|| conflict("The SQL selection belongs to a different root history"))?;
                if self.sql_intents.get(&deployment).is_some_and(|intent|
                    source.first_marker != Some((intent.transaction, intent.position)))
                {
                    return Err(conflict("The SQL selection differs from the first committed marker"));
                }
                verify(root.verification_key, &source.signing_bytes()?, &source.signature)?;
                if self.selections.get(&deployment).is_some_and(|selected| selected != source) {
                    return Err(conflict("A different source cut already owns this root's selection"));
                }
                self.selections.insert(deployment, source.clone());
            }
            Action::Admit {
                generation,
                id,
                duty,
            } => {
                self.require_open(*generation)?;
                if id.is_nil()
                    || self
                        .roots
                        .get(&duty.root)
                        .is_none_or(|root| root.history != duty.history)
                    || duty.verification_key == [0; 32]
                {
                    return Err(conflict(
                        "Work must name an enrolled root and its drain signer",
                    ));
                }
                if let Some(prior) = self.duties.get(id) {
                    return if prior.duty == *duty {
                        Ok(())
                    } else {
                        Err(conflict("The duty identifier is already in use"))
                    };
                }
                self.duties.insert(
                    *id,
                    Work {
                        duty: *duty,
                        join: None,
                        expires_at_ms: now_ms.map(|now| now.saturating_add(DUTY_LEASE_MS)),
                    },
                );
            }
            Action::AdmitWorker {
                generation,
                id,
                duty,
                signature,
            } => {
                let enrollment = self
                    .roots
                    .get(&duty.root)
                    .ok_or_else(|| conflict("The worker is outside the custody membership"))?;
                verify(
                    enrollment.admission_key,
                    &admission_bytes(self.domain, *generation, *id, *duty)?,
                    signature,
                )?;
                self.apply_at(&Action::Admit {
                    generation: *generation,
                    id: *id,
                    duty: *duty,
                }, now_ms)?;
            }
            Action::RenewWorker {
                generation,
                id,
                signature,
            } => {
                if *generation < self.generation {
                    return Ok(());
                }
                if self.generation != *generation {
                    return Err(conflict("The lease renewal belongs to another custody generation"));
                }
                let Some(work) = self.duties.get_mut(id) else {
                    return Err(conflict("The custody work duty has already expired or finished"));
                };
                verify(
                    work.duty.verification_key,
                    &renew_bytes(self.domain, *generation, *id)?,
                    signature,
                )?;
                if work.join.is_none() && let Some(now_ms) = now_ms {
                    work.expires_at_ms = Some(now_ms.saturating_add(DUTY_LEASE_MS));
                }
            }
            Action::Join {
                generation,
                id,
                join,
            } => {
                if *generation < self.generation {
                    return Ok(());
                }
                if self.generation != *generation || join.observation == [0; 32] {
                    return Err(conflict("The drain observation belongs to different work"));
                }
                let Some(work) = self.duties.get_mut(id) else {
                    return Ok(());
                };
                let bytes = WorkJoin::signing_bytes(
                    self.domain,
                    *generation,
                    *id,
                    work.duty,
                    join.observation,
                )?;
                verify(work.duty.verification_key, &bytes, &join.signature)?;
                if self.operation.is_none() {
                    // Finished work leaves the open roster. A racing closure
                    // either includes its signed observation or sees it absent.
                    self.duties.remove(id);
                } else if let Some(prior) = &work.join {
                    if prior != join {
                        return Err(conflict(
                            "This work already has a different drain observation",
                        ));
                    }
                } else {
                    work.join = Some(join.clone());
                }
            }
            Action::PrepareRoot { operation, root, prepared, signature } => {
                let member = self.roots.get(root).ok_or_else(|| conflict("The prepared root is outside the custody membership"))?;
                if self.operation != Some(*operation) || prepared.original_head == [0; 32]
                    || prepared.successor == [0; 32]
                    || self.selection()? != prepared.selection
                    || (self.sql_trigger.is_some() && prepared.selection.is_none())
                {
                    return Err(conflict("The prepared successor belongs to another ordered cut"));
                }
                verify(member.verification_key, &prepared.signing_bytes(*operation, *root, member.history)?, signature)?;
                if self.root_preparations.get(root).is_some_and(|prior| prior != prepared) {
                    return Err(conflict("The root already prepared a different successor"));
                }
                self.root_preparations.insert(*root, *prepared);
            }
            Action::RootDrain {
                operation,
                root,
                evidence,
            } => {
                if self.operation != Some(*operation)
                    || (self.sql_trigger.is_some() && self.root_preparations.len() != self.roots.len())
                {
                    return Err(conflict(
                        "The root cut does not belong to a prepared closing operation",
                    ));
                }
                let enrolled = self
                    .roots
                    .get(root)
                    .ok_or_else(|| conflict("The root is outside the closed membership"))?;
                let drain = evidence.drain;
                if self.root_preparations.get(root).is_some_and(|prepared|
                    prepared.original_head != drain.original_head || prepared.successor != drain.successor)
                {
                    return Err(conflict("The root drained a different successor"));
                }
                if [
                    drain.original_head,
                    drain.successor,
                    drain.ordered_switch,
                    drain.joined_custody,
                ]
                .contains(&[0; 32])
                {
                    return Err(conflict("The root lacks exact switch and drain evidence"));
                }
                verify(
                    enrolled.verification_key,
                    &drain.signing_bytes(*operation, *root, enrolled.history)?,
                    &evidence.signature,
                )?;
                if let Some(prior) = self.root_drains.get(root) {
                    return if prior == evidence {
                        Ok(())
                    } else {
                        Err(conflict(
                            "The root already supplied different erasure evidence",
                        ))
                    };
                }
                self.root_drains.insert(*root, evidence.clone());
            }
            Action::RootDestruction {
                operation,
                root,
                evidence,
            } => {
                if self.operation != Some(*operation)
                    || self.view()?.drained != Some(evidence.domain_drain)
                    || evidence.provider_disposition == [0; 32]
                {
                    return Err(conflict(
                        "Provider destruction requires the complete domain drain",
                    ));
                }
                let enrolled = self
                    .roots
                    .get(root)
                    .ok_or_else(|| conflict("The root is outside the closed membership"))?;
                verify(
                    enrolled.verification_key,
                    &evidence.signing_bytes(*operation, *root, enrolled.history)?,
                    &evidence.signature,
                )?;
                if let Some(prior) = self.destruction.get(root) {
                    return if prior == evidence {
                        Ok(())
                    } else {
                        Err(conflict(
                            "The root already supplied a different provider result",
                        ))
                    };
                }
                self.destruction.insert(*root, evidence.clone());
            }
            Action::Complete { operation } => {
                if self
                    .last_completed
                    .is_some_and(|completion| completion.operation == *operation)
                {
                    return Ok(());
                }
                if self.operation != Some(*operation) || self.destruction.len() != self.roots.len()
                {
                    return Err(conflict(
                        "The provider has not settled every root in the domain",
                    ));
                }
                for (root, selected) in &self.selections {
                    if let Some(intent) = self.sql_intents.remove(root) {
                        self.completed_sql.insert(*root, intent);
                    } else if let Some((transaction, position)) = selected.first_marker {
                        // A root may have applied its first erase after closure
                        // and signed it before the driver reported the marker.
                        self.completed_sql.insert(*root, SqlIntent {
                            placement: selected.placement, transaction, position,
                        });
                    }
                }
                let evidence = fingerprint(
                    b"rtdb.custody/domain-destruction/v1\0",
                    &(*operation, &self.destruction),
                )?;
                self.last_completed = Some(Completion {
                    operation: *operation,
                    evidence,
                });
                self.completed_operations.insert(operation.erase);
                self.generation = self
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| conflict("The custody generation space is exhausted"))?;
                self.operation = None;
                self.sql_trigger = None;
                self.selections.clear();
                self.duties.clear();
                self.root_preparations.clear();
                self.root_drains.clear();
                self.destruction.clear();
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Status,
    AuthorizeRoot {
        operation: Operation,
        root: Uuid,
        history: [u8; 32],
    },
    Enroll {
        generation: u64,
        root: Uuid,
        enrollment: Root,
    },
    RecordSql {
        generation: u64,
        intent: SqlIntent,
        signature: Vec<u8>,
    },
    BeginSql {
        operation: Operation,
        intent: SqlIntent,
        verification_key: [u8; 32],
    },
    Begin {
        operation: Uuid,
        target: [u8; 32],
        generation: u64,
    },
    #[serde(skip)]
    SelectSourceErasure { source: SourceErasure },
    Admit {
        generation: u64,
        id: Uuid,
        duty: Duty,
    },
    AdmitWorker {
        generation: u64,
        id: Uuid,
        duty: Duty,
        signature: Vec<u8>,
    },
    RenewWorker {
        generation: u64,
        id: Uuid,
        signature: Vec<u8>,
    },
    Join {
        generation: u64,
        id: Uuid,
        join: WorkJoin,
    },
    PrepareRoot { operation: Operation, root: Uuid, prepared: RootPrepared, signature: Vec<u8> },
    RootDrain {
        operation: Operation,
        root: Uuid,
        evidence: SignedRootDrain,
    },
    RootDestruction {
        operation: Operation,
        root: Uuid,
        evidence: RootDestruction,
    },
    Complete {
        operation: Operation,
    },
}

impl Action {
    pub(super) fn requires_custodian(&self) -> bool {
        matches!(
            self,
            Self::AuthorizeRoot { .. }
                | Self::Enroll { .. }
                | Self::Begin { .. }
                | Self::BeginSql { .. }
                | Self::Admit { .. }
                | Self::PrepareRoot { .. }
                | Self::RootDrain { .. }
                | Self::RootDestruction { .. }
                | Self::Complete { .. }
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct View {
    pub generation: u64,
    pub operation: Option<Operation>,
    pub selecting_sql: bool,
    pub next_sql: Option<SqlIntent>,
    pub selection: Option<[u8; 32]>,
    pub local_selectors: Option<[u8; 32]>,
    pub automatic_sql_source: Option<Uuid>,
    pub successors_ready: bool,
    pub ready_to_complete: bool,
    pub membership: [u8; 32],
    pub roster: [u8; 32],
    pub drained: Option<[u8; 32]>,
    pub last_completed: Option<Completion>,
}

/// The directory domain is scoped to the original broker namespace and lineage.
pub fn directory_domain(namespace: [u8; 32], organisation: &str, lineage: &str) -> Result<Uuid> {
    let identity = fingerprint(
        b"rtdb.custody/directory-domain/v1\0",
        &(namespace, organisation, lineage),
    )?;
    Ok(Uuid::from_bytes(
        identity[..16].try_into().expect("UUID width"),
    ))
}

pub(super) fn directory_history(history: History) -> Result<[u8; 32]> {
    fingerprint(b"rtdb.custody/directory-root/v1\0", &history)
}

pub(crate) fn installed_history(
    placement: CustodyPlacement,
) -> Result<[u8; 32]> {
    fingerprint(b"rtdb.custody/installed-root/v1\0", &placement)
}

pub fn sql_target(
    placement: CustodyPlacement,
    transaction: rtdb_types::TransactionKey,
    position: rtdb_types::ReplicaPosition,
) -> Result<[u8; 32]> {
    fingerprint(
        b"rtdb.custody/sql-erasure-target/v1\0",
        &(placement, transaction, position),
    )
}

pub(crate) fn admission_bytes(
    domain: Uuid,
    generation: u64,
    id: Uuid,
    duty: Duty,
) -> Result<Vec<u8>> {
    statement(
        b"rtdb.custody/work-admission/v1\0",
        &(domain, generation, id, duty),
    )
}

pub(crate) fn renew_bytes(domain: Uuid, generation: u64, id: Uuid) -> Result<Vec<u8>> {
    statement(b"rtdb.custody/work-renew/v1\0", &(domain, generation, id))
}

fn verify(key: [u8; 32], message: &[u8], signature: &[u8]) -> Result<()> {
    UnparsedPublicKey::new(&ED25519, key)
        .verify(message, signature)
        .map_err(|_| conflict("The enrolled custody signer did not attest this evidence"))
}

fn statement<T: Serialize>(tag: &[u8], payload: &T) -> Result<Vec<u8>> {
    let mut bytes = tag.to_vec();
    serde_json::to_writer(&mut bytes, payload)
        .map_err(|error| Anomaly::fault("rtdb.multi/custody-domain-encoding", error.to_string()))?;
    Ok(bytes)
}

fn fingerprint<T: Serialize>(tag: &[u8], payload: &T) -> Result<[u8; 32]> {
    Ok(digest(&SHA256, &statement(tag, payload)?)
        .as_ref()
        .try_into()
        .expect("SHA-256 width"))
}

pub(super) fn conflict(message: &str) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.multi/custody-domain",
        message,
    )
}

fn record_key(domain: Uuid, revision: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!(
        "~custody-domains/{domain}/{revision:020}"
    ))?)
}

async fn exists(store: &dyn ObjectStore, domain: Uuid, revision: u64) -> Result<bool> {
    match store.head_fresh(&record_key(domain, revision)?).await {
        Ok(_) => Ok(true),
        Err(Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

async fn load(store: &dyn ObjectStore, domain: Uuid) -> Result<State> {
    // Compare-and-create successors leave a contiguous immutable sequence.
    // Probe it directly so a long-running domain need not list its history.
    let mut lower = 0;
    let mut upper: u64 = 1;
    while exists(store, domain, upper).await? {
        lower = upper;
        upper = upper.checked_mul(2).unwrap_or(u64::MAX);
        if lower == upper {
            return Err(conflict("The domain revision space is exhausted"));
        }
    }
    while upper - lower > 1 {
        let middle = lower + (upper - lower) / 2;
        if exists(store, domain, middle).await? {
            lower = middle;
        } else {
            upper = middle;
        }
    }
    if lower == 0 {
        return Ok(State::new(domain));
    }
    let key = record_key(domain, lower)?;
    let size = store.head_fresh(&key).await?.size;
    if size > MAX_RECORD_BYTES {
        return Err(conflict("The domain record exceeds its reservation"));
    }
    let bytes = store.get_fresh_exact(&key, size as usize).await?;
    let state: State = serde_json::from_slice(&bytes)
        .map_err(|error| Anomaly::fault("rtdb.multi/custody-domain-encoding", error.to_string()))?;
    if state.domain != domain || state.revision != lower || state.generation == 0 {
        return Err(conflict("The domain ledger returned a different revision"));
    }
    Ok(state)
}

pub(super) async fn execute(store: &dyn ObjectStore, domain: Uuid, action: Action) -> Result<View> {
    if domain.is_nil() {
        return Err(conflict("The custody domain has no identity"));
    }
    for _ in 0..MAX_ATTEMPTS {
        let state = load(store, domain).await?;
        let mut next = state.clone();
        next.apply_at(&action, Some(rtdb_directory::now_ms()))?;
        if next == state {
            return next.view_for(&action);
        }
        next.revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| conflict("The domain revision space is exhausted"))?;
        let key = record_key(domain, next.revision)?;
        let bytes = serde_json::to_vec(&next).map_err(|error| {
            Anomaly::fault("rtdb.multi/custody-domain-encoding", error.to_string())
        })?;
        if bytes.len() as u64 > MAX_RECORD_BYTES {
            return Err(conflict(
                "The domain exceeded its enrolled custody reservation",
            ));
        }
        match store.put(&key, Bytes::from(bytes)).await {
            Ok(()) => return next.view_for(&action),
            Err(Error::ConflictingObject(_)) => (),
            Err(error) => return Err(error.into()),
        }
    }
    Err(Anomaly::new(
        AnomalyCategory::Busy,
        "rtdb.multi/custody-domain-contended",
        "The domain admission ledger kept changing",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custody_placement_preserves_the_signed_record_encoding() {
        let encoded = br#"{"deployment":"00000000-0000-0000-0000-000000000001","incarnation":"00000000-0000-0000-0000-000000000002","group":"00000000-0000-0000-0000-000000000003","generation":4}"#;
        let placement: CustodyPlacement = serde_json::from_slice(encoded).unwrap();
        assert_eq!(serde_json::to_vec(&placement).unwrap(), encoded);
    }
    use ring::signature::{Ed25519KeyPair, KeyPair};

    #[test]
    fn first_sql_intent_requires_the_enrolled_history_and_generation() {
        let mut state = State::new(Uuid::new_v4());
        let admission = Ed25519KeyPair::from_seed_unchecked(&[16; 32]).unwrap();
        let placement = CustodyPlacement {
            deployment: Uuid::new_v4(), incarnation: Uuid::new_v4(),
            group: Uuid::new_v4(), generation: 1,
        };
        let intent = SqlIntent {
            placement,
            transaction: rtdb_types::TransactionKey {
                tx_id: rtdb_types::TxId(9), system_time: rtdb_types::Timestamp(11),
            },
            position: rtdb_types::ReplicaPosition(12),
        };
        state.apply(&Action::Enroll {
            generation: 1, root: placement.deployment,
            enrollment: Root {
                history: installed_history(placement).unwrap(),
                verification_key: [17; 32],
                admission_key: admission.public_key().as_ref().try_into().unwrap(),
            },
        }).unwrap();
        let authority = state.domain;
        let record = |generation, intent: SqlIntent| Action::RecordSql {
            generation, intent,
            signature: admission.sign(&intent.signing_bytes(authority, generation).unwrap()).as_ref().to_vec(),
        };
        assert!(state.apply(&record(2, intent)).is_err());
        state.apply(&record(1, intent)).unwrap();
        state.apply(&record(1, intent)).unwrap();
        let other = SqlIntent { position: rtdb_types::ReplicaPosition(13), ..intent };
        assert!(state.apply(&record(1, other)).is_err());
        let view = state.view().unwrap();
        assert_eq!(view.next_sql, Some(intent));
        assert_eq!(view.automatic_sql_source, Some(placement.deployment));
        assert!(state.operation.is_none());
        state.apply(&Action::Enroll {
            generation: 1, root: Uuid::new_v4(), enrollment: state.roots[&placement.deployment],
        }).unwrap();
        let view = state.view().unwrap();
        assert_eq!(view.next_sql, Some(intent));
        assert_eq!(view.automatic_sql_source, None);
    }

    #[test]
    fn closure_requires_every_enrolled_root_and_every_admitted_duty() {
        let mut state = State::new(Uuid::new_v4());
        let signer = Ed25519KeyPair::from_seed_unchecked(&[17; 32]).unwrap();
        let verification_key = signer.public_key().as_ref().try_into().unwrap();
        let admission = Ed25519KeyPair::from_seed_unchecked(&[16; 32]).unwrap();
        let admission_key = admission.public_key().as_ref().try_into().unwrap();
        let first = Uuid::new_v4();
        let dependent = Uuid::new_v4();
        let enrollment = Root {
            history: [18; 32],
            verification_key,
            admission_key,
        };
        for root in [first, dependent] {
            state
                .apply(&Action::Enroll {
                    generation: 1,
                    root,
                    enrollment,
                })
                .unwrap();
        }
        let duty = Duty {
            root: dependent,
            history: enrollment.history,
            kind: CustodyWork::Copy,
            verification_key,
        };
        let id = Uuid::new_v4();
        let statement = admission_bytes(state.domain, 1, id, duty).unwrap();
        state
            .apply(&Action::AdmitWorker {
                generation: 1,
                id,
                duty,
                signature: admission.sign(&statement).as_ref().to_vec(),
            })
            .unwrap();
        state
            .apply(&Action::Begin {
                operation: Uuid::new_v4(),
                target: [19; 32],
                generation: 1,
            })
            .unwrap();
        let operation = state.operation.unwrap();
        assert!(
            state
                .apply(&Action::Admit {
                    generation: 1,
                    id: Uuid::new_v4(),
                    duty
                })
                .is_err()
        );
        assert!(
            state
                .apply(&Action::Enroll {
                    generation: 1,
                    root: Uuid::new_v4(),
                    enrollment
                })
                .is_err()
        );

        let drain = RootDrain {
            original_head: [20; 32],
            successor: [21; 32],
            ordered_switch: [22; 32],
            joined_custody: [23; 32],
        };
        let signed = |root| SignedRootDrain {
            drain,
            signature: signer
                .sign(
                    &drain
                        .signing_bytes(operation, root, enrollment.history)
                        .unwrap(),
                )
                .as_ref()
                .to_vec(),
        };
        state
            .apply(&Action::RootDrain {
                operation,
                root: first,
                evidence: signed(first),
            })
            .unwrap();
        assert!(
            state
                .apply(&Action::RootDrain {
                    operation,
                    root: dependent,
                    evidence: signed(first)
                })
                .is_err()
        );
        let observation = [24; 32];
        let statement = WorkJoin::signing_bytes(state.domain, 1, id, duty, observation).unwrap();
        let join = WorkJoin {
            observation,
            signature: signer.sign(&statement).as_ref().to_vec(),
        };
        state
            .apply(&Action::Join {
                generation: 1,
                id,
                join,
            })
            .unwrap();
        assert_eq!(state.view().unwrap().drained, None);
        state
            .apply(&Action::RootDrain {
                operation,
                root: dependent,
                evidence: signed(dependent),
            })
            .unwrap();
        let domain_drain = state.view().unwrap().drained.unwrap();

        assert!(state.apply(&Action::Complete { operation }).is_err());
        for root in [first, dependent] {
            let mut evidence = RootDestruction {
                domain_drain,
                provider_disposition: [25; 32],
                signature: Vec::new(),
            };
            evidence.signature = signer
                .sign(
                    &evidence
                        .signing_bytes(operation, root, enrollment.history)
                        .unwrap(),
                )
                .as_ref()
                .to_vec();
            state
                .apply(&Action::RootDestruction {
                    operation,
                    root,
                    evidence,
                })
                .unwrap();
        }
        state.apply(&Action::Complete { operation }).unwrap();
        assert_eq!(state.view().unwrap().generation, 2);
        assert_eq!(
            state.view().unwrap().last_completed.unwrap().operation,
            operation
        );
    }

    #[test]
    fn duty_leases_renew_while_active_and_expire_without_blocking_erasure() {
        let mut state = State::new(Uuid::new_v4());
        let signer = Ed25519KeyPair::from_seed_unchecked(&[31; 32]).unwrap();
        let verification_key = signer.public_key().as_ref().try_into().unwrap();
        let admission = Ed25519KeyPair::from_seed_unchecked(&[32; 32]).unwrap();
        let admission_key = admission.public_key().as_ref().try_into().unwrap();
        let root = Uuid::new_v4();
        let enrollment = Root {
            history: [33; 32],
            verification_key,
            admission_key,
        };
        state
            .apply_at(
                &Action::Enroll {
                    generation: 1,
                    root,
                    enrollment,
                },
                Some(1_000),
            )
            .unwrap();
        let duty = Duty {
            root,
            history: enrollment.history,
            kind: CustodyWork::Plaintext,
            verification_key,
        };
        let id = Uuid::new_v4();
        let statement = admission_bytes(state.domain, 1, id, duty).unwrap();
        state
            .apply_at(
                &Action::AdmitWorker {
                    generation: 1,
                    id,
                    duty,
                    signature: admission.sign(&statement).as_ref().to_vec(),
                },
                Some(1_000),
            )
            .unwrap();
        assert_eq!(state.duties[&id].expires_at_ms, Some(1_000 + DUTY_LEASE_MS));

        let renew_sig = signer
            .sign(&renew_bytes(state.domain, 1, id).unwrap())
            .as_ref()
            .to_vec();
        state
            .apply_at(
                &Action::RenewWorker {
                    generation: 1,
                    id,
                    signature: renew_sig.clone(),
                },
                Some(40_000),
            )
            .unwrap();
        assert_eq!(state.duties[&id].expires_at_ms, Some(40_000 + DUTY_LEASE_MS));

        state
            .apply_at(
                &Action::Begin {
                    operation: Uuid::new_v4(),
                    target: [34; 32],
                    generation: 1,
                },
                Some(50_000),
            )
            .unwrap();
        let operation = state.operation.unwrap();
        let drain = RootDrain {
            original_head: [35; 32],
            successor: [36; 32],
            ordered_switch: [37; 32],
            joined_custody: [38; 32],
        };
        let evidence = SignedRootDrain {
            drain,
            signature: signer
                .sign(&drain.signing_bytes(operation, root, enrollment.history).unwrap())
                .as_ref()
                .to_vec(),
        };
        state
            .apply_at(
                &Action::RootDrain {
                    operation,
                    root,
                    evidence,
                },
                Some(50_000),
            )
            .unwrap();
        assert_eq!(state.view().unwrap().drained, None, "active duty still blocks drain");

        // Once the lease expires without renewal, reconciliation retires the duty and unblocks drain.
        state.apply_at(&Action::Status, Some(40_000 + DUTY_LEASE_MS)).unwrap();
        assert!(state.duties.is_empty());
        assert!(state.view().unwrap().drained.is_some());

        // An expired duty cannot be renewed, while a late join remains idempotent.
        assert!(
            state
                .apply_at(
                    &Action::RenewWorker {
                        generation: 1,
                        id,
                        signature: renew_sig,
                    },
                    Some(40_000 + DUTY_LEASE_MS),
                )
                .is_err()
        );
        let observation = [39; 32];
        let join = WorkJoin {
            observation,
            signature: signer
                .sign(&WorkJoin::signing_bytes(state.domain, 1, id, duty, observation).unwrap())
                .as_ref()
                .to_vec(),
        };
        state
            .apply_at(&Action::Join { generation: 1, id, join }, Some(40_000 + DUTY_LEASE_MS))
            .unwrap();
    }
}
