use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, timestamp::Timestamp};
use crate::custody_release::CustodyGroupId;
use rtdb_value::position::WireBasis as Basis;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Point {
    pub table: TableRef,
    pub id: EntityId,
    pub valid_at: Timestamp,
}

impl Point {
    pub fn new(relation: &str, row_id: String, valid_at: Timestamp) -> Result<Self> {
        if !bounded(relation)
            || !relation.contains('.')
            || !bounded(&row_id)
            || valid_at == Timestamp::MAX
        {
            return Err(Anomaly::incorrect(
                "rtdb/managed-workload-point",
                "Configure an exact schema-qualified relation, string row ID and finite valid time",
            ));
        }
        Ok(Self {
            table: TableRef::parse(relation)?,
            id: EntityId::String(row_id),
            valid_at,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Writer {
    pub assignment_id: [u8; 16],
    pub db_writer: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Placement {
    pub epoch: u64,
    pub assignment: Option<Writer>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Applied {
    pub namespace: [u8; 32],
    pub key: Vec<u8>,
    pub basis: [u8; Basis::WIDTH],
    pub system_time_micros: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fence {
    pub placement: Placement,
    pub applied: Applied,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Predecessor {
    pub fence: Fence,
    pub writer: Applied,
    pub close: Applied,
    pub closure: [u8; 16],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Previous {
    Empty,
    Vacant { fence: Fence },
    Closed { predecessor: Predecessor },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Family {
    AdvancePlacement,
    ClaimWriter,
    Write,
    CloseWriter,
    CloseEmptyAssignment,
    CustodyWrite,
    OriginalFamilyWrite,
    ProvisionBranch,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Authority {
    AdvancePlacement {
        installation_intent: [u8; 16],
        previous: Previous,
        next: Placement,
    },
    ClaimWriter {
        fence: Fence,
    },
    ReadRoot {
        fence: Fence,
        writer: Applied,
    },
    ReadCustody {
        fence: Fence,
        writer: Applied,
        groups: Vec<[u8; 16]>,
    },
    Write {
        fence: Fence,
        writer: Applied,
    },
    CustodyWrite {
        fence: Fence,
        writer: Applied,
        request_digest: [u8; 32],
    },
    ProvisionBranch {
        fence: Fence,
        writer: Applied,
        line: LineProvision,
        request_digest: [u8; 32],
    },
    OriginalFamilyWrite {
        fence: Fence,
        writer: Applied,
        branch: String,
        created: Basis,
        group: CustodyGroupId,
        session: [u8; 32],
        request_digest: [u8; 32],
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        authoring_controls: BTreeSet<TableRef>,
    },
    FundedAppointment(FundedAppointmentScope),
    CloseWriter {
        fence: Fence,
        writer: Applied,
        closure: [u8; 16],
    },
    CloseWriterGuarded {
        fence: Fence,
        writer: Applied,
        closure: [u8; 16],
        request_digest: [u8; 32],
    },
    CloseEmptyAssignment {
        fence: Fence,
        closure: [u8; 16],
        vacant_epoch: u64,
    },
    ObservePlacement {
        fence: Fence,
    },
    PredecessorEvidence {
        predecessor: Predecessor,
    },
    ReceiptRecovery {
        original_namespace: [u8; 32],
        family: Family,
    },
    AttemptSettlement {
        original_namespace: [u8; 32],
        family: Family,
        key: Vec<u8>,
        request_digest: [u8; 32],
    },
}

impl Authority {
    pub fn valid(&self, database_id: [u8; 16]) -> bool {
        let applied = |value: &Applied| {
            valid_key(&value.key)
                && value.namespace != [0; 32]
                && Basis::from_bytes(&value.basis)
                    .is_ok_and(|basis| basis.database_id() == database_id && basis.position() > 0)
        };
        let fence = |value: &Fence| value.placement.valid() && applied(&value.applied);
        let held = |value: &Fence| value.placement.assignment.is_some() && fence(value);
        let predecessor = |value: &Predecessor| {
            held(&value.fence)
                && applied(&value.writer)
                && applied(&value.close)
                && value.closure != [0; 16]
        };
        match self {
            Self::AdvancePlacement {
                installation_intent,
                previous,
                next,
            } => {
                *installation_intent != [0; 16]
                    && next.valid()
                    && match previous {
                        Previous::Empty => next.assignment.is_some(),
                        Previous::Vacant { fence: vacancy } => {
                            fence(vacancy)
                                && vacancy.placement.assignment.is_none()
                                && next.assignment.is_some()
                                && next.epoch > vacancy.placement.epoch
                        }
                        Previous::Closed { predecessor: prior } => {
                            predecessor(prior) && next.epoch > prior.fence.placement.epoch
                        }
                    }
            }
            Self::ClaimWriter { fence } => held(fence),
            Self::ReadRoot { fence, writer } | Self::Write { fence, writer } => {
                held(fence) && applied(writer)
            }
            Self::ReadCustody {
                fence,
                writer,
                groups,
            } => held(fence) && applied(writer) && valid_groups(groups),
            Self::CustodyWrite {
                fence,
                writer,
                request_digest,
            } => held(fence) && applied(writer) && *request_digest != [0; 32],
            Self::ProvisionBranch { .. } | Self::OriginalFamilyWrite { .. } => false,
            Self::FundedAppointment(scope) => scope.valid(database_id),
            Self::CloseWriter {
                fence,
                writer,
                closure,
            } => held(fence) && applied(writer) && *closure != [0; 16],
            Self::CloseWriterGuarded {
                fence,
                writer,
                closure,
                request_digest,
            } => {
                held(fence) && applied(writer) && *closure != [0; 16] && *request_digest != [0; 32]
            }
            Self::CloseEmptyAssignment {
                fence,
                closure,
                vacant_epoch,
            } => held(fence) && *closure != [0; 16] && *vacant_epoch > fence.placement.epoch,
            Self::ObservePlacement { fence: value } => fence(value),
            Self::PredecessorEvidence { predecessor: value } => predecessor(value),
            Self::ReceiptRecovery {
                original_namespace, family,
            } => *original_namespace != [0; 32] && *family != Family::OriginalFamilyWrite,
            Self::AttemptSettlement {
                original_namespace,
                family,
                key,
                request_digest,
                ..
            } => *original_namespace != [0; 32] && *family != Family::OriginalFamilyWrite
                && valid_key(key) && *request_digest != [0; 32],
        }
    }

    pub fn original_family_claim_scope(
        &self, namespace: [u8; 32],
    ) -> Result<OriginalFamilyClaimScope<'_>> {
        let Self::OriginalFamilyWrite { fence, writer, branch, created, group, session, .. } = self else {
            return Err(denied());
        };
        if namespace == [0; 32] || *session == [0; 32] {
            return Err(denied());
        }
        let mut hash = Sha256::new();
        hash.update(b"rtdb.v1/original-family-claim\0");
        hash.update(namespace);
        hash.update(session);
        hash.update(serde_json::to_vec(&(fence, writer, branch, created, group)).map_err(|_| denied())?);
        Ok(OriginalFamilyClaimScope { binding: hash.finalize().into(), branch, created: *created })
    }

    pub fn assignment_binding(&self) -> Result<Option<[u8; 32]>> {
        let (fence, writer) = match self {
            Self::ReadRoot { fence, writer }
            | Self::ReadCustody { fence, writer, .. }
            | Self::Write { fence, writer }
            | Self::CustodyWrite { fence, writer, .. }
            | Self::ProvisionBranch { fence, writer, .. }
            | Self::CloseWriterGuarded { fence, writer, .. } => (fence, writer),
            _ => return Ok(None),
        };
        let bytes = serde_json::to_vec(&(fence, writer)).map_err(|_| denied())?;
        let mut hash = Sha256::new();
        hash.update(b"rtdb.v1/managed-assignment-claim\0");
        hash.update(bytes);
        Ok(Some(hash.finalize().into()))
    }

    pub fn family(&self) -> Option<Family> {
        Some(match self {
            Self::AdvancePlacement { .. } => Family::AdvancePlacement,
            Self::ClaimWriter { .. } => Family::ClaimWriter,
            Self::Write { .. } => Family::Write,
            Self::CustodyWrite { .. } => Family::CustodyWrite,
            Self::OriginalFamilyWrite { .. } => Family::OriginalFamilyWrite,
            Self::ProvisionBranch { .. } => Family::ProvisionBranch,
            Self::CloseWriter { .. } | Self::CloseWriterGuarded { .. } => Family::CloseWriter,
            Self::CloseEmptyAssignment { .. } => Family::CloseEmptyAssignment,
            _ => return None,
        })
    }
}

impl Placement {
    fn valid(&self) -> bool {
        self.epoch > 0
            && self
                .assignment
                .as_ref()
                .is_none_or(|a| a.assignment_id != [0; 16] && bounded(&a.db_writer))
    }
}

fn valid_groups(groups: &[[u8; 16]]) -> bool {
    (1..=32).contains(&groups.len())
        && groups.iter().all(|group| *group != [0; 16])
        && groups.windows(2).all(|pair| pair[0] < pair[1])
}

pub fn bounded(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

fn valid_key(key: &[u8]) -> bool {
    (16..=64).contains(&key.len())
}

pub fn denied() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb/managed-workload-authority",
        "The command requires exact managed workload authority",
    )
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Evidence {
    pub applied: Applied,
    pub placement: Placement,
    pub writer: String,
    pub predecessor_retirement_basis: Option<Basis>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PredecessorEvidence {
    pub fence: Evidence,
    pub writer: Evidence,
    pub close: Evidence,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundedAppointmentScope {
    pub fence: Fence,
    pub writer: Applied,
    pub key: [u8; 32],
    pub receipt: Point,
    pub intent_sha256: [u8; 32],
    pub funding_policy_sha256: [u8; 32],
}

impl FundedAppointmentScope {
    fn valid(&self, database_id: [u8; 16]) -> bool {
        self.read_authority().valid(database_id)
            && self.key != [0; 32]
            && self.intent_sha256 != [0; 32]
            && self.funding_policy_sha256 != [0; 32]
            && self.receipt.valid_at < Timestamp::MAX
            && bounded(&self.receipt.table.schema) && bounded(&self.receipt.table.table)
            && match &self.receipt.id {
                EntityId::String(id) => bounded(id),
                EntityId::Keyword(id) => bounded(id.as_str()),
                EntityId::Binary(id) => (1..=256).contains(&id.len()),
                EntityId::Integer(_) | EntityId::Uuid(_) => true,
            }
    }

    pub fn read_authority(&self) -> Authority {
        Authority::ReadRoot { fence: self.fence.clone(), writer: self.writer.clone() }
    }
}

/// A branch-line provisioning authority. In-database branches are retired (OD-ST2), so a
/// provisioning request refuses [`super::BRANCHES_RETIRED`]; the type stays so the request still decodes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LineProvision {
    pub branch: String,
    pub registry: TableRef,
    pub generation: [u8; 16],
    pub owner: Point,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clear_source_tables: Vec<TableRef>,
}

pub struct OriginalFamilyClaimScope<'a> {
    pub binding: [u8; 32],
    pub branch: &'a str,
    pub created: Basis,
}
