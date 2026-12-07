use serde::{Deserialize, Serialize};

use crate::{
    CredentialRef, Cursor, DecodeEnvironment, Frontier, HaltedReason, RefusalPolicy, SourceKindId,
    UpstreamId,
};

/// Folded upstream resource lease (Pass F M20, cross-pass X7-k).
/// Postgres derives its replication slot name deterministically from `(database_id, generation)`.
/// Kafka holds no lease.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamLease {
    pub generation: u64,
    pub resource_name: String,
}

impl UpstreamLease {
    /// Derives the unique Postgres replication slot name for `(database_id, generation)`.
    /// Valid lowercase Postgres identifier of length `5 + 32 + 1 + digits <= 58 <= 63`.
    pub fn postgres_slot(database_id: [u8; 16], generation: u64) -> Self {
        let mut hex = String::with_capacity(32);
        for byte in database_id {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{byte:02x}");
        }
        Self {
            generation,
            resource_name: format!("rtdb_{hex}_{generation}"),
        }
    }
}

/// Durable obligation to release a superseded or dropped upstream lease (cross-pass X7-c, X7-k, X7-r).
/// Carries NO binding settings — constructed exclusively by [`SourceBinding::release`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingRelease {
    pub kind: SourceKindId,
    pub lease: UpstreamLease,
    pub credential: CredentialRef,
}

/// Folded mapper declaration on a binding (`"rtdb.mirror"` for the built-in generic mirror, or an
/// application mapper registered via Pass A's `MapperRegistry`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MapperSpec {
    pub mapper_id: String,
    pub config: Vec<u8>,
}

impl MapperSpec {
    pub const MIRROR_ID: &'static str = "rtdb.mirror";

    pub fn mirror(config: Vec<u8>) -> Self {
        Self {
            mapper_id: Self::MIRROR_ID.into(),
            config,
        }
    }
}

/// Lifecycle state of an owned binding.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum OwnedBindingState {
    Running,
    Rewound,
    Halted(HaltedReason),
}

/// A database's own active, rewound, or halted source binding.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnedBinding {
    pub owner: [u8; 16],
    pub kind: SourceKindId,
    /// Admitted, secret-free kind settings.
    pub settings: Vec<u8>,
    pub credential: CredentialRef,
    /// Record position that folded this binding; batches and halts carrying any other `bound_at`
    /// are refused as stale and fold nothing (X12).
    pub bound_at: u64,
    pub decode_env: DecodeEnvironment,
    pub mapper: MapperSpec,
    pub refusal_policy: RefusalPolicy,
    /// `Some` for Postgres, `None` for Kafka.
    pub lease: Option<UpstreamLease>,
    /// Fixed atomically with the first batch of a from-start binding (M5).
    pub frontier: Option<Frontier>,
    /// Learned at first open and folded with `FrontierFixed` (D2).
    pub upstream: Option<UpstreamId>,
    pub state: OwnedBindingState,
}

impl OwnedBinding {
    pub fn is_running(&self, own: [u8; 16]) -> bool {
        self.owner == own && self.state == OwnedBindingState::Running
    }
}

/// Sealed view of a binding's state, including fork-inherited state (Pass F §2, M24).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindingState<'a> {
    Running,
    Rewound,
    Halted(&'a HaltedReason),
    Inherited {
        owner: [u8; 16],
        cursor: Option<&'a Cursor>,
        frontier: Option<&'a Frontier>,
        upstream: Option<&'a UpstreamId>,
    },
}

/// Folded source binding on a database (Pass F §2, M24, cross-pass X7-r).
///
/// `Inherited` structurally carries NO settings, NO credential, and NO lease, so a fork child can
/// neither run nor release its parent's binding.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SourceBinding {
    Owned(OwnedBinding),
    Inherited {
        owner: [u8; 16],
        cursor: Option<Cursor>,
        frontier: Option<Frontier>,
        upstream: Option<UpstreamId>,
    },
}

impl SourceBinding {
    /// The single pure constructor of a [`PendingRelease`] for both superseded leases and drop
    /// (cross-pass X7-r). Returns `None` for a binding holding no lease (Kafka, `Inherited`).
    pub fn release(&self) -> Option<PendingRelease> {
        match self {
            Self::Owned(owned) => owned.lease.as_ref().map(|lease| PendingRelease {
                kind: owned.kind,
                lease: lease.clone(),
                credential: owned.credential.clone(),
            }),
            Self::Inherited { .. } => None,
        }
    }

    /// Returns the owned binding only when it belongs to `own` and is in state `Running`.
    pub fn as_running(&self, own: [u8; 16]) -> Option<&OwnedBinding> {
        match self {
            Self::Owned(owned) if owned.is_running(own) => Some(owned),
            _ => None,
        }
    }

    pub fn as_owned(&self) -> Option<&OwnedBinding> {
        match self {
            Self::Owned(owned) => Some(owned),
            Self::Inherited { .. } => None,
        }
    }

    pub fn binding_state(&self) -> BindingState<'_> {
        match self {
            Self::Owned(owned) => match &owned.state {
                OwnedBindingState::Running => BindingState::Running,
                OwnedBindingState::Rewound => BindingState::Rewound,
                OwnedBindingState::Halted(reason) => BindingState::Halted(reason),
            },
            Self::Inherited { owner, cursor, frontier, upstream } => BindingState::Inherited {
                owner: *owner,
                cursor: cursor.as_ref(),
                frontier: frontier.as_ref(),
                upstream: upstream.as_ref(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_slot_name_derives_from_database_id_and_generation_within_pg_limit() {
        let lease = UpstreamLease::postgres_slot([0xab; 16], 42);
        assert_eq!(lease.resource_name, "rtdb_abababababababababababababababab_42");
        assert!(lease.resource_name.len() <= 63);
        let max_lease = UpstreamLease::postgres_slot([0xff; 16], u64::MAX);
        assert!(max_lease.resource_name.len() <= 63);
    }

    #[test]
    fn release_builds_pending_release_for_postgres_and_none_for_kafka_and_inherited() {
        let cred = CredentialRef::new("pg-cred").unwrap();
        let lease = UpstreamLease::postgres_slot([1; 16], 7);
        let pg = SourceBinding::Owned(OwnedBinding {
            owner: [1; 16],
            kind: SourceKindId::Postgres,
            settings: vec![1, 2, 3],
            credential: cred.clone(),
            bound_at: 10,
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            lease: Some(lease.clone()),
            frontier: None,
            upstream: None,
            state: OwnedBindingState::Running,
        });
        assert_eq!(
            pg.release(),
            Some(PendingRelease {
                kind: SourceKindId::Postgres,
                lease,
                credential: cred.clone(),
            })
        );

        let kafka = SourceBinding::Owned(OwnedBinding {
            owner: [1; 16],
            kind: SourceKindId::Kafka,
            settings: vec![],
            credential: cred,
            bound_at: 11,
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            lease: None,
            frontier: None,
            upstream: None,
            state: OwnedBindingState::Running,
        });
        assert_eq!(kafka.release(), None);

        let inherited = SourceBinding::Inherited {
            owner: [1; 16],
            cursor: None,
            frontier: None,
            upstream: None,
        };
        assert_eq!(inherited.release(), None);
        assert!(inherited.as_running([1; 16]).is_none());
    }
}
