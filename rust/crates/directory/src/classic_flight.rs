//! Retired Flight fields in the directory record layout.

use std::collections::BTreeMap;

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{CheckpointStageIntent, DeploymentRecord, Version};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Commission {
    pub intent: CheckpointStageIntent,
    pub coverage_sha256: [u8; 32],
    pub begin_sha256: [u8; 32],
    pub original_catalog_sha256: [u8; 32],
    pub retained_path_sha256: [u8; 32],
    pub prior_generations: Vec<Generation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Gateway,
    Receiver,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Generation {
    pub generation: Uuid,
    pub role: Role,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Admission {
    commission: Commission,
    owners: BTreeMap<Uuid, Owner>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    frozen: Option<Frozen>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    role: Role,
    admitted_at: Version,
    joined: Option<Join>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Join {
    at: Version,
    disposal_sha256: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Frozen {
    at: Version,
    drained_at: Option<Version>,
}

pub(crate) fn require_update(current: &DeploymentRecord, next: &DeploymentRecord) -> Result<()> {
    if current.classic_flight == next.classic_flight {
        Ok(())
    } else {
        Err(Anomaly::incorrect(
            "rtdb.directory/classic-flight-order",
            "The serving record cannot change its retired Flight state",
        ))
    }
}
