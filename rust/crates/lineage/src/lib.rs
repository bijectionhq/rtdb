//! Offline settlement of append authorizations against the published lineage.

use rtdb_stream_journal::{HistoryInclusion, JournalTrustAnchor, Lsn, StreamId};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

type Hash = [u8; 32];

/// The one version of an activation control record.
pub const ACTIVATION_RECORD_VERSION: u8 = 1;

mod signed;
pub use signed::{
    ApplicationStream, AuthorizedTiming, HandoffFence, SignedApplicationCut, SignedAuthorization, SignedInstallationAnchor, SignedLineageFloor, SignedLineageSegment,
    verify_signed_settlement,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub incarnation: Uuid,
    pub revision: u64,
}

/// Identity of one logical application history across certified lossless moves.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct HistoryId(Uuid);

impl HistoryId {
    pub const fn starting_at(incarnation: Uuid) -> Self { Self(incarnation) }

    pub const fn uuid(self) -> Uuid { self.0 }
}

pub fn validate_deployment_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) {
        return Err(Anomaly::incorrect("rtdb.multi/configuration", "Invalid deployment name"));
    }
    Ok(())
}

/// A database's activation control stream, as the root stream bound it, and
/// the trust anchor of the journal that holds it. Control records are verified
/// against both: the stream is not derived from the database's name.
#[derive(Clone, Copy, Debug)]
pub struct ControlStream<'a> {
    pub stream: StreamId,
    pub anchor: &'a JournalTrustAnchor,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationProof {
    pub control_record: Vec<u8>,
    pub control_inclusion: HistoryInclusion,
}

impl PublicationProof {
    fn checked_record(&self, authority: Uuid, database: &str, control: ControlStream<'_>) -> Result<&[u8]> {
        if authority.is_nil() {
            return Err(invalid("Invalid activation authority"));
        }
        validate_deployment_name(database)?;
        let leaf = self
            .control_inclusion
            .verify(control.anchor)
            .map_err(|_| invalid("The control history inclusion did not verify"))?;
        let digest: Hash = Sha256::digest(&self.control_record).into();
        if leaf.stream != control.stream || leaf.payload_sha256 != digest {
            return Err(invalid(
                "The control leaf does not bind this activation publication",
            ));
        }
        Ok(&self.control_record)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Settlement {
    Pending,
    Capture,
    Release,
}

#[derive(Clone, Copy, Debug)]
pub struct SettlementCut {
    pub predecessor: Binding,
    pub successor: Binding,
    pub end: Lsn,
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::incorrect("rtdb/lineage-proof", message)
}

#[cfg(test)]
mod tests;
