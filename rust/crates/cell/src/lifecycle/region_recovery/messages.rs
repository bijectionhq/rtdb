//! Wire messages exchanged between Control and the designated recovery node over the peer channel.

use rtdb_dr_recovery::family_head::recovery::image::FounderBound;
use rtdb_history::attachment::tenant_access::TenantAccess;
use rtdb_history::lineage::{AudienceSeed, BirthStatement, BirthTerms};
use rtdb_recovery_proof::{
    CertificateReadReport,
    cell::WriterFence,
    replaced::{DestroyedRegion, SignedDestroyedRegion},
};
use rtdb_unit_store::birth_records::RegionDestruction;
use rtdb_value::{error::Anomaly, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::types::ReleaseOrder;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartnerCertificateRequest {
    pub source_cell: String,
    pub source_database: Uuid,
    pub manifest_digest: [u8; 32],
    pub replacement: Option<Uuid>,
}

/// Only the designated node opens the installed object. Control compares this observation to its register.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartnerCertificate {
    pub database: CertificateReadReport,
    pub checked_root: Option<[u8; 32]>,
}

/// One replacement's birth from one fenced source database. The source Cell's certificate is the one the fence names.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartnerBirthRequest {
    pub fence: WriterFence,
    pub source: Uuid,
    pub replacement: Uuid,
}

/// The facts a born replacement fixed, which Control records, re-establishes the founder from and admits under.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartnerBirth {
    pub source: Uuid,
    pub replacement: Uuid,
    /// The source's logical version and system time at the certified cut.
    pub version: u64,
    pub time: Timestamp,
    pub committed_birth_digest: [u8; 32],
    /// The digest of the image binding the birth used, and the database certificate digest it binds.
    pub binding: [u8; 32],
    pub database_certificate_digest: [u8; 32],
    /// The source's tenant access as this Cell names it; `None` when the source served no tenant.
    pub access: Option<TenantAccess>,
    /// What the source's birth states, and so the replacement's.
    pub statement: BirthStatement,
    /// The seed of the salt under which both sign their audience.
    pub audience_seed: AudienceSeed,
    /// The inherited fork family's founder and the stale-work bound the checked image certified for it.
    pub founder: Uuid,
    pub founder_bound: PartnerFounder,
    /// The statements of destroyed regions that the checked image carries. They end no wait here before this Cell's Control
    /// signed them.
    pub destroyed: Vec<DestroyedRegion>,
}

/// [`FounderBound`] on the peer channel.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum PartnerFounder {
    Unregistered,
    Undeclared,
    Declared(u64),
}

impl From<FounderBound> for PartnerFounder {
    fn from(bound: FounderBound) -> Self {
        match bound {
            FounderBound::Unregistered => Self::Unregistered,
            FounderBound::Undeclared => Self::Undeclared,
            FounderBound::Declared(micros) => Self::Declared(micros),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub enum PartnerRequest {
    ReadCertificate(PartnerCertificateRequest),
    Bear(PartnerBirthRequest),
    OpenWriter { replacement: Uuid, source: rtdb_storage_encoding::coord::TimedCut, root: [u8; 32], terms: BirthTerms },
    RecordDestroyed { database: Uuid, statement: SignedDestroyedRegion },
    /// Whether the id is spent.
    IsSpent { replacement: Uuid },
    GiveUp(ReleaseOrder),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub enum PartnerAnswer {
    Certificate(PartnerCertificate),
    /// The certificate read was refused: unavailable, or with `integrity`, the evidence failed to check.
    CertificateRefused { integrity: bool, refusal: Anomaly },
    Born(PartnerBirth),
    Opened(rtdb_cell_registers::records::ServingScope),
    /// The statement that stands, which an earlier request may have recorded.
    Destroyed(RegionDestruction),
    Spent(bool),
    /// The replacement that the witness still names.
    GivenUp { names: Option<Uuid> },
}
