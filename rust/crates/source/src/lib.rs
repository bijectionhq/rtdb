//! RTDB external source ingestion core (Pass F §1.2, §2, §3.1, §3.3, §3.4, cross-pass
//! X7–X7-r', X12–X12'''''', and binding Amendment 9).
//!
//! Owns the closed kind registry (`SourceKinds`), one `SourceSupervisor` Active Object per
//! running binding (the sole retry owner), typed per-site fault classification and `UpstreamOutage`,
//! the single pure owed-snapshot predicate, the `SourceStatus` Monitor, `Mirror` with its
//! `RowTransform`s, refusal routing and quarantine schema, core lease-release dispatch, and the
//! `SourceCredentials` port.

pub mod contract;
pub mod credentials;
pub mod fault;
pub mod faulty;
pub mod kinds;
pub mod lease;
pub mod mapping;
pub mod memory;
pub mod owed;
pub mod quarantine;
pub mod status;
pub mod supervise;

pub use credentials::{
    KafkaCredential, KafkaSasl, PgCredential, RegistryAuth, SchemaRegistryCredential,
    SecretVaultCredentials, SourceCredentials, TypedCredential,
};
pub use fault::{
    KafkaErrorInput, KafkaOutage, PgClass08, PgClass53, PgErrorInput, PgOutage, SourceFault,
    UpstreamOutage, classify_kafka, classify_pg, kafka_outage, pg_outage,
};
pub use kinds::{
    LeaseReleaseOutcome, ProbeOutcome, SourceKind, SourceKinds, UpstreamEvent, UpstreamReader,
};
pub use lease::LeaseRelease;
pub use mapping::{
    CastTarget, ChangeMapper, IdRule, MapperFactory, MapperRegistry, Mirror, MirrorConfig,
    RowTransform, TableRoute, TableRule, ValidTimeRule,
};
pub use owed::{
    owes_snapshot, probe_owes_unresumable_snapshot, supervisor_needs_snapshot_restart,
};
pub use quarantine::{QUARANTINE_SCHEMA, QUARANTINE_TABLE, quarantine_table, quarantine_write};
pub use rtdb_tx::ingest::CommittedThrough;
pub use status::SourceStatus;
pub use supervise::{SourceSupervisor, SupervisionPolicy};
