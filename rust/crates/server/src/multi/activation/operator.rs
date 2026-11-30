use std::{collections::BTreeMap, path::PathBuf};

use rtdb_columnar::MemoryBudget;
use rtdb_types::{Anomaly, Result};
use serde_json::{Value, json};
use uuid::Uuid;

use self::attestation::{Attestation, Attestors, Intent};
use super::destination::DestinationJournal;
use super::{Access, ActivationAuthority, ActivationStatus, Binding, VerifiedSuccessor, recovery};
use crate::{
    config::{JournalFile, NodeConfiguration},
    multi::{CONSENSUS_SCHEME, DEVELOPMENT_DATABASE, MultiRuntime, root_stream},
};

pub(in crate::multi) mod attestation;
#[cfg(unix)]
mod broker;
mod settlement;

pub const HELP: &str = "Usage: rtdb multi-activation status DATABASE AUTHORITY
       rtdb multi-activation lineage-proof DATABASE --authority-id UUID --authority-journal FILE
                 --expected-incarnation UUID --expected-revision N
       rtdb multi-activation lineage-floor DATABASE --authority-id UUID --authority-journal FILE
                 --expected-incarnation UUID --expected-revision N --through N --application-journal FILE
       rtdb multi-activation verify-settlement DATABASE --authority-id UUID --application-anchor FILE --application-stream HEX
                 --control-anchor FILE --control-stream HEX --expected-incarnation UUID --expected-revision N
                 [--successor-incarnation UUID --successor-revision N --selected-end N] --evidence FILE
       rtdb multi-activation bootstrap DATABASE AUTHORITY --incarnation UUID
       rtdb multi-activation freeze DATABASE AUTHORITY --expected-incarnation UUID --expected-revision N
       rtdb multi-activation candidate DATABASE AUTHORITY --expected-incarnation UUID --expected-revision N --operation-id UUID [--cell-id UUID]
       rtdb multi-activation begin-recovery DATABASE AUTHORITY --expected-incarnation UUID --expected-revision N --operation-id UUID
                 --loss-policy lossless|accept-unknown-tail [--cell-id UUID] [--supersede-operation-id UUID]
       rtdb multi-activation recovery-status DATABASE AUTHORITY
                 --expected-incarnation UUID --expected-revision N [--operation-id UUID]
       rtdb multi-activation freeze-recovery|publish-recovery DATABASE AUTHORITY
                 --expected-incarnation UUID --expected-revision N --operation-id UUID
       rtdb multi-activation commission-ranked DATABASE --authority-socket PATH --provider NAME
                 --expected-incarnation UUID --expected-revision N
       rtdb multi-activation ranked-outcomes DATABASE --authority-socket PATH [--after N]
                 --expected-incarnation UUID --expected-revision N [--operation-id UUID]
       rtdb multi-activation seal-source DATABASE --authority-socket PATH
                 --expected-incarnation UUID --expected-revision N --operation-id UUID
       rtdb multi-activation record-install DATABASE AUTHORITY --expected-incarnation UUID --expected-revision N --operation-id UUID
                 [--cell-id UUID --installation-proof FILE --manifest-sha256 HEX]
       rtdb multi-activation attest xtdb --authority-id UUID --expected-incarnation UUID --expected-revision N --operation-id UUID
                 --data DIR --journal-url URL --tls-dir DIR --immutable-streams
                 --cell-id UUID --attestation-signing-key PKCS8 --manifest-sha256 HEX
                 [--authority-journal FILE]
       rtdb multi-activation release-recovery-key DATABASE --authority-id UUID --authority-journal FILE
                 --installation-proof FILE --key-vault DIR [--journal FILE | --journal-url URL --journal-reader-tls-dir DIR]
       rtdb multi-activation serve --authority-socket PATH --broker-config PATH

AUTHORITY is --authority-socket PATH for a local operator broker, or
--authority-id UUID with either --authority-file PATH or
--authority-journal FILE, the journal binding, for direct access. Direct
record-install also requires --data DIR --journal-url URL --tls-dir DIR --immutable-streams.
The broker owns its writer TLS. It can verify a signed installation proof from
a registered destination or read its configured stopped development destination.
Run attest on the stopped destination with its own protected signing key.
Supplying activation reader credentials lets attest retain the destination generation
for a pending durable recovery. It then reads the custody hold the installer wrote beside
the restored checkpoint, proves it included in the destination's history, and writes
nothing to the journal; it refuses a destination without that hold. The serving writer
releases the hold once the authority publishes the successor. Release the key from the
original vault after settlement.
";

#[derive(Clone, Debug)]
enum Authority {
    Local {
        path: PathBuf,
        identity: Uuid,
    },
    /// The control journal a binding file names.
    Journal {
        binding: PathBuf,
        identity: Uuid,
    },
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
enum Action {
    Status,
    #[cfg(all(unix, feature = "backup-object-holds"))]
    AuthorizeObjectRelease {
        proof: Attestation,
        objects_sha256: [u8; 32],
    },
    #[cfg(all(unix, feature = "backup-object-holds"))]
    AuthorizeAbandonedAcquisition {
        intent: Intent,
        hold: rtdb_crypt::RecoveryKeyHold,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        object_namespace: Option<rtdb_types::S3ObjectNamespace>,
    },
    #[cfg(all(unix, feature = "backup-object-holds"))]
    AuthorizeAbandonedStaging {
        intent: Intent,
        hold: rtdb_crypt::RecoveryKeyHold,
        object_namespace: rtdb_types::S3ObjectNamespace,
    },
    Bootstrap {
        incarnation: Uuid,
    },
    CommissionRanked {
        expected: Binding,
        provider: String,
    },
    RankedOutcomes {
        predecessor: Binding,
        after: u64,
    },
    Freeze {
        expected: Binding,
    },
    Candidate {
        expected: Binding,
        operation_id: Uuid,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cell: Option<Uuid>,
    },
    RecoveryStatus {
        predecessor: Binding,
    },
    Recovery {
        operation: recovery::Operation,
        action: RecoveryAction,
    },
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
enum RecoveryAction {
    Begin { cell: Option<Uuid>, loss_policy: recovery::LossPolicy, supersedes: Option<Uuid> },
    Status,
    Freeze,
    SealSource,
    RankedOutcomes { after: u64 },
    RecordInstall {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        installation: Option<RemoteInstallation>,
    },
    Publish,
}

impl Action {
    fn installation(&mut self) -> Option<&mut Option<RemoteInstallation>> {
        match self {
            Self::Recovery { action: RecoveryAction::RecordInstall { installation }, .. } => Some(installation),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteInstallation {
    cell: Uuid,
    manifest_sha256: [u8; 32],
    attestation: Attestation,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    database: String,
    action: Action,
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Destination {
    data: PathBuf,
    journal_url: String,
    journal_tls_dir: PathBuf,
}

type JournalReaders = BTreeMap<Uuid, JournalReader>;

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct JournalReader {
    journal_binding: Option<PathBuf>,
    journal_url: Option<String>,
    journal_tls_dir: Option<PathBuf>,
    #[serde(default)]
    require_object_custody: bool,
    #[serde(default)]
    object_namespace: Option<rtdb_types::S3ObjectNamespace>,
}

impl JournalReader {
    fn valid_location(&self) -> bool {
        match (&self.journal_binding, &self.journal_url, &self.journal_tls_dir) {
            (Some(binding), None, None) => binding.is_absolute(),
            (None, Some(url), Some(tls)) => url.starts_with(CONSENSUS_SCHEME) && tls.is_absolute(),
            _ => false,
        }
    }

    async fn connect(&self) -> Result<DestinationJournal> {
        match (&self.journal_binding, &self.journal_url, &self.journal_tls_dir) {
            (Some(binding), None, None) => DestinationJournal::connect_bound(&JournalFile::read(binding)?).await,
            (None, Some(url), Some(tls)) => DestinationJournal::connect(url, &crate::cli::journal_credentials(tls)?),
            _ => Err(super::configuration()),
        }
    }

    #[cfg(all(unix, feature = "backup-object-holds"))]
    fn require_object_namespace(&self, namespace: &rtdb_types::S3ObjectNamespace) -> Result<()> {
        if !self.require_object_custody || self.object_namespace.as_ref() != Some(namespace) {
            return Err(Anomaly::incorrect("rtdb/activation-custody-allocation",
                "The acquisition plan must come from the object allocation enrolled for its destination cell"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    incarnation: Uuid,
    cell: Option<Uuid>,
    location: Option<Destination>,
    journal_binding: Option<PathBuf>,
}

enum DestinationReader<'a> {
    Direct(&'a Destination),
    #[cfg(unix)]
    Broker(&'a Destination),
}

impl DestinationReader<'_> {
    async fn read(
        self,
        intent: &Intent,
        apple_sync: rtdb_storage::AppleSync,
    ) -> Result<rtdb_db::InstalledBackup> {
        let destination = match self {
            Self::Direct(destination) => destination,
            #[cfg(unix)]
            Self::Broker(destination) => {
                broker::validate_destination(destination)?;
                destination
            }
        };
        read_installation(destination, intent, apple_sync).await
    }
}

#[cfg(unix)]
#[derive(Clone, Debug)]
struct ProofFile {
    path: PathBuf,
    cell: Uuid,
    manifest_sha256: [u8; 32],
}

#[derive(Clone, Debug)]
enum FloorSource {
    Bound(PathBuf),
    Catalog { url: String, tls: PathBuf },
}

#[derive(Clone, Debug)]
enum Command {
    LineageProof {
        database: String,
        identity: Uuid,
        journal: PathBuf,
        predecessor: Binding,
    },
    LineageFloor {
        database: String,
        identity: Uuid,
        journal: PathBuf,
        expected: Binding,
        through: legacy_journal::Lsn,
        source: FloorSource,
    },
    VerifySettlement(settlement::Verification),
    Direct {
        authority: Authority,
        request: Request,
        destination: Option<Destination>,
    },
    #[cfg(unix)]
    CallBroker {
        socket: PathBuf,
        request: Request,
        proof: Option<ProofFile>,
    },
    #[cfg(unix)]
    Attest {
        intent: Intent,
        manifest_sha256: [u8; 32],
        signing_key: PathBuf,
        destination: Destination,
        hold_authority: Option<PathBuf>,
    },
    #[cfg(unix)]
    ReleaseRecoveryKey {
        database: String,
        identity: Uuid,
        journal: PathBuf,
        proof: PathBuf,
        vault: PathBuf,
        journal_reader: Option<FloorSource>,
    },
    #[cfg(unix)]
    ServeBroker { socket: PathBuf, config: PathBuf },
}

#[derive(Clone, Debug)]
pub struct Options(Command);

impl Options {
    pub(crate) fn parse(mut arguments: impl Iterator<Item = String>) -> Result<Self> {
        let operation = arguments.next().ok_or_else(arguments_error)?;
        #[cfg(unix)]
        if operation == "serve" {
            let (mut fields, immutable_streams) = fields(arguments)?;
            let socket = take(&mut fields, "--authority-socket")?.into();
            let config = take(&mut fields, "--broker-config")?.into();
            if immutable_streams || !fields.is_empty() {
                return Err(arguments_error());
            }
            return Ok(Self(Command::ServeBroker { socket, config }));
        }
        let database = arguments.next().ok_or_else(arguments_error)?;
        let (mut fields, immutable_streams) = fields(arguments)?;
        if operation == "verify-settlement" {
            if immutable_streams {
                return Err(arguments_error());
            }
            return Ok(Self(Command::VerifySettlement(settlement::Verification::parse(database, fields)?)));
        }
        #[cfg(unix)]
        if operation == "attest" {
            if !immutable_streams || database != DEVELOPMENT_DATABASE {
                return Err(arguments_error());
            }
            let intent = Intent {
                authority_id: id(take(&mut fields, "--authority-id")?)?,
                database,
                expected: binding(&mut fields)?,
                operation_id: id(take(&mut fields, "--operation-id")?)?,
                cell: Some(id(take(&mut fields, "--cell-id")?)?),
            };
            let manifest_sha256 = hex_digest(take(&mut fields, "--manifest-sha256")?)?;
            let signing_key = take(&mut fields, "--attestation-signing-key")?.into();
            let destination = destination(&mut fields)?;
            let hold_authority = fields.remove("--authority-journal").map(PathBuf::from);
            if !fields.is_empty() {
                return Err(arguments_error());
            }
            return Ok(Self(Command::Attest {
                intent,
                manifest_sha256,
                signing_key,
                destination,
                hold_authority,
            }));
        }
        #[cfg(unix)]
        if operation == "release-recovery-key" {
            let identity = id(take(&mut fields, "--authority-id")?)?;
            let journal = take(&mut fields, "--authority-journal")?.into();
            let proof = take(&mut fields, "--installation-proof")?.into();
            let vault = take(&mut fields, "--key-vault")?.into();
            let journal_reader = match (fields.remove("--journal"), fields.remove("--journal-url"), fields.remove("--journal-reader-tls-dir")) {
                (Some(path), None, None) => Some(FloorSource::Bound(path.into())),
                (None, Some(url), Some(tls)) => Some(FloorSource::Catalog { url, tls: tls.into() }),
                (None, None, None) => None,
                _ => return Err(arguments_error()),
            };
            if immutable_streams || !fields.is_empty() { return Err(arguments_error()); }
            return Ok(Self(Command::ReleaseRecoveryKey { database, identity, journal, proof, vault, journal_reader }));
        }

        if operation == "lineage-proof" {
            let predecessor = binding(&mut fields)?;
            let identity = id(take(&mut fields, "--authority-id")?)?;
            let journal = take(&mut fields, "--authority-journal")?.into();
            if immutable_streams || !fields.is_empty() {
                return Err(arguments_error());
            }
            return Ok(Self(Command::LineageProof { database, identity, journal, predecessor }));
        }
        if operation == "lineage-floor" {
            let expected = binding(&mut fields)?;
            let through = legacy_journal::Lsn(take(&mut fields, "--through")?.parse().map_err(|_| arguments_error())?);
            let identity = id(take(&mut fields, "--authority-id")?)?;
            let journal = take(&mut fields, "--authority-journal")?.into();
            let source = if let Some(path) = fields.remove("--application-journal") {
                FloorSource::Bound(path.into())
            } else {
                FloorSource::Catalog {
                    url: take(&mut fields, "--journal-url")?,
                    tls: take(&mut fields, "--journal-reader-tls-dir")?.into(),
                }
            };
            if immutable_streams || !fields.is_empty() {
                return Err(arguments_error());
            }
            return Ok(Self(Command::LineageFloor { database, identity, journal, expected, through, source }));
        }

        let action = match operation.as_str() {
            "status" => Action::Status,
            "bootstrap" => Action::Bootstrap {
                incarnation: id(take(&mut fields, "--incarnation")?)?,
            },
            "commission-ranked" => Action::CommissionRanked {
                expected: binding(&mut fields)?,
                provider: take(&mut fields, "--provider")?,
            },
            "ranked-outcomes" => {
                let predecessor = binding(&mut fields)?;
                let after = fields.remove("--after").map(|value| value.parse())
                    .transpose().map_err(|_| arguments_error())?.unwrap_or(0);
                match fields.remove("--operation-id").map(id).transpose()? {
                    Some(operation_id) => Action::Recovery {
                        operation: recovery::Operation { predecessor, operation_id },
                        action: RecoveryAction::RankedOutcomes { after },
                    },
                    None => Action::RankedOutcomes { predecessor, after },
                }
            },
            "freeze" => Action::Freeze {
                expected: binding(&mut fields)?,
            },
            "candidate" => Action::Candidate {
                expected: binding(&mut fields)?,
                operation_id: id(take(&mut fields, "--operation-id")?)?,
                cell: fields.remove("--cell-id").map(id).transpose()?,
            },
            "recovery-status" => {
                let predecessor = binding(&mut fields)?;
                match fields.remove("--operation-id").map(id).transpose()? {
                    Some(operation_id) => Action::Recovery {
                        operation: recovery::Operation { predecessor, operation_id },
                        action: RecoveryAction::Status,
                    },
                    None => Action::RecoveryStatus { predecessor },
                }
            }
            "begin-recovery" | "freeze-recovery" | "seal-source" | "record-install" | "publish-recovery" => {
                let selection = recovery::Operation {
                    predecessor: binding(&mut fields)?,
                    operation_id: id(take(&mut fields, "--operation-id")?)?,
                };
                let action = match operation.as_str() {
                    "begin-recovery" => RecoveryAction::Begin {
                        cell: fields.remove("--cell-id").map(id).transpose()?,
                        supersedes: fields.remove("--supersede-operation-id").map(id).transpose()?,
                        loss_policy: match take(&mut fields, "--loss-policy")?.as_str() {
                            "lossless" => recovery::LossPolicy::Lossless,
                            "accept-unknown-tail" => recovery::LossPolicy::AcceptUnknownTail,
                            _ => return Err(arguments_error()),
                        },
                    },
                    "freeze-recovery" => RecoveryAction::Freeze,
                    "seal-source" => RecoveryAction::SealSource,
                    "record-install" => RecoveryAction::RecordInstall { installation: None },
                    _ => RecoveryAction::Publish,
                };
                Action::Recovery { operation: selection, action }
            }
            _ => return Err(arguments_error()),
        };
        let mut request = Request { database, action };
        #[cfg(unix)]
        if let Some(socket) = fields.remove("--authority-socket") {
            let proof = if let Some(path) = fields.remove("--installation-proof") {
                if request.action.installation().is_none() {
                    return Err(arguments_error());
                }
                Some(ProofFile {
                    path: path.into(),
                    cell: id(take(&mut fields, "--cell-id")?)?,
                    manifest_sha256: hex_digest(take(&mut fields, "--manifest-sha256")?)?,
                })
            } else {
                None
            };
            if immutable_streams || !fields.is_empty() {
                return Err(arguments_error());
            }
            return Ok(Self(Command::CallBroker {
                socket: socket.into(),
                request,
                proof,
            }));
        }

        if matches!(request.action, Action::CommissionRanked { .. } | Action::RankedOutcomes { .. }
            | Action::Recovery { action: RecoveryAction::SealSource | RecoveryAction::RankedOutcomes { .. }, .. })
        {
            return Err(arguments_error());
        }
        let identity = id(take(&mut fields, "--authority-id")?)?;
        let authority = match (fields.remove("--authority-file"), fields.remove("--authority-journal")) {
            (Some(path), None) => Authority::Local {
                path: path.into(),
                identity,
            },
            (None, Some(binding)) => Authority::Journal {
                binding: binding.into(),
                identity,
            },
            _ => return Err(arguments_error()),
        };
        let reads_installation = request.action.installation().is_some();
        let destination = if reads_installation && immutable_streams {
            Some(destination(&mut fields)?)
        } else if reads_installation || immutable_streams {
            return Err(arguments_error());
        } else {
            None
        };
        if !fields.is_empty() {
            return Err(arguments_error());
        }
        Ok(Self(Command::Direct {
            authority,
            request,
            destination,
        }))
    }

    pub async fn run(self, apple_sync: rtdb_storage::AppleSync) -> Result<Value> {
        match self.0 {
            Command::LineageProof { database, identity, journal, predecessor } => {
                let authority = ActivationAuthority::connect(&JournalFile::read(&journal)?, identity, Access::Reader).await?;
                let (stream, proof) = authority.lineage_publication_proof(&database, predecessor).await?;
                lineage_envelope(stream, proof)
            }
            Command::LineageFloor { database, identity, journal, expected, through, source } => {
                let authority = ActivationAuthority::connect(&JournalFile::read(&journal)?, identity, Access::Operator).await?;
                match source {
                    FloorSource::Bound(path) => {
                        let (application, root) = root_stream::connect_reader_binding(&JournalFile::read(&path)?).await?;
                        let scope = root_stream::BindingKey::Incarnation { incarnation: expected.incarnation };
                        let stream = root.lookup(&scope).await?.ok_or_else(super::unavailable)?;
                        let proof = authority.publish_signed_lineage_floor(&database, expected, &application, stream, through).await?;
                        lineage_envelope(authority.control_stream(&database).await?, proof)
                    }
                    FloorSource::Catalog { url, tls } => {
                        let connection = crate::cli::development_stream_journal(&url, &tls, true)?;
                        let path = connection.url.strip_prefix(CONSENSUS_SCHEME).ok_or_else(arguments_error)?;
                        let config = crate::multi::JournalConfig::read(std::path::Path::new(path)).map_err(crate::multi::io_error)?;
                        let journal = rtdb_stream_journal::ConsensusJournal::new(&connection.credentials, &config).map_err(crate::multi::io_error)?;
                        let proof = authority.publish_lineage_floor(&database, expected, &journal, through).await?;
                        serde_json::to_value(proof).map_err(|_| super::corrupt())
                    }
                }
            }
            Command::VerifySettlement(verification) => verification.run(),
            Command::Direct {
                authority,
                request,
                destination,
            } => {
                let authority = match authority {
                    Authority::Local { path, identity } => {
                        if !matches!(request.action, Action::Bootstrap { .. }) && !path.is_file() {
                            return Err(super::unavailable());
                        }
                        ActivationAuthority::open_local(&path, identity).await?
                    }
                    Authority::Journal { binding, identity } => {
                        let access = if matches!(
                            request.action,
                            Action::Status | Action::Candidate { .. } | Action::RecoveryStatus { .. }
                            | Action::Recovery { action: RecoveryAction::Status, .. }
                        ) {
                            Access::Reader
                        } else {
                            Access::Operator
                        };
                        ActivationAuthority::connect(&JournalFile::read(&binding)?, identity, access).await?
                    }
                };
                request
                    .execute(
                        &authority,
                        destination.as_ref().map(DestinationReader::Direct),
                        None,
                        &Attestors::new(),
                        &JournalReaders::new(),
                        &super::ranked::Providers::default(),
                        apple_sync,
                    )
                    .await
            }
            #[cfg(unix)]
            Command::CallBroker {
                socket,
                mut request,
                proof,
            } => {
                if let (Some(proof), Some(installation)) = (proof, request.action.installation()) {
                    *installation = Some(RemoteInstallation {
                        cell: proof.cell,
                        manifest_sha256: proof.manifest_sha256,
                        attestation: Attestation::read(&proof.path)?,
                    });
                }
                broker::call(&socket, request).await
            }
            #[cfg(unix)]
            Command::Attest {
                intent,
                manifest_sha256,
                signing_key,
                destination,
                hold_authority,
            } => {
                broker::validate_destination(&destination)?;
                let key = attestation::signing_key(&signing_key)?;
                let authority = match hold_authority {
                    Some(journal) => Some(ActivationAuthority::connect(
                        &JournalFile::read(&journal)?, intent.authority_id, Access::Reader,
                    ).await?),
                    None => None,
                };
                let proof = attest_installation(&destination, intent, manifest_sha256, &key, authority.as_deref()).await?;
                Ok(json!(proof))
            }
            #[cfg(unix)]
            Command::ReleaseRecoveryKey { database, identity, journal, proof, vault, journal_reader } => {
                let proof = Attestation::read(&proof)?;
                let authority = ActivationAuthority::connect(&JournalFile::read(&journal)?, identity, Access::Reader).await?;
                let kms = rtdb_crypt::FileKms::open(&vault, || {
                    use rtdb_node::Clock;
                    rtdb_node::SystemClock.now().0
                })?;
                let hold = release_recovery_key(&authority, &database, &proof, &kms, journal_reader.as_ref()).await?;
                Ok(json!({ "released": hold }))
            }
            #[cfg(unix)]
            Command::ServeBroker { socket, config } => {
                broker::serve(&socket, &config, apple_sync).await?;
                Ok(Value::Null)
            }
        }
    }
}

impl Request {
    async fn execute(
        self,
        authority: &ActivationAuthority,
        destination: Option<DestinationReader<'_>>,
        source: Option<&Source>,
        attestors: &Attestors,
        journals: &JournalReaders,
        ranked: &super::ranked::Providers,
        apple_sync: rtdb_storage::AppleSync,
    ) -> Result<Value> {
        let database = self.database;
        match self.action {
            Action::Status => (),
            Action::RecoveryStatus { predecessor } => {
                let status = authority.recovery_status_for_predecessor(&database, predecessor).await?;
                return recovery_report(authority, &database, status).await;
            }
            Action::RankedOutcomes { predecessor, after } => {
                return ranked.outcomes(authority, &database, predecessor, None, after).await;
            }
            #[cfg(all(unix, feature = "backup-object-holds"))]
            Action::AuthorizeAbandonedAcquisition { intent, hold, object_namespace } => {
                let cell = require_abandoned_destination(authority, &database, &intent, hold).await?;
                let reader = journals.get(&cell).ok_or_else(super::configuration)?;
                if let Some(namespace) = object_namespace.as_ref() {
                    reader.require_object_namespace(namespace)?;
                }
                return Ok(Value::Null);
            }
            #[cfg(all(unix, feature = "backup-object-holds"))]
            Action::AuthorizeAbandonedStaging { intent, hold, object_namespace } => {
                let cell = require_abandoned_destination(authority, &database, &intent, hold).await?;
                let reader = journals.get(&cell).ok_or_else(super::configuration)?;
                reader.require_object_namespace(&object_namespace)?;
                return Ok(json!(reader.connect().await?.connection_sha256));
            }
            #[cfg(all(unix, feature = "backup-object-holds"))]
            Action::AuthorizeObjectRelease { proof, objects_sha256 } => {
                let (intent, hold, manifest_sha256) = proof.hosted_hold(objects_sha256)?;
                if intent.database != database || hold.authority != authority.identity()
                    || hold.authority_sha256 != authority.connection_digest()?
                {
                    return Err(super::conflict());
                }
                let verified = proof.verify(intent, manifest_sha256, attestors)?;
                let operation = recovery::Operation {
                    predecessor: intent.expected,
                    operation_id: intent.operation_id,
                };
                if let Some(installed) = authority
                    .object_release_installation(&database, operation, intent.cell, hold.generation.database)
                    .await?
                {
                    let held = verified.hold.ok_or_else(super::conflict)?;
                    let reader = journals.get(&intent.cell.ok_or_else(super::conflict)?)
                        .ok_or_else(super::configuration)?;
                    if installed.manifest_digest != manifest_sha256
                        || installed.objects_sha256 != Some(objects_sha256)
                        || installed.hold != Some(held)
                        || installed.key_hold != Some(hold)
                        || installed.signed_authentication != verified.signed_authentication
                    {
                        return Err(super::conflict());
                    }
                    let journal = reader.connect().await?;
                    if let Some(authentication) = installed.signed_authentication {
                        journal.require_signed_binding(verified.successor, authentication.anchor).await?;
                    }
                    if !journal.released(&held, verified.successor).await? {
                        return Err(replacement_pending());
                    }
                }
                return Ok(Value::Null);
            }
            Action::Bootstrap { incarnation } => {
                authority.bootstrap(&database, incarnation).await?;
            }
            Action::CommissionRanked { expected, provider } => {
                ranked.commission(authority, &database, expected, &provider).await?;
            }
            Action::Freeze { expected } => {
                authority.close_grants(&database, expected).await?;
            }
            Action::Candidate {
                expected,
                operation_id,
                cell,
            } => {
                if authority.binding(&database).await? != expected {
                    return Err(super::conflict());
                }
                let incarnation = authority.successor_incarnation_in_cell(
                    &database,
                    expected,
                    operation_id,
                    cell,
                )?;
                return Ok(json!({ "database": database, "incarnation": incarnation }));
            }
            Action::Recovery { operation, action } => {
                let status = match action {
                    RecoveryAction::Begin { cell, loss_policy, supersedes } => authority
                        .begin_recovery(&database, recovery::Intent { operation, destination_cell: cell, loss_policy }, supersedes).await?,
                    RecoveryAction::Status => {
                        let status = authority.recovery_status(&database, operation).await?;
                        return recovery_report(authority, &database, status).await;
                    }
                    RecoveryAction::Freeze => ranked.freeze(authority, &database, operation).await?,
                    RecoveryAction::RankedOutcomes { after } => {
                        return ranked.outcomes(authority, &database, operation.predecessor, Some(operation.operation_id), after).await;
                    }
                    RecoveryAction::SealSource => seal_source(authority, &database, operation, source).await?,
                    RecoveryAction::RecordInstall { installation } => {
                        let verified = verify_recovery_installation(
                            authority, &database, operation, installation, destination, attestors, journals, apple_sync,
                        ).await?;
                        authority.record_recovery_installation(&database, operation, verified).await?
                    }
                    RecoveryAction::Publish => authority.publish_recovery(&database, operation).await?,
                };
                return Ok(json!(status));
            }
        }
        Ok(report(&database, authority.status(&database).await?))
    }
}

#[cfg(all(unix, feature = "backup-object-holds"))]
pub(in crate::multi) async fn authorize_object_release(
    socket: &std::path::Path, database: &str, proof: Attestation, objects_sha256: [u8; 32],
) -> Result<()> {
    broker::call(socket, Request {
        database: database.to_owned(),
        action: Action::AuthorizeObjectRelease { proof, objects_sha256 },
    }).await?;
    Ok(())
}

#[cfg(all(unix, feature = "backup-object-holds"))]
pub(in crate::multi) async fn authorize_abandoned_acquisition(
    socket: &std::path::Path, intent: Intent, hold: rtdb_crypt::RecoveryKeyHold,
    object_namespace: Option<rtdb_types::S3ObjectNamespace>,
) -> Result<()> {
    broker::call(socket, Request {
        database: intent.database.clone(),
        action: Action::AuthorizeAbandonedAcquisition { intent, hold, object_namespace },
    }).await?;
    Ok(())
}

#[cfg(all(unix, feature = "backup-object-holds"))]
pub(in crate::multi) async fn authorize_abandoned_staging(
    socket: &std::path::Path, intent: Intent, hold: rtdb_crypt::RecoveryKeyHold,
    object_namespace: rtdb_types::S3ObjectNamespace,
) -> Result<[u8; 32]> {
    let response = broker::call(socket, Request {
        database: intent.database.clone(),
        action: Action::AuthorizeAbandonedStaging { intent, hold, object_namespace },
    }).await?;
    serde_json::from_value(response).map_err(|_| super::conflict())
}

#[cfg(all(unix, feature = "backup-object-holds"))]
async fn require_abandoned_destination(
    authority: &ActivationAuthority, database: &str, intent: &Intent, hold: rtdb_crypt::RecoveryKeyHold,
) -> Result<Uuid> {
    let cell = intent.cell.ok_or_else(super::conflict)?;
    if intent.candidate()? != hold.generation.database
        || intent.operation_id != hold.operation
        || intent.authority_id != hold.authority
        || !matches!(require_hold_release(authority, database, intent, hold).await?, recovery::CustodySettlement::Abandoned)
    {
        return Err(super::conflict());
    }
    Ok(cell)
}

async fn verify_recovery_installation(
    authority: &ActivationAuthority,
    database: &str,
    operation: recovery::Operation,
    proof: Option<RemoteInstallation>,
    destination: Option<DestinationReader<'_>>,
    attestors: &Attestors,
    journals: &JournalReaders,
    apple_sync: rtdb_storage::AppleSync,
) -> Result<VerifiedSuccessor> {
    let (recovery_intent, published) = match authority.recovery_status(database, operation).await? {
        recovery::Status::Pending { intent, .. } => (intent, false),
        recovery::Status::Published { intent, .. } => (intent, true),
    };
    let intent = Intent {
        authority_id: authority.identity(),
        database: database.to_owned(),
        expected: operation.predecessor,
        operation_id: operation.operation_id,
        cell: recovery_intent.destination_cell,
    };
    if let Some(proof) = proof {
        if Some(proof.cell) != intent.cell {
            return Err(super::conflict());
        }
        let verified = proof.attestation.verify(&intent, proof.manifest_sha256, attestors)?;
        if !published {
            // A destination registered with a journal reader is held: its attestation
            // carries the custody hold its attester read, or there is no installation.
            match (journals.get(&proof.cell), verified.hold) {
                (Some(reader), Some(hold)) => {
                    match (reader.journal_binding.as_ref(), verified.signed_authentication) {
                        (Some(_), Some(authentication)) => {
                            reader.connect().await?.require_signed_installation(verified.successor, authentication.anchor, hold).await?;
                        }
                        (None, None) => (),
                        _ => return Err(super::conflict()),
                    }
                    if reader.require_object_custody && verified.objects_sha256.is_none() {
                        return Err(Anomaly::incorrect(
                            "rtdb/activation-object-custody",
                            "The registered destination requires exact provider object custody",
                        ));
                    }
                }
                (None, None) => (),
                _ => return Err(Anomaly::incorrect(
                    "rtdb/activation-journal-custody",
                    "The destination must match its registered journal reader and its custody hold",
                )),
            }
        }
        return Ok(verified);
    }
    let destination = destination
        .filter(|_| database == DEVELOPMENT_DATABASE && intent.cell.is_none())
        .ok_or_else(missing_installation)?;
    Ok(VerifiedSuccessor::from_installation(&destination.read(&intent, apple_sync).await?))
}

#[cfg(unix)]
async fn seal_source(
    authority: &ActivationAuthority, database: &str, operation: recovery::Operation,
    source: Option<&Source>,
) -> Result<recovery::Status> {
    use legacy_journal::{Journal, Lsn, StreamId};

    let status = authority.recovery_status(database, operation).await?;
    match status {
        recovery::Status::Published { .. }
        | recovery::Status::Pending { sealed_segment_end: Some(_), .. } => {
            return Ok(status);
        }
        recovery::Status::Pending { grants_closed: true, intent, .. }
            if intent.loss_policy == recovery::LossPolicy::Lossless => (),
        _ => return Err(super::conflict()),
    }
    let source = source.filter(|source| source.incarnation == operation.predecessor.incarnation)
        .ok_or_else(|| Anomaly::incorrect(
            "rtdb/activation-source",
            "The broker requires a commissioned predecessor with source journal credentials",
        ))?;
    let binding = authority.status(database).await?;
    if binding.binding != operation.predecessor || binding.destination_cell != source.cell {
        return Err(super::conflict());
    }
    if let Some(binding) = &source.journal_binding {
        let binding = broker::validated_journal_binding(binding)?;
        let (journal, root) = root_stream::connect_reader_binding(&binding).await?;
        let stream = root.lookup(&root_stream::BindingKey::Incarnation { incarnation: source.incarnation }).await?
            .ok_or_else(super::conflict)?;
        return authority.seal_signed_source(database, operation, &journal, stream, source.cell).await;
    }
    let location = source.location.as_ref().ok_or_else(super::configuration)?;
    broker::validate_destination(location)?;
    let scope = rtdb_db::ActivationScope::for_cell(authority.identity(), database, source.cell)?;
    let stopped = StoppedDatabase::open(location, source.incarnation, scope)?;
    let result = async {
        let head = stopped.journal
            .head(StreamId(source.incarnation.as_u128())).await.map_err(super::legacy_journal_error)?;
        if head == Lsn(0) {
            return Err(super::conflict());
        }
        stopped.database.check_activation_scope(head).await?;
        authority.seal_recovery_source(database, operation, &*stopped.journal, source.cell, &stopped.journal).await
    }.await;
    stopped.io.close_and_wait().await;
    result
}

#[cfg(not(unix))]
async fn seal_source(
    _: &ActivationAuthority, _: &str, _: recovery::Operation, _: Option<&Source>,
) -> Result<recovery::Status> {
    Err(Anomaly::unsupported("rtdb/activation-source", "Source sealing requires the activation broker"))
}

async fn recovery_report(authority: &ActivationAuthority, database: &str, status: recovery::Status) -> Result<Value> {
    let mut response = serde_json::to_value(status).map_err(|_| super::corrupt())?;
    if let recovery::Status::Published { intent, installation, .. } = status {
        let digest = authority.publication_sha256(database, intent.operation.predecessor).await?;
        response["publication_sha256"] = Value::String(digest_hex(&digest));
        if let Some(source) = installation.signed_source() {
            response["predecessor_stream"] = Value::String(rtdb_stream_journal::text::stream_to_text(source.stream));
        }
    }
    Ok(response)
}

fn digest_hex(digest: &[u8; 32]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn report(database: &str, status: ActivationStatus) -> Value {
    json!({
        "database": database,
        "incarnation": status.binding.incarnation,
        "revision": status.binding.revision,
        "destination_cell": status.destination_cell,
        "grants_closed": status.grants_closed,
    })
}

fn fields(mut arguments: impl Iterator<Item = String>) -> Result<(BTreeMap<String, String>, bool)> {
    let mut fields = BTreeMap::new();
    let mut immutable_streams = false;
    while let Some(name) = arguments.next() {
        if name == "--immutable-streams" && !immutable_streams {
            immutable_streams = true;
            continue;
        }
        let value = arguments.next().ok_or_else(arguments_error)?;
        if name == "--immutable-streams"
            || !name.starts_with("--")
            || value.starts_with("--")
            || fields.insert(name, value).is_some()
        {
            return Err(arguments_error());
        }
    }
    Ok((fields, immutable_streams))
}

fn take(fields: &mut BTreeMap<String, String>, name: &str) -> Result<String> {
    fields.remove(name).ok_or_else(arguments_error)
}

fn id(value: String) -> Result<Uuid> {
    Uuid::parse_str(&value)
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or_else(arguments_error)
}

fn binding(fields: &mut BTreeMap<String, String>) -> Result<Binding> {
    let incarnation = id(fields
        .remove("--expected-incarnation")
        .ok_or_else(arguments_error)?)?;
    let revision = fields
        .remove("--expected-revision")
        .and_then(|value| value.parse().ok())
        .filter(|revision| *revision != 0)
        .ok_or_else(arguments_error)?;
    Ok(Binding {
        incarnation,
        revision,
    })
}

fn lineage_envelope(stream: rtdb_stream_journal::StreamId, proof: rtdb_lineage::PublicationProof) -> Result<Value> {
    let publication = serde_json::to_value(proof).map_err(|_| super::corrupt())?;
    Ok(json!({
        "control_stream": rtdb_stream_journal::text::stream_to_text(stream),
        "publication": publication,
    }))
}

fn arguments_error() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.cli/arguments",
        "Invalid multi-activation arguments. Use rtdb multi-activation --help",
    )
}

fn destination(fields: &mut BTreeMap<String, String>) -> Result<Destination> {
    let journal_url = take(fields, "--journal-url")?;
    if !journal_url.starts_with(CONSENSUS_SCHEME) {
        return Err(arguments_error());
    }
    Ok(Destination {
        data: take(fields, "--data")?.into(),
        journal_url,
        journal_tls_dir: take(fields, "--tls-dir")?.into(),
    })
}

pub(in crate::multi) fn hex_digest(input: String) -> Result<[u8; 32]> {
    let bytes = input.as_bytes();
    if bytes.len() != 64 || !bytes.iter().all(u8::is_ascii_hexdigit) {
        return Err(arguments_error());
    }
    let mut digest = [0; 32];
    for (byte, digits) in digest.iter_mut().zip(bytes.chunks_exact(2)) {
        let digits = std::str::from_utf8(digits).map_err(|_| arguments_error())?;
        *byte = u8::from_str_radix(digits, 16).map_err(|_| arguments_error())?;
    }
    Ok(digest)
}

async fn read_installation(
    destination: &Destination,
    intent: &Intent,
    apple_sync: rtdb_storage::AppleSync,
) -> Result<rtdb_db::InstalledBackup> {
    let data = &destination.data;
    if !data.join("database-id").is_file() || !data.join("journal").is_file() {
        return Err(missing_installation());
    }
    let mut configuration = NodeConfiguration::from_yaml_with_environment("", &|_| None, false)?;
    configuration.apple_sync = apple_sync;
    let journal = crate::cli::development_stream_journal(
        &destination.journal_url,
        &destination.journal_tls_dir,
        true,
    )?;
    let runtime = MultiRuntime::development_with_access(
        data,
        &mut configuration,
        MemoryBudget::new(256 << 20),
        Some(intent.candidate()?),
        Some(journal),
        None,
        Some((intent.scope()?, rtdb_db::NewStream::Immutable)),
    )
    .await?;
    let result = async {
        let database = runtime
            .ensure_driver(
                DEVELOPMENT_DATABASE,
                runtime.bootstrap[DEVELOPMENT_DATABASE],
            )
            .await?;
        database
            .installed_backup()
            .await?
            .ok_or_else(missing_installation)
    }
    .await;
    runtime.close().await;
    result
}

/// Signs what the stopped destination holds, and with an authority retains its key.
#[cfg(unix)]
async fn attest_installation(
    destination: &Destination,
    intent: Intent,
    manifest_sha256: [u8; 32],
    key: &ring::signature::Ed25519KeyPair,
    authority: Option<&ActivationAuthority>,
) -> Result<Attestation> {
    use rtdb_crypt::Kms;

    let mut stopped = StoppedDatabase::open(destination, intent.candidate()?, intent.scope()?)?;
    let result = async {
        let proof = attest_database(&mut stopped.database, intent, manifest_sha256, key, authority).await?;
        if authority.is_some() {
            let (_, key_hold) = proof.held_key()?;
            stopped.keys.retain_recovery_key(key_hold).await?;
        }
        Ok(proof)
    }.await;
    stopped.io.close_and_wait().await;
    result
}

/// Signs what a destination database holds. With an authority it also attests the
/// custody hold the installer wrote beside the restored checkpoint, which it reads
/// and proves included in the destination's history. It writes nothing to the
/// journal, and a destination with no hold for this operation has no attestation.
#[cfg(unix)]
pub(super) async fn attest_database(
    database: &mut rtdb_db::MultiDatabase,
    intent: Intent,
    manifest_sha256: [u8; 32],
    key: &ring::signature::Ed25519KeyPair,
    authority: Option<&ActivationAuthority>,
) -> Result<Attestation> {
    let candidate = intent.candidate()?;
    let installed = database.installed_backup().await?.ok_or_else(missing_installation)?;
    let Some(authority) = authority else {
        return Attestation::sign(intent, manifest_sha256, &installed, key);
    };
    let hold = database.installed_hold().await?
        .filter(|hold| hold.id == intent.operation_id)
        .ok_or_else(missing_hold)?;
    let operation = recovery::Operation {
        predecessor: intent.expected, operation_id: intent.operation_id,
    };
    if !matches!(authority.recovery_status(&intent.database, operation).await?,
        recovery::Status::Pending { intent: pending, candidate: selected, .. }
            if candidate == selected && intent.cell == pending.destination_cell)
    {
        return Err(super::conflict());
    }
    let evidence = attestation::KeyEvidence {
        generation: database.generation().ok_or_else(missing_installation)?,
        authority_sha256: authority.connection_sha256.ok_or_else(super::configuration)?,
    };
    Attestation::sign_installation(intent, manifest_sha256, &installed, Some(evidence), Some(hold), key)
}

#[cfg(unix)]
pub(in crate::multi) fn missing_hold() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/activation-journal-hold",
        "The destination journal holds no custody hold for this recovery beside its restored checkpoint",
    )
}

/// The published successor has not replaced the restored checkpoint, so its custody is not over.
#[cfg(unix)]
pub(in crate::multi) fn replacement_pending() -> Anomaly {
    Anomaly::new(
        rtdb_types::AnomalyCategory::Conflict,
        "rtdb/activation-custody-replacement",
        "The published successor has not replaced the restored checkpoint",
    )
}

#[cfg(unix)]
async fn release_recovery_key(
    authority: &ActivationAuthority,
    database: &str,
    proof: &Attestation,
    kms: &dyn rtdb_crypt::Kms,
    journal_reader: Option<&FloorSource>,
) -> Result<rtdb_crypt::RecoveryKeyHold> {
    use recovery::CustodySettlement;

    let (intent, hold) = proof.held_key()?;
    match require_hold_release(authority, database, intent, hold).await? {
        CustodySettlement::Published(installed) => {
            if installed.objects_sha256 != proof.objects_sha256() {
                return Err(super::conflict());
            }
            if installed.objects_sha256.is_some() {
                let held = proof.held_journal()?;
                if installed.key_hold != Some(hold) || installed.hold != Some(held) {
                    return Err(super::conflict());
                }
                let journal = match journal_reader.ok_or_else(arguments_error)? {
                    FloorSource::Bound(path) => DestinationJournal::connect_bound(&JournalFile::read(path)?).await?,
                    FloorSource::Catalog { url, tls } => DestinationJournal::connect(url, &crate::cli::journal_credentials(tls)?)?,
                };
                if let Some(authentication) = installed.signed_authentication {
                    journal.require_signed_binding(hold.generation.database, authentication.anchor).await?;
                }
                if !journal.released(&held, hold.generation.database).await? {
                    return Err(replacement_pending());
                }
            }
        }
        CustodySettlement::Unrecorded { hosted_custody }
            if hosted_custody || proof.objects_sha256().is_some() =>
        {
            return Err(Anomaly::new(rtdb_types::AnomalyCategory::Conflict, "rtdb/activation-key-custody",
                "The activation authority must retain the matched generation's custody disposition"));
        }
        CustodySettlement::Abandoned | CustodySettlement::Unrecorded { .. } => (),
    }
    kms.release_recovery_key(hold).await?;
    Ok(hold)
}

#[cfg(unix)]
async fn require_hold_release(
    authority: &ActivationAuthority, database: &str, intent: &Intent, hold: rtdb_crypt::RecoveryKeyHold,
) -> Result<recovery::CustodySettlement> {
    if intent.database != database || authority.identity() != hold.authority
        || authority.connection_sha256 != Some(hold.authority_sha256)
    {
        return Err(super::conflict());
    }
    let operation = recovery::Operation {
        predecessor: intent.expected, operation_id: intent.operation_id,
    };
    authority.require_custody_release(database, operation, intent.cell, hold.generation.database).await
}

#[cfg(unix)]
struct StoppedDatabase {
    _lock: std::fs::File,
    journal: std::sync::Arc<rtdb_stream_journal::ConsensusJournal>,
    keys: std::sync::Arc<rtdb_crypt::FileKms>,
    database: rtdb_db::MultiDatabase,
    io: std::sync::Arc<rtdb_storage::IoRegion>,
}

#[cfg(unix)]
impl StoppedDatabase {
    fn open(
        destination: &Destination,
        incarnation: Uuid,
        scope: rtdb_db::ActivationScope,
    ) -> Result<Self> {
        use std::{net::Ipv4Addr, sync::Arc};

        use rtdb_crypt::FileKms;
        use rtdb_db::{MultiDatabase, MultiOptions};
        use rtdb_node::{Clock, SystemClock};
        use rtdb_storage::{IoRegion, LocalStore};
        use sha2::{Digest, Sha256};

        use crate::multi::{CLOCK_DRIFT_MICROS, WRITER_LEASE_MICROS, io_error};

        let data = &destination.data;
        // Serialize with local restore and serving without opening a development runtime.
        let lock = existing_marker(&data.join("journal"))?;
        match fs2::FileExt::try_lock_exclusive(&lock) {
            Ok(()) => (),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                return Err(Anomaly::new(
                    rtdb_types::AnomalyCategory::Busy,
                    "rtdb.multi/development-journal",
                    "Multi development data already has a local writer",
                ));
            }
            Err(error) => return Err(io_error(error)),
        }
        let journal_marker: [u8; 32] = Sha256::digest(destination.journal_url.as_bytes()).into();
        check_marker(&lock, &journal_marker)?;
        check_marker(
            &existing_marker(&data.join("database-id"))?,
            incarnation.as_bytes(),
        )?;

        let connection = crate::cli::development_stream_journal(
            &destination.journal_url,
            &destination.journal_tls_dir,
            true,
        )?;
        let journal_path = connection.url.strip_prefix(CONSENSUS_SCHEME).ok_or_else(missing_installation)?;
        let journal_config = crate::multi::JournalConfig::read(std::path::Path::new(journal_path)).map_err(io_error)?;
        let journal = rtdb_stream_journal::ConsensusJournal::new(&connection.credentials, &journal_config).map_err(io_error)?;
        let journal = Arc::new(journal);
        let keys = Arc::new(FileKms::open(&data.join("keys"), || SystemClock.now().0)?);
        let objects = data.join("objects");
        if !objects.is_dir() {
            return Err(missing_installation());
        }

        let io = IoRegion::new();
        let store = Arc::new(LocalStore::open_in(objects, io.clone())?);
        let database = MultiDatabase::new(
            MultiOptions {
                database: incarnation,
                stream: rtdb_db::legacy_stream(incarnation),
                node: Ipv4Addr::LOCALHOST.into(),
                lease_micros: WRITER_LEASE_MICROS,
                drift_micros: CLOCK_DRIFT_MICROS,
            },
            journal.clone(),
            store,
            keys.clone(),
            Arc::new(|| SystemClock.now()),
        )?
        .with_immutable_journal()
        .with_authenticated_journal(journal.clone(), rtdb_db::NewStream::Immutable)
        .with_activation_scope(scope)?;
        Ok(Self { _lock: lock, journal, keys, database, io })
    }
}

#[cfg(unix)]
fn existing_marker(path: &std::path::Path) -> Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(crate::multi::io_error)?;
    if !file.metadata().map_err(crate::multi::io_error)?.is_file() {
        return Err(missing_installation());
    }
    Ok(file)
}

#[cfg(unix)]
fn check_marker<const LENGTH: usize>(file: &std::fs::File, expected: &[u8; LENGTH]) -> Result<()> {
    use std::io::Read;

    let mut bytes = Vec::new();
    file.take((LENGTH + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(crate::multi::io_error)?;
    if bytes != expected {
        return Err(missing_installation());
    }
    Ok(())
}

fn missing_installation() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/activation-destination",
        "Activation requires a committed portable restore on initialized destination data",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verify_settlement_arguments_require_the_control_stream_and_a_selected_binding() {
        let anchor = tempfile::NamedTempFile::new().unwrap();
        let control = super::super::testing::Control::start().await;
        control.anchor().write_to(&mut anchor.as_file()).unwrap();
        let database = "lineagetest";
        let authority = Uuid::from_u128(1);
        let predecessor = Uuid::from_u128(2);
        let successor = Uuid::from_u128(3);
        let application_anchor = tempfile::NamedTempFile::new().unwrap();
        let application = super::super::testing::Control::start().await;
        application.anchor().write_to(&mut application_anchor.as_file()).unwrap();
        let application_anchor = application_anchor.path().display();
        let stream = "00".repeat(15) + "07";
        let base = format!(
            "verify-settlement {database} --authority-id {authority} --application-anchor {application_anchor} --application-stream {stream} \
             --expected-incarnation {predecessor} --expected-revision 7 --successor-incarnation {successor} \
             --successor-revision 8 --selected-end 32 --evidence proof.json"
        );
        let parse = |arguments: &str| Options::parse(arguments.split_whitespace().map(str::to_owned));
        assert!(parse(&base).is_err());
        let anchor = anchor.path().display();
        assert!(parse(&format!("{base} --control-anchor {anchor}")).is_err(), "the control stream is named too");
        assert!(parse(&format!("{base} --control-stream {stream}")).is_err(), "and so is its anchor");
        let complete = format!("{base} --control-anchor {anchor} --control-stream {stream}");
        assert!(matches!(parse(&complete).unwrap().0, Command::VerifySettlement(_)));
        let obsolete = complete.replace(
            &format!("--application-anchor {application_anchor} --application-stream {stream}"),
            &format!("--application-root {}", "aa".repeat(32)),
        );
        assert!(parse(&obsolete).is_err());
        assert!(matches!(parse(&complete.replace("proof.json", "-")).unwrap().0, Command::VerifySettlement(_)));
        assert!(parse(&format!("{complete} --authority-file state.json")).is_err());
        assert!(parse(&complete.replace(&stream, "07")).is_err(), "a stream is 32 hex digits");
        assert!(parse(&complete.replace(&anchor.to_string(), "/no/such/anchor")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn recovery_status_arguments_make_only_the_read_operation_id_optional() {
        let incarnation = Uuid::new_v4();
        let selected = Binding { incarnation, revision: 7 };
        let operation_id = Uuid::new_v4();
        let exact_binding = format!("--expected-incarnation {incarnation} --expected-revision 7");
        let parse = |arguments: &str| Options::parse(arguments.split_whitespace().map(str::to_owned));
        let direct = format!("--authority-id {} --authority-journal /etc/rtdb/activation.json", Uuid::new_v4());
        let broker = "--authority-socket /tmp/authority.sock";
        for authority in [direct.as_str(), broker] {
            let status = format!("recovery-status xtdb {authority} {exact_binding}");
            let request = |options: Options| match options.0 {
                Command::Direct { request, .. } | Command::CallBroker { request, .. } => request,
                _ => panic!("Expected a status request"),
            };
            assert!(matches!(
                request(parse(&status).unwrap()).action,
                Action::RecoveryStatus { predecessor } if predecessor == selected
            ));
            assert!(matches!(
                request(parse(&format!("{status} --operation-id {operation_id}")).unwrap()).action,
                Action::Recovery {
                    operation: recovery::Operation { predecessor, operation_id: selected_id },
                    action: RecoveryAction::Status,
                } if predecessor == selected && selected_id == operation_id
            ));
            assert!(parse(&format!("recovery-status xtdb {authority} --expected-incarnation {incarnation}")).is_err());
            assert!(parse(&format!("freeze-recovery xtdb {authority} {exact_binding}")).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn ranked_outcomes_arguments_accept_the_predecessor_without_a_recovery_id() {
        let incarnation = Uuid::new_v4();
        let arguments = format!(
            "ranked-outcomes xtdb --authority-socket /tmp/authority.sock --expected-incarnation {incarnation} --expected-revision 7 --after 32"
        );
        let options = Options::parse(arguments.split_whitespace().map(str::to_owned)).unwrap();
        assert!(matches!(options.0, Command::CallBroker { request: Request {
            action: Action::RankedOutcomes { predecessor: Binding { incarnation: expected, revision: 7 }, after: 32 }, ..
        }, .. } if expected == incarnation));

        let operation_id = Uuid::new_v4();
        let arguments = format!("{arguments} --operation-id {operation_id}");
        let options = Options::parse(arguments.split_whitespace().map(str::to_owned)).unwrap();
        assert!(matches!(options.0, Command::CallBroker { request: Request {
            action: Action::Recovery {
                operation: recovery::Operation { predecessor: Binding { incarnation: expected, revision: 7 }, operation_id: selected },
                action: RecoveryAction::RankedOutcomes { after: 32 },
            }, ..
        }, .. } if expected == incarnation && selected == operation_id));
    }

    #[test]
    fn installation_requires_exact_predecessor_and_destination() {
        let authority = Uuid::new_v4();
        let predecessor = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let arguments = format!(
            "record-install xtdb --authority-id {authority} --authority-file file --expected-incarnation {predecessor} --expected-revision 7 --operation-id {operation} --data target --journal-url logkeeper-consensus:///journal.json --tls-dir tls --immutable-streams"
        );
        let options = Options::parse(arguments.split_whitespace().map(str::to_owned)).unwrap();
        assert!(matches!(options.0,
                Command::Direct { request: Request { action: Action::Recovery {
                    operation: recovery::Operation { predecessor: Binding { incarnation, revision: 7 }, operation_id },
                    action: RecoveryAction::RecordInstall { installation: None },
                }, .. }, destination: Some(_), .. }
                if incarnation == predecessor && operation_id == operation));
        assert!(Options::parse(arguments.split_whitespace().map(str::to_owned).take(12)).is_err());
        // The plain publication and the grant upgrade are gone: a successor is a recovery's.
        for removed in ["publish", "upgrade-grants"] {
            let arguments = format!(
                "{removed} xtdb --authority-id {authority} --authority-file file --expected-incarnation {predecessor} --expected-revision 7 --operation-id {operation}"
            );
            assert!(Options::parse(arguments.split_whitespace().map(str::to_owned)).is_err(), "{removed}");
        }
    }

    #[test]
    fn the_authority_is_named_by_its_journal_binding_file() {
        let (authority, incarnation) = (Uuid::new_v4(), Uuid::new_v4());
        let status = format!(
            "recovery-status xtdb --authority-id {authority} --authority-journal /etc/rtdb/activation.json --expected-incarnation {incarnation} --expected-revision 7"
        );
        let options = Options::parse(status.split_whitespace().map(str::to_owned)).unwrap();
        assert!(matches!(options.0, Command::Direct { authority: Authority::Journal { binding, .. }, .. }
            if binding == std::path::Path::new("/etc/rtdb/activation.json")));
        for stale in ["--authority-url logkeeper-consensus:///journal.json --authority-tls-dir tls"] {
            let arguments = format!(
                "recovery-status xtdb --authority-id {authority} {stale} --expected-incarnation {incarnation} --expected-revision 7"
            );
            assert!(Options::parse(arguments.split_whitespace().map(str::to_owned)).is_err(), "{stale}");
        }
        let proof = format!(
            "lineage-proof xtdb --authority-id {authority} --authority-journal /etc/rtdb/activation.json --expected-incarnation {incarnation} --expected-revision 7"
        );
        assert!(matches!(
            Options::parse(proof.split_whitespace().map(str::to_owned)).unwrap().0,
            Command::LineageProof { journal, .. } if journal == std::path::Path::new("/etc/rtdb/activation.json")
        ));
    }

    #[cfg(unix)]
    #[test]
    fn broker_installation_arguments_contain_no_destination_paths() {
        let predecessor = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let base = format!(
            "record-install xtdb --authority-socket /run/rtdb/activation.sock --expected-incarnation {predecessor} --expected-revision 7 --operation-id {operation}"
        );
        let parse =
            |arguments: &str| Options::parse(arguments.split_whitespace().map(str::to_owned));
        assert!(matches!(
            parse(&base).unwrap().0,
            Command::CallBroker { .. }
        ));
        assert!(parse(&format!("{base} --data arbitrary")).is_err());
        assert!(parse(&format!("{base} --tls-dir arbitrary")).is_err());
        assert!(matches!(
            parse("serve --authority-socket /run/rtdb/activation.sock --broker-config /etc/rtdb/broker.json").unwrap().0,
            Command::ServeBroker { .. }
        ));
    }

    #[tokio::test]
    async fn committed_recovery_publication_retries_use_the_authority_receipt() {
        use super::super::{
            recovery::{Intent as RecoveryIntent, LossPolicy, Status},
            testing,
        };

        let directory = tempfile::tempdir().unwrap();
        let authority = testing::fast(
            ActivationAuthority::open_local(&directory.path().join("authority"), Uuid::new_v4()).await.unwrap(),
        );
        let database = DEVELOPMENT_DATABASE.to_owned();
        let expected = authority.bootstrap(&database, Uuid::new_v4()).await.unwrap();
        let operation = recovery::Operation { predecessor: expected, operation_id: Uuid::new_v4() };
        let intent = RecoveryIntent { operation, destination_cell: None, loss_policy: LossPolicy::AcceptUnknownTail };
        let Status::Pending { candidate, .. } = authority.begin_recovery(&database, intent, None).await.unwrap()
        else { panic!("expected a pending recovery") };
        authority
            .record_recovery_installation(&database, operation, testing::installed(&authority, &database, expected, candidate, 3))
            .await
            .unwrap();
        authority.freeze_recovery(&database, operation).await.unwrap();
        let published = authority.publish_recovery(&database, operation).await.unwrap();
        // The state has since moved on, and no stopped destination is available.
        let next = recovery::Operation {
            predecessor: Binding { incarnation: candidate, revision: 2 },
            operation_id: Uuid::new_v4(),
        };
        let Status::Pending { candidate: later, .. } = authority
            .begin_recovery(&database, RecoveryIntent { operation: next, ..intent }, None)
            .await
            .unwrap()
        else { panic!("expected a second pending recovery") };
        authority
            .record_recovery_installation(&database, next, testing::installed(&authority, &database, next.predecessor, later, 5))
            .await
            .unwrap();
        authority.freeze_recovery(&database, next).await.unwrap();
        authority.publish_recovery(&database, next).await.unwrap();

        let request = |operation| Request {
            database: database.clone(),
            action: Action::Recovery { operation, action: RecoveryAction::Publish },
        };
        let execute = |request: Request| {
            let authority = authority.clone();
            async move {
                request
                    .execute(
                        &authority,
                        None,
                        None,
                        &Attestors::new(),
                        &JournalReaders::new(),
                        &super::super::ranked::Providers::default(),
                        rtdb_storage::AppleSync::default(),
                    )
                    .await
            }
        };
        assert_eq!(execute(request(operation)).await.unwrap(), json!(published));
        let expected_digest = digest_hex(&authority.publication_sha256(&database, expected).await.unwrap());
        let archived = execute(Request {
            database: database.clone(),
            action: Action::RecoveryStatus { predecessor: expected },
        }).await.unwrap();
        let exact = execute(Request {
            database: database.clone(),
            action: Action::Recovery { operation, action: RecoveryAction::Status },
        }).await.unwrap();
        assert_eq!(archived["publication_sha256"], expected_digest);
        assert_eq!(archived, exact);
        let wrong = recovery::Operation { predecessor: Binding { incarnation: Uuid::new_v4(), ..expected }, ..operation };
        assert_eq!(execute(request(wrong)).await.unwrap_err().code, "rtdb/activation-conflict");
    }
}

#[cfg(all(test, unix))]
pub(in crate::multi) mod testing {
    use ring::signature::{Ed25519KeyPair, KeyPair};

    use super::*;

    pub(in crate::multi) struct Installation {
        request: Request,
        attestors: Attestors,
    }

    impl Installation {
        pub(in crate::multi) fn attest(
            authority: &ActivationAuthority,
            database: &str,
            expected: Binding,
            operation_id: Uuid,
            cell: Uuid,
            installed: &rtdb_db::InstalledBackup,
        ) -> Self {
            let key = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
            let intent = Intent {
                authority_id: authority.identity(),
                database: database.to_owned(),
                expected,
                operation_id,
                cell: Some(cell),
            };
            let manifest_sha256 = installed.manifest_sha256();
            let attestation = Attestation::sign(intent, manifest_sha256, installed, &key).unwrap();
            Self {
                request: Request {
                    database: database.to_owned(),
                    action: Action::Recovery {
                        operation: recovery::Operation { predecessor: expected, operation_id },
                        action: RecoveryAction::RecordInstall {
                            installation: Some(RemoteInstallation { cell, manifest_sha256, attestation }),
                        },
                    },
                },
                attestors: Attestors::from([(cell, key.public_key().as_ref().try_into().unwrap())]),
            }
        }

        pub(in crate::multi) async fn record(
            &self,
            authority: &ActivationAuthority,
        ) -> Result<Value> {
            broker::call_test_peer(authority, &self.attestors, &self.request).await
        }

        pub(in crate::multi) async fn publish_without_proof(
            &self,
            authority: &ActivationAuthority,
        ) -> Result<Value> {
            let mut request = self.request.clone();
            if let Action::Recovery { action, .. } = &mut request.action {
                *action = RecoveryAction::Publish;
            }
            broker::call_test_peer(authority, &Attestors::new(), &request).await
        }
    }
}
