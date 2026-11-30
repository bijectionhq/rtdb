use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

use rtdb_s3::S3Config;
use rtdb_types::{Anomaly, Result};
use serde::Deserialize;
use uuid::Uuid;

use super::{
    HostedDatabase,
    held_objects::{Acquirer, Attester, Verifier, read_receipt},
    staged::{BoundSource, Stage},
};
use crate::{
    config::JournalFile,
    multi::activation::{
        ActivationAuthority, operator::complete_hosted_recovery, recovery::Status,
    },
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    authority_socket: PathBuf,
    source_cell: Uuid,
    destination_cell: Uuid,
    source_journal: PathBuf,
    source_key_vault: PathBuf,
    source_objects: S3Config,
    attester_journal: PathBuf,
    attestation_signing_key: PathBuf,
    #[serde(default)]
    archives: BTreeMap<Uuid, Archive>,
    #[serde(default)]
    deployments: BTreeSet<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Archive {
    portable: PathBuf,
    root_proof: PathBuf,
}

pub struct HostedRecovery {
    settings: Settings,
    source: JournalFile,
    destination: JournalFile,
    attester: JournalFile,
    key_vault: PathBuf,
    objects: S3Config,
}

impl HostedRecovery {
    pub fn read(
        path: &Path,
        destination: &JournalFile,
        key_vault: &Path,
        objects: &S3Config,
    ) -> Result<Self> {
        let settings: Settings = read_receipt(path, 64 << 10)?;
        Self::configure(settings, destination, key_vault, objects)
    }

    fn configure(
        settings: Settings,
        destination: &JournalFile,
        key_vault: &Path,
        objects: &S3Config,
    ) -> Result<Self> {
        if settings.source_cell.is_nil()
            || settings.destination_cell.is_nil()
            || [
                &settings.authority_socket,
                &settings.source_journal,
                &settings.source_key_vault,
                &settings.attester_journal,
                &settings.attestation_signing_key,
            ]
            .into_iter()
            .any(|path| !path.is_absolute())
            || !key_vault.is_absolute()
            || settings
                .deployments
                .iter()
                .any(|name| rtdb_lineage::validate_deployment_name(name).is_err())
            || settings.archives.iter().any(|(operation, archive)| {
                operation.is_nil()
                    || !archive.portable.is_absolute()
                    || !archive.root_proof.is_absolute()
            })
        {
            return Err(configuration());
        }
        let source = JournalFile::read(&settings.source_journal)?;
        let attester = JournalFile::read(&settings.attester_journal)?;
        if attester.root != destination.root || attester.anchor != destination.anchor {
            return Err(configuration());
        }
        Ok(Self {
            settings,
            source,
            destination: destination.clone(),
            attester,
            key_vault: key_vault.into(),
            objects: objects.clone(),
        })
    }

    pub fn deployments(&self) -> &BTreeSet<String> {
        &self.settings.deployments
    }

    pub async fn advance(&self, authority: &ActivationAuthority, name: &str) -> Result<bool> {
        let Some((
            source,
            Status::Pending {
                intent,
                installation,
                ..
            },
        )) = authority.frozen_hosted_recovery(name).await?
        else {
            return Ok(false);
        };
        let settings = &self.settings;
        if source != settings.source_cell
            || intent.destination_cell != Some(settings.destination_cell)
        {
            return Ok(false);
        }
        let operation = intent.operation;
        let evidence = if installation.is_some() {
            None
        } else {
            let archive = settings.archives.get(&operation.operation_id);
            let destination = HostedDatabase {
                name: name.to_owned(),
                journal: self.destination.clone(),
                key_vault: self.key_vault.clone(),
                objects: self.objects.clone(),
            };
            let receipt = Stage {
                archive: archive.map(|archive| archive.portable.clone()),
                source_key_vault: settings.source_key_vault.clone(),
                source: BoundSource {
                    journal: self.source.clone(),
                    root_proof: archive.map(|archive| archive.root_proof.clone()),
                    cell: source,
                    objects: settings.source_objects.clone(),
                },
                operation,
                destination: destination.clone(),
            }
            .stage(authority)
            .await?;
            let verifier = Verifier::from_stage(destination.clone(), receipt.clone())?;
            let readback = Acquirer::from_stage(verifier)
                .acquire_readback(authority)
                .await?;
            let verifier = Verifier::from_stage(
                HostedDatabase {
                    journal: self.attester.clone(),
                    ..destination
                },
                receipt,
            )?;
            let attestation = Attester::for_readback(
                verifier,
                readback,
                settings.attestation_signing_key.clone(),
            )
            .attest(authority)
            .await?;
            Some((attestation.manifest_sha256(), attestation))
        };
        complete_hosted_recovery(
            &settings.authority_socket,
            name,
            operation,
            settings.destination_cell,
            evidence,
        )
        .await?;
        Ok(true)
    }
}

fn configuration() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/hosted-recovery-configuration",
        "Invalid hosted recovery provider configuration",
    )
}
