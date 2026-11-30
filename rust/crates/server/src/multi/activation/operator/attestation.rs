use rtdb_lineage::{SignedApplicationCut, SignedInstallationAnchor};
use std::collections::BTreeMap;

#[cfg(unix)]
use std::{
    fs::OpenOptions,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};

#[cfg(unix)]
use ring::signature::Ed25519KeyPair;
use ring::signature::{ED25519, UnparsedPublicKey};
use rtdb_crypt::{Generation, RecoveryKeyHold};
use rtdb_db::{ActivationScope, HoldRef};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::super::{Binding, HostedDurability, VerifiedSuccessor, recovery::{InstallationSource, SourceCut}};

const HELD_KEY_VERSION: u8 = 4;
const HOSTED_CUSTODY_VERSION: u8 = 5;

pub(in crate::multi::activation) type Attestors = BTreeMap<Uuid, [u8; 32]>;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct Intent {
    pub authority_id: Uuid,
    pub database: String,
    pub expected: Binding,
    pub operation_id: Uuid,
    pub cell: Option<Uuid>,
    pub incarnation: Uuid,
}

impl Intent {
    pub(in crate::multi) fn scope(&self) -> Result<ActivationScope> {
        ActivationScope::for_cell(self.authority_id, &self.database, self.cell)
    }

    pub(in crate::multi) fn candidate(&self) -> Result<Uuid> {
        if self.incarnation.is_nil() { return Err(invalid()); }
        Ok(self.incarnation)
    }

    fn evidence(
        &self, cut: SourceCut, manifest_sha256: [u8; 32], key: KeyEvidence, hold: Option<HoldRef>,
        signed_source: SignedApplicationCut, signed_installation_anchor: Option<SignedInstallationAnchor>,
    ) -> Result<Evidence> {
        Ok(Evidence {
            version: HELD_KEY_VERSION,
            intent: self.clone(),
            candidate: self.candidate()?,
            source_position: cut.position,
            source_system_time: cut.system_time,
            source_lsn: cut.lsn,
            manifest_sha256,
            key,
            hold,
            objects_sha256: None,
            durability: None,
            signed_source,
            signed_installation_anchor,
            source: InstallationSource::Backup,
        })
    }

    #[cfg(feature = "backup-object-holds")]
    pub(in crate::multi) fn archive_key_hold(&self, archive: &rtdb_db::VerifiedBackup, key: KeyEvidence) -> Result<RecoveryKeyHold> {
        if archive.source_basis().incarnation() != *self.expected.incarnation.as_bytes() {
            return Err(invalid());
        }
        let cut = SourceCut {
            lsn: archive.source_lsn().0,
            position: archive.source_basis().position(),
            system_time: archive.source_system_time().0,
        };
        let source = archive.signed_source_cut();
        self.evidence(cut, archive.manifest_sha256(), key, None, source, None)?.key_hold()
    }

    #[cfg(feature = "backup-object-holds")]
    pub(in crate::multi) fn installed_key_hold(&self, installed: &rtdb_db::InstalledBackup, key: KeyEvidence) -> Result<RecoveryKeyHold> {
        self.installed_evidence(installed.manifest_sha256(), installed, key, None)?.key_hold()
    }

    fn installed_evidence(
        &self, manifest_sha256: [u8; 32], installed: &rtdb_db::InstalledBackup, key: KeyEvidence,
        hold: Option<HoldRef>,
    ) -> Result<Evidence> {
        let candidate = self.candidate()?;
        if self.cell.is_none()
            || installed.activation_scope() != Some(self.scope()?)
            || installed.source_incarnation() != self.expected.incarnation
            || installed.destination_basis().incarnation() != *candidate.as_bytes()
            || installed.destination_basis().position() != installed.source_basis().position()
            || installed.manifest_sha256() != manifest_sha256
        {
            return Err(invalid());
        }
        let cut = SourceCut {
            lsn: installed.source_lsn().0,
            position: installed.source_basis().position(),
            system_time: installed.source_system_time().0,
        };
        let source = installed.signed_source_cut();
        let anchor = installed.signed_installation_anchor().ok_or_else(invalid)?;
        self.evidence(cut, manifest_sha256, key, hold, source, Some(anchor))
    }
}

/// Versioned receipt for the exact staged incarnation and its committed restore origin.
/// The source cut is (expected incarnation, source position, source system time).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    version: u8,
    intent: Intent,
    candidate: Uuid,
    source_position: u64,
    source_system_time: i64,
    source_lsn: u64,
    manifest_sha256: [u8; 32],
    key: KeyEvidence,
    /// The custody `Hold` the attester read beside the restored checkpoint and
    /// proved included in the destination's history. It follows the key: a
    /// destination's custody is its key, then its journal hold, then its objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hold: Option<HoldRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    objects_sha256: Option<[u8; 32]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    durability: Option<HostedDurability>,
    signed_source: SignedApplicationCut,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signed_installation_anchor: Option<SignedInstallationAnchor>,
    source: InstallationSource,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct KeyEvidence {
    pub generation: u64,
    pub authority_sha256: [u8; 32],
}

impl Evidence {
    fn authentication(&self) -> Result<super::super::recovery::SignedAuthentication> {
        let anchor = self.signed_installation_anchor.ok_or_else(invalid)?;
        let hold = self.hold.ok_or_else(invalid)?;
        if hold.checkpoint.at != anchor.position {
            return Err(invalid());
        }
        Ok(super::super::recovery::SignedAuthentication { source: self.signed_source, anchor })
    }

    fn message(&self) -> Result<Vec<u8>> {
        super::super::super::validate_deployment_name(&self.intent.database)?;
        let mut bytes = b"rtdb.activation.installation-attestation\0".to_vec();
        bytes.push(self.version);
        bytes.extend_from_slice(self.intent.authority_id.as_bytes());
        bytes.extend_from_slice(&(self.intent.database.len() as u16).to_be_bytes());
        bytes.extend_from_slice(self.intent.database.as_bytes());
        bytes.extend_from_slice(self.intent.expected.incarnation.as_bytes());
        bytes.extend_from_slice(&self.intent.expected.revision.to_be_bytes());
        bytes.extend_from_slice(self.intent.operation_id.as_bytes());
        bytes.extend_from_slice(self.intent.cell.ok_or_else(invalid)?.as_bytes());
        bytes.extend_from_slice(self.candidate.as_bytes());
        bytes.extend_from_slice(&self.source_position.to_be_bytes());
        bytes.extend_from_slice(&self.source_system_time.to_be_bytes());
        bytes.extend_from_slice(&self.source_lsn.to_be_bytes());
        bytes.extend_from_slice(&self.manifest_sha256);
        if self.key.authority_sha256 == [0; 32] || self.key.generation == 0 {
            return Err(invalid());
        }
        bytes.extend_from_slice(&self.key.generation.to_be_bytes());
        bytes.extend_from_slice(&self.key.authority_sha256);
        match (self.version, self.objects_sha256, self.durability) {
            (HELD_KEY_VERSION, None, None) => (),
            (HOSTED_CUSTODY_VERSION, Some(objects), Some(durability)) if objects != [0; 32] && durability.valid() => {
                bytes.extend_from_slice(&objects);
                durability.append_identity(&mut bytes);
            }
            _ => return Err(invalid()),
        }
        let source = self.signed_source;
        if !source.valid() || source.through.0 != self.source_lsn {
            return Err(invalid());
        }
        bytes.extend_from_slice(b"signed-source\0");
        bytes.extend_from_slice(source.journal.as_bytes());
        bytes.extend_from_slice(&source.stream.0.to_be_bytes());
        bytes.extend_from_slice(&source.through.0.to_be_bytes());
        bytes.extend_from_slice(&source.root);
        if let Some(anchor) = self.signed_installation_anchor {
            if !anchor.valid() || (anchor.journal == source.journal && anchor.stream == source.stream)
                || self.hold.is_none_or(|hold| hold.checkpoint.at != anchor.position)
            {
                return Err(invalid());
            }
            bytes.extend_from_slice(b"signed-installation-anchor\0");
            bytes.extend_from_slice(anchor.journal.as_bytes());
            bytes.extend_from_slice(&anchor.stream.0.to_be_bytes());
            bytes.extend_from_slice(&anchor.position.0.to_be_bytes());
        }
        bytes.extend_from_slice(b"recovery-source\0");
        match self.source {
            InstallationSource::Backup => bytes.extend_from_slice(b"backup\0"),
            InstallationSource::Salvage { keeper } => {
                if keeper.is_nil() || self.version != HOSTED_CUSTODY_VERSION || self.signed_installation_anchor.is_none() {
                    return Err(invalid());
                }
                bytes.extend_from_slice(b"salvage\0");
                bytes.extend_from_slice(keeper.as_bytes());
            }
        }
        if let Some(hold) = self.hold {
            if hold.id != self.intent.operation_id || hold.checkpoint.at.0 == 0
                || hold.checkpoint.at.0.checked_add(1) != Some(hold.at.0) || hold.checkpoint.through >= hold.checkpoint.at
                || hold.checkpoint.record_sha256 == [0; 32]
            {
                return Err(invalid());
            }
            bytes.extend_from_slice(b"journal-hold\0");
            bytes.extend_from_slice(hold.id.as_bytes());
            bytes.extend_from_slice(&hold.at.0.to_be_bytes());
            bytes.extend_from_slice(&hold.checkpoint.at.0.to_be_bytes());
            bytes.extend_from_slice(&hold.checkpoint.through.0.to_be_bytes());
            bytes.extend_from_slice(&hold.checkpoint.record_sha256);
        }
        Ok(bytes)
    }

    fn key_hold(&self) -> Result<RecoveryKeyHold> {
        let key = self.key;
        // The key hold names the archive before installation, using a fixed
        // source tag independent of where staging obtained the archive.
        let key_message = Self {
            version: HELD_KEY_VERSION, objects_sha256: None, durability: None,
            signed_installation_anchor: None, hold: None, source: InstallationSource::Backup, ..self.clone()
        }.message()?;
        let digest = ring::digest::digest(&ring::digest::SHA256, &key_message);
        Ok(RecoveryKeyHold {
            authority: self.intent.authority_id,
            authority_sha256: key.authority_sha256,
            operation: self.intent.operation_id,
            generation: Generation { database: self.candidate, number: key.generation },
            installation_sha256: digest.as_ref().try_into().expect("SHA-256 width"),
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct Attestation {
    evidence: Evidence,
    signature: Vec<u8>,
}

impl Attestation {
    #[cfg(all(unix, feature = "backup-object-holds"))]
    pub(in crate::multi) fn manifest_sha256(&self) -> [u8; 32] {
        self.evidence.manifest_sha256
    }

    #[cfg(unix)]
    pub(in crate::multi) fn sign_installation(
        intent: Intent,
        manifest_sha256: [u8; 32],
        installed: &rtdb_db::InstalledBackup,
        key_custody: KeyEvidence,
        hold: HoldRef,
        signing_key: &Ed25519KeyPair,
    ) -> Result<Self> {
        Self::signed(intent.installed_evidence(manifest_sha256, installed, key_custody, Some(hold))?, signing_key)
    }

    #[cfg(all(unix, feature = "backup-object-holds"))]
    pub(in crate::multi) async fn sign_hosted_installation(
        authority: &super::super::ActivationAuthority,
        intent: Intent,
        installed: &rtdb_db::InstalledBackup,
        hold: RecoveryKeyHold,
        journal_hold: HoldRef,
        objects_sha256: [u8; 32],
        durability: HostedDurability,
        source: InstallationSource,
        signing_key: &Ed25519KeyPair,
    ) -> Result<Self> {
        use rtdb_stream_journal::Lsn;
        use super::super::recovery::{LossPolicy, Operation, Status};

        let key = KeyEvidence {
            generation: hold.generation.number,
            authority_sha256: authority.connection_digest()?,
        };
        let mut evidence = intent.installed_evidence(installed.manifest_sha256(), installed, key, Some(journal_hold))?;
        if evidence.key_hold()? != hold || intent.authority_id != authority.identity() {
            return Err(invalid());
        }
        let operation = Operation { predecessor: intent.expected, operation_id: intent.operation_id };
        match authority.recovery_status(&intent.database, operation).await? {
            Status::Pending { intent: selected, candidate, installation, sealed_segment_end, sealed_source, .. }
                if selected.destination_cell == intent.cell && candidate == Some(evidence.candidate)
                    && (selected.loss_policy != LossPolicy::Lossless
                        || source.is_backup() && sealed_segment_end == Some(Lsn(evidence.source_lsn))
                            && sealed_source == Some(evidence.signed_source))
                    && installation.is_none_or(|prior| {
                        prior.manifest_digest == evidence.manifest_sha256 && prior.key_hold == Some(hold)
                            && prior.durability == Some(durability)
                            && prior.hold == Some(journal_hold) && prior.source == source
                            && prior.signed_source() == evidence.signed_source
                            && Some(prior.signed_authentication.anchor) == evidence.signed_installation_anchor
                            && prior.source_cut == SourceCut {
                                lsn: evidence.source_lsn,
                                position: evidence.source_position,
                                system_time: evidence.source_system_time,
                            }
                    }) => (),
            _ => return Err(invalid()),
        }
        evidence.version = HOSTED_CUSTODY_VERSION;
        evidence.objects_sha256 = Some(objects_sha256);
        evidence.durability = Some(durability);
        evidence.source = source;
        Self::signed(evidence, signing_key)
    }

    #[cfg(unix)]
    fn signed(evidence: Evidence, key: &Ed25519KeyPair) -> Result<Self> {
        evidence.authentication()?;
        let signature = key.sign(&evidence.message()?).as_ref().to_vec();
        Ok(Self { evidence, signature })
    }

    #[cfg(unix)]
    pub(in crate::multi) fn read(path: &Path) -> Result<Self> {
        serde_json::from_slice(&read_file(path, 4096, false)?).map_err(|_| invalid())
    }

    #[cfg(all(unix, feature = "backup-object-holds"))]
    pub(in crate::multi) fn hosted_hold(&self, objects_sha256: [u8; 32]) -> Result<(&Intent, RecoveryKeyHold, [u8; 32])> {
        if self.evidence.version != HOSTED_CUSTODY_VERSION || self.evidence.objects_sha256 != Some(objects_sha256) {
            return Err(invalid());
        }
        let (intent, hold) = self.held_key()?;
        Ok((intent, hold, self.evidence.manifest_sha256))
    }

    #[cfg(unix)]
    pub(super) fn objects_sha256(&self) -> Option<[u8; 32]> {
        self.evidence.objects_sha256
    }

    #[cfg(unix)]
    pub(in crate::multi) fn held_key(&self) -> Result<(&Intent, RecoveryKeyHold)> {
        if self.evidence.candidate != self.evidence.intent.candidate()? {
            return Err(invalid());
        }
        self.evidence.authentication()?;
        self.evidence.message()?;
        let hold = self.evidence.key_hold()?;
        Ok((&self.evidence.intent, hold))
    }

    /// The custody `Hold` the attester proved, when the attestation carries one.
    #[cfg(unix)]
    pub(in crate::multi) fn held_journal(&self) -> Result<HoldRef> {
        self.held_key()?;
        self.evidence.hold.ok_or_else(invalid)
    }

    pub(in crate::multi::activation) fn verify(
        &self,
        intent: &Intent,
        manifest_sha256: [u8; 32],
        attestors: &Attestors,
    ) -> Result<VerifiedSuccessor> {
        let evidence = &self.evidence;
        let cell = intent.cell.ok_or_else(invalid)?;
        let key = attestors.get(&cell).ok_or_else(invalid)?;
        if &evidence.intent != intent
            || evidence.candidate != intent.candidate()?
            || evidence.manifest_sha256 != manifest_sha256
            || evidence.source_lsn == 0
        {
            return Err(invalid());
        }
        UnparsedPublicKey::new(&ED25519, key)
            .verify(&evidence.message()?, &self.signature)
            .map_err(|_| invalid())?;
        let authentication = evidence.authentication()?;
        let key_hold = evidence.key_hold()?;
        Ok(VerifiedSuccessor {
            predecessor: intent.expected.incarnation,
            successor: evidence.candidate,
            manifest_digest: evidence.manifest_sha256,
            activation_scope: Some(intent.scope()?),
            destination_cell: Some(cell),
            key_hold: Some(key_hold),
            hold: evidence.hold,
            objects_sha256: evidence.objects_sha256,
            durability: evidence.durability,
            signed_authentication: authentication,
            source: evidence.source,
            source_cut: SourceCut {
                lsn: evidence.source_lsn,
                position: evidence.source_position,
                system_time: evidence.source_system_time,
            },
        })
    }
}

#[cfg(unix)]
pub(in crate::multi) fn signing_key(path: &Path) -> Result<Ed25519KeyPair> {
    let bytes = zeroize::Zeroizing::new(read_file(path, 256, true)?);
    Ed25519KeyPair::from_pkcs8_maybe_unchecked(&bytes).map_err(|_| invalid())
}

#[cfg(unix)]
fn read_file(path: &Path, limit: u64, private: bool) -> Result<Vec<u8>> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| invalid())?;
    let metadata = file.metadata().map_err(|_| invalid())?;
    if !metadata.is_file()
        || (private
            && (metadata.mode() & 0o077 != 0 || metadata.uid() != super::broker::effective_uid()))
    {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid())?;
    if bytes.len() as u64 > limit {
        return Err(invalid());
    }
    Ok(bytes)
}

fn invalid() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/activation-installation-attestation",
        "Invalid destination installation attestation or unregistered destination identity",
    )
}

#[cfg(all(test, unix))]
mod tests {
    use ring::signature::KeyPair;

    use super::*;

    fn intent() -> Intent {
        Intent {
            authority_id: Uuid::new_v4(),
            database: "xtdb".to_owned(),
            expected: Binding {
                incarnation: Uuid::new_v4(),
                revision: 7,
            },
            operation_id: Uuid::new_v4(),
            cell: Some(Uuid::new_v4()),
            incarnation: Uuid::new_v4(),
        }
    }

    fn key(seed: u8) -> Ed25519KeyPair {
        Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap()
    }

    fn public_key(key: &Ed25519KeyPair) -> [u8; 32] {
        key.public_key().as_ref().try_into().unwrap()
    }

    fn held(operation_id: Uuid, checkpoint_at: rtdb_stream_journal::Lsn) -> HoldRef {
        HoldRef {
            id: operation_id,
            at: rtdb_stream_journal::Lsn(checkpoint_at.0 + 1),
            checkpoint: rtdb_db::CheckpointRef {
                at: checkpoint_at,
                through: rtdb_stream_journal::Lsn(0),
                record_sha256: [6; 32],
            },
        }
    }

    #[tokio::test]
    async fn recovery_key_custody_releases_only_after_exact_authority_settlement() {
        use bytes::Bytes;
        use crate::multi::{
            activation::{ActivationAuthority, recovery::{Intent as RecoveryIntent, LossPolicy, Operation, Status}},
            root_stream::{BindingKey, RootStream},
        };
        use rtdb_crypt::{FileKms, Kms};
        use rtdb_stream_journal::{Epoch, Journal as _, Lsn, StreamJournal, text::{genesis_to_text, stream_to_text}};
        use std::{sync::{Arc, atomic::{AtomicU64, Ordering}}, time::Duration};
        use rtdb_stream_journal::testing::{self, Cluster, Options};

        let directory = tempfile::tempdir().unwrap();
        let authority_path = directory.path().join("authority");
        let identity = Uuid::new_v4();
        let fingerprint = [4; 32];
        let open_authority = async || {
            let mut authority = ActivationAuthority::open_local(&authority_path, identity).await.unwrap();
            let state = Arc::get_mut(&mut authority).unwrap();
            let ticks = AtomicU64::new(0);
            state.clock = Arc::new(move || Some(Duration::from_secs(ticks.fetch_add(6, Ordering::SeqCst))));
            state.connection_sha256 = Some(fingerprint);
            authority
        };
        let authority = open_authority().await;
        let predecessor = authority.bootstrap("xtdb", Uuid::new_v4()).await.unwrap();
        let cell = Uuid::new_v4();
        let path = directory.path().join("vault");
        FileKms::create_directory(&path).unwrap();
        let kms = FileKms::open(&path, || 0).unwrap();
        let signer = key(7);
        let trusted = Attestors::from([(cell, public_key(&signer))]);
        const PRINCIPAL: &str = "urn:logkeeper:client:recovery-key-custody";
        let mut destination = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&destination, PRINCIPAL).unwrap());
        let genesis = testing::genesis(&destination, 42);
        let root = RootStream::connect(journal.clone(), genesis.stream_id(), genesis.clone()).await.unwrap();
        let binding_file = directory.path().join("destination.json");
        std::fs::write(&binding_file, serde_json::json!({
            "url": destination.url(),
            "anchor": destination.anchor_file(),
            "tls_dir": destination.credentials_dir(PRINCIPAL),
            "root": stream_to_text(genesis.stream_id()),
            "root_genesis": genesis_to_text(&genesis),
        }).to_string()).unwrap();
        let make = async |operation_id| {
            let intent = Intent {
                authority_id: identity, database: "xtdb".to_owned(), expected: predecessor,
                operation_id, cell: Some(cell),
                incarnation: super::super::super::successor_incarnation(identity, "xtdb", predecessor, operation_id, Some(cell)).unwrap(),
            };
            let candidate = intent.candidate().unwrap();
            let stream = root.bind(BindingKey::Incarnation { incarnation: candidate }).await.unwrap();
            let authentication = crate::multi::activation::testing::signed_authentication(predecessor.incarnation, candidate, 17);
            let anchor = SignedInstallationAnchor { journal: journal.anchor().journal().0, stream, position: Lsn(1) };
            Attestation::signed(Evidence {
                version: HELD_KEY_VERSION,
                candidate,
                intent,
                source_position: 11, source_system_time: 13, source_lsn: 17,
                manifest_sha256: [5; 32],
                key: KeyEvidence { generation: 1, authority_sha256: fingerprint },
                hold: Some(held(operation_id, anchor.position)),
                objects_sha256: None,
                durability: None,
                signed_source: authentication.source,
                signed_installation_anchor: Some(anchor),
                source: InstallationSource::Backup,
            }, &signer).unwrap()
        };
        let recovery = |operation_id| RecoveryIntent {
            operation: Operation { predecessor, operation_id },
            destination_cell: Some(cell),
            loss_policy: LossPolicy::AcceptUnknownTail,
        };
        let first = recovery(Uuid::new_v4());
        authority.begin_recovery("xtdb", first, None).await.unwrap();
        let old_proof = make(first.operation.operation_id).await;
        let (_, old_hold) = old_proof.held_key().unwrap();
        kms.create(old_hold.generation).await.unwrap();
        kms.retain_recovery_key(old_hold).await.unwrap();
        assert!(super::super::release_recovery_key(&authority, "xtdb", &old_proof, &kms, None).await.is_err());
        kms.require_recovery_key(old_hold).await.unwrap();

        let selected = recovery(Uuid::new_v4());
        authority.begin_recovery("xtdb", selected, Some(first.operation.operation_id)).await.unwrap();
        assert_eq!(super::super::release_recovery_key(&authority, "xtdb", &old_proof, &kms, None).await.unwrap(), old_hold);
        let proof = make(selected.operation.operation_id).await;
        let (intent, hold) = proof.held_key().unwrap();
        kms.create(hold.generation).await.unwrap();
        kms.retain_recovery_key(hold).await.unwrap();
        let installation = proof.verify(intent, [5; 32], &trusted).unwrap();
        authority.record_recovery_installation("xtdb", selected.operation, installation).await.unwrap();
        authority.freeze_recovery("xtdb", selected.operation).await.unwrap();
        assert!(super::super::release_recovery_key(&authority, "xtdb", &proof, &kms, None).await.is_err());
        assert!(kms.retire(hold.generation, 1).await.is_err());
        let stream = proof.evidence.signed_installation_anchor.unwrap().stream;
        journal.seal(stream, Epoch(1)).await.unwrap();
        journal.append(stream, Epoch(1), Lsn(1), vec![
            Bytes::from_static(b"original checkpoint"),
            Bytes::from_static(b"hold"),
            Bytes::from_static(b"replacement checkpoint"),
        ]).await.unwrap();
        authority.publish_recovery("xtdb", selected.operation).await.unwrap();
        drop(authority);
        drop(kms);

        let authority = open_authority().await;
        let kms = FileKms::open(&path, || 0).unwrap();
        let published = authority.recovery_status("xtdb", selected.operation).await.unwrap();
        assert!(matches!(published, Status::Published { installation, .. } if installation.key_hold == Some(hold)));
        let mut substituted = proof.clone();
        substituted.evidence.key.authority_sha256 = [22; 32];
        assert!(super::super::release_recovery_key(&authority, "xtdb", &substituted, &kms, None).await.is_err());
        kms.require_recovery_key(hold).await.unwrap();
        let journal_reader = Some(binding_file.as_path());
        assert_eq!(
            super::super::release_recovery_key(&authority, "xtdb", &proof, &kms, journal_reader).await.unwrap_err().code,
            "rtdb/activation-custody-replacement",
        );
        journal.trim(stream, Epoch(1), Lsn(1)).await.unwrap();
        assert_eq!(super::super::release_recovery_key(&authority, "xtdb", &proof, &kms, journal_reader).await.unwrap(), hold);
        assert_eq!(super::super::release_recovery_key(&authority, "xtdb", &proof, &kms, journal_reader).await.unwrap(), hold);
        kms.retire(hold.generation, 1).await.unwrap();
        destination.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn exact_intent_archive_cut_and_destination_are_authenticated() {
        let intent = intent();
        let cell = intent.cell.unwrap();
        let key = key(7);
        let manifest_sha256 = [1; 32];
        let candidate = intent.candidate().unwrap();
        let authentication = crate::multi::activation::testing::signed_authentication(intent.expected.incarnation, candidate, 605);
        let proof = Attestation::signed(
            Evidence {
                version: HELD_KEY_VERSION,
                candidate,
                intent: intent.clone(),
                source_position: 71,
                source_system_time: 364100,
                source_lsn: 605,
                manifest_sha256,
                key: KeyEvidence { generation: 1, authority_sha256: [5; 32] },
                hold: Some(held(intent.operation_id, authentication.anchor.position)),
                objects_sha256: None,
                durability: None,
                signed_source: authentication.source,
                signed_installation_anchor: Some(authentication.anchor),
                source: InstallationSource::Backup,
            },
            &key,
        )
        .unwrap();
        let trusted = Attestors::from([(cell, public_key(&key))]);
        let json = serde_json::to_vec_pretty(&proof).unwrap();
        let mut implicit_source = serde_json::to_value(&proof).unwrap();
        assert_eq!(implicit_source["evidence"]["source"], "backup");
        implicit_source["evidence"].as_object_mut().unwrap().remove("source");
        assert!(serde_json::from_value::<Attestation>(implicit_source).is_err());
        let transported: Attestation = serde_json::from_slice(&json).unwrap();
        assert_eq!(
            transported
                .verify(&intent, manifest_sha256, &trusted)
                .unwrap()
                .successor,
            intent.candidate().unwrap(),
        );
        let mut hosted = proof.evidence.clone();
        hosted.version = HOSTED_CUSTODY_VERSION;
        hosted.objects_sha256 = Some([3; 32]);
        let control = super::super::super::testing::Control::start().await;
        hosted.durability = Some(HostedDurability::fixture(&control.anchor()));
        let hosted_backup = Attestation::signed(hosted.clone(), &key).unwrap();
        let mut substituted_media = hosted_backup.clone();
        substituted_media.evidence.durability = Some(HostedDurability::new(&control.anchor(), Uuid::new_v4(), [7; 32]).unwrap());
        assert!(substituted_media.verify(&intent, manifest_sha256, &trusted).is_err());
        hosted.source = InstallationSource::Salvage { keeper: Uuid::new_v4() };
        let hosted_salvage = Attestation::signed(hosted, &key).unwrap();
        assert_eq!(hosted_backup.held_key().unwrap().1, hosted_salvage.held_key().unwrap().1);
        assert_eq!(
            hosted_salvage.verify(&intent, manifest_sha256, &trusted).unwrap().source,
            hosted_salvage.evidence.source,
        );
        let mut substituted = hosted_backup;
        substituted.evidence.source = hosted_salvage.evidence.source;
        assert!(substituted.verify(&intent, manifest_sha256, &trusted).is_err());
        let mut legacy_funded = serde_json::to_value(&proof).unwrap();
        legacy_funded["evidence"]["funded_inventory_sha256"] = serde_json::json!(vec![17_u8; 32]);
        assert!(serde_json::from_value::<Attestation>(legacy_funded).is_err());
        let mut retired_source = serde_json::to_value(&proof).unwrap();
        retired_source["evidence"]["source_head"] = serde_json::Value::Null;
        assert!(serde_json::from_value::<Attestation>(retired_source).is_err());
        assert!(proof.verify(&intent, [2; 32], &trusted).is_err());
        assert!(
            proof
                .verify(&intent, manifest_sha256, &Attestors::new())
                .is_err()
        );
        let wrong_cell = Uuid::new_v4();
        assert!(
            proof
                .verify(
                    &intent,
                    manifest_sha256,
                    &Attestors::from([(wrong_cell, public_key(&key))])
                )
                .is_err()
        );
        let different_key = Ed25519KeyPair::from_seed_unchecked(&[8; 32]).unwrap();
        assert!(
            proof
                .verify(
                    &intent,
                    manifest_sha256,
                    &Attestors::from([(cell, public_key(&different_key))])
                )
                .is_err()
        );

        let mut wrong_intent = intent.clone();
        wrong_intent.operation_id = Uuid::new_v4();
        assert!(
            proof
                .verify(&wrong_intent, manifest_sha256, &trusted)
                .is_err()
        );
        wrong_intent = intent.clone();
        wrong_intent.expected.revision += 1;
        assert!(
            proof
                .verify(&wrong_intent, manifest_sha256, &trusted)
                .is_err()
        );
        wrong_intent = intent.clone();
        wrong_intent.authority_id = Uuid::new_v4();
        assert!(
            proof
                .verify(&wrong_intent, manifest_sha256, &trusted)
                .is_err()
        );

        let mut tampered = proof.clone();
        tampered.evidence.source_position += 1;
        assert!(tampered.verify(&intent, manifest_sha256, &trusted).is_err());
        tampered = proof.clone();
        tampered.evidence.source_system_time += 1;
        assert!(tampered.verify(&intent, manifest_sha256, &trusted).is_err());
        tampered = proof.clone();
        tampered.evidence.source_lsn += 1;
        assert!(tampered.verify(&intent, manifest_sha256, &trusted).is_err());
        tampered = proof;
        tampered.evidence.manifest_sha256 = [2; 32];
        assert!(tampered.verify(&intent, [2; 32], &trusted).is_err());
    }
}
