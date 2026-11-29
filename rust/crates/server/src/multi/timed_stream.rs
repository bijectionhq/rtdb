//! Installed trust and proof conversion for timed originals on consensus
//! streams, and the writer-driven journal connection.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read},
    path::Path,
    sync::Arc,
    time::Duration,
};

use legacy_journal::JournalError;
use ring::signature::{ED25519, UnparsedPublicKey};
use rtdb_stream_journal::{Anchor, Credentials, KeeperId, StreamJournal, TimedOriginalVerifier};
use rtdb_types::Timestamp;
use serde::Deserialize;
use uuid::Uuid;

const MAX_TRUST_BYTES: u64 = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TrustConfiguration {
    keepers: Vec<TrustedKeeper>,
    maximum_payload_bytes: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TrustedKeeper {
    identity: Uuid,
    verification_key: [u8; 32],
}

struct Trust(BTreeMap<u128, [u8; 32]>);

impl TimedOriginalVerifier for Trust {
    fn verify(&self, keeper: KeeperId, statement: &[u8], signature: &[u8; 64]) -> bool {
        self.0.get(&keeper.0).is_some_and(|key| {
            UnparsedPublicKey::new(&ED25519, key)
                .verify(statement, signature)
                .is_ok()
        })
    }
}

pub(super) async fn connect(
    url: &str,
    credentials: &Credentials,
    deadline: Duration,
) -> io::Result<StreamJournal> {
    StreamJournal::connect(url, credentials, installed_anchor()?, deadline).await
}

/// P0 shim: removed by P4, whose journal binding file carries the anchor.
/// The writer-driven journal's trust anchor, at `RTDB_JOURNAL_ANCHOR_FILE`.
fn installed_anchor() -> io::Result<Anchor> {
    let path = std::env::var_os("RTDB_JOURNAL_ANCHOR_FILE").ok_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "A writer-driven journal requires RTDB_JOURNAL_ANCHOR_FILE")
    })?;
    let path = Path::new(&path);
    if !path.is_absolute() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "RTDB_JOURNAL_ANCHOR_FILE must be absolute"));
    }
    Anchor::read(&mut File::open(path)?)
}

/// The keeper trust in `RTDB_TIMED_ORIGINAL_TRUST_FILE`, shared by the stream
/// Writer and consensus journals, with the optional timed payload limit.
pub(super) fn installed_trust() -> io::Result<Option<(Arc<dyn TimedOriginalVerifier>, Option<usize>)>> {
    let Some(path) = std::env::var_os("RTDB_TIMED_ORIGINAL_TRUST_FILE") else {
        return Ok(None);
    };
    let path = Path::new(&path);
    if !path.is_absolute() {
        return Err(invalid_trust());
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_TRUST_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_TRUST_BYTES {
        return Err(invalid_trust());
    }
    let config: TrustConfiguration = serde_json::from_slice(&bytes).map_err(|_| invalid_trust())?;
    let mut keys = BTreeMap::new();
    let mut authorities = BTreeSet::new();
    for keeper in config.keepers {
        if keeper.identity.is_nil()
            || keeper.verification_key == [0; 32]
            || !authorities.insert(keeper.verification_key)
            || keys
                .insert(keeper.identity.as_u128(), keeper.verification_key)
                .is_some()
        {
            return Err(invalid_trust());
        }
    }
    if keys.len() < 2 || config.maximum_payload_bytes == Some(0) {
        return Err(invalid_trust());
    }
    Ok(Some((Arc::new(Trust(keys)), config.maximum_payload_bytes)))
}

fn invalid_trust() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "Invalid native journal timed-original trust",
    )
}

pub(super) fn request(original: rtdb_db::TimedOriginal) -> rtdb_stream_journal::TimedOriginal {
    rtdb_stream_journal::TimedOriginal {
        stream: original.stream,
        epoch: original.epoch,
        at: original.at,
        payload_sha256: original.payload_sha256,
        exclusive_cutoff_micros: original.cutoff.before().0,
        receiver_certificate_sha256: original.cutoff.certificate_sha256(),
    }
}

pub(super) fn proof(
    original: rtdb_db::TimedOriginal,
    proof: rtdb_stream_journal::TimedOriginalProof,
) -> legacy_journal::Result<rtdb_db::TimedOriginalProof> {
    if proof.original != request(original) {
        return Err(JournalError::Unavailable);
    }
    Ok(rtdb_db::TimedOriginalProof {
        original,
        quorum_sync_at: Timestamp(proof.original_quorum_sync_upper_micros),
        evidence_sha256: proof.verified_evidence_sha256,
    })
}
