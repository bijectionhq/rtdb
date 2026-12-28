use logkeeper::LogBackend;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};

use crate::{AppendBatch, CommitProof, ProofKind, StorageRefusal, adapter_step, log_address};

/// A capability obtained only from a verified commit, terminal loss, or installed root.
/// Its numeric position alone cannot authorize a trim.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogCursor(pub(crate) logkeeper::LogCursor);

impl LogCursor {
    pub fn database(&self) -> DatabaseId { DatabaseId::from_log_number(self.0.log_id().0) }
    pub fn through(&self) -> Lsn { Lsn(self.0.through().0) }
    pub fn next(&self) -> Option<Lsn> { self.through().next() }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DurableRoot {
    cursor: LogCursor,
    digest: [u8; 32],
}

impl DurableRoot {
    pub fn cursor(&self) -> &LogCursor { &self.cursor }
    pub fn digest(&self) -> [u8; 32] { self.digest }
    pub fn matches(&self, image: &[u8]) -> bool { self.digest == root_digest(image) }
}

pub fn root_digest(image: &[u8]) -> [u8; 32] { logkeeper::root_digest(image) }

impl From<logkeeper::DurableRoot> for DurableRoot {
    fn from(root: logkeeper::DurableRoot) -> Self {
        Self { cursor: LogCursor(root.through_cursor), digest: root.opaque_root_digest }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LostCut {
    pub(crate) cursor: LogCursor,
    pub(crate) proof: CommitProof,
}

impl LostCut {
    pub fn cursor(&self) -> &LogCursor { &self.cursor }
    pub fn proof(&self) -> &CommitProof { &self.proof }
}

pub(crate) fn portable(proof: logkeeper::CommitProof) -> CommitProof {
    let kind = match proof.kind {
        logkeeper::ProofKind::Append => ProofKind::Append,
        logkeeper::ProofKind::Loss => ProofKind::Loss,
    };
    CommitProof { kind, bytes: proof.bytes }
}

fn evidence(proof: &CommitProof, expected: ProofKind) -> Result<logkeeper::CommitProof, StorageRefusal> {
    if !adapter_step::usable_proof(proof.kind == expected, proof.bytes.is_empty()) { return Err(StorageRefusal::IntegrityFault); }
    let kind = match expected {
        ProofKind::Append => logkeeper::ProofKind::Append,
        ProofKind::Loss => logkeeper::ProofKind::Loss,
    };
    Ok(logkeeper::CommitProof { kind, bytes: proof.bytes.clone() })
}

pub(crate) fn verify(
    log: &dyn LogBackend, database: DatabaseId, proof: &CommitProof, expected: ProofKind,
) -> Result<LogCursor, StorageRefusal> {
    let proof = evidence(proof, expected)?;
    log.verify_commit_proof(log_address::log_id(database.uuid()), &proof).map(LogCursor).map_err(Into::into)
}

pub(crate) fn verify_payloads(
    log: &dyn LogBackend, batch: &AppendBatch, proof: &CommitProof,
) -> Result<LogCursor, StorageRefusal> {
    let proof = evidence(proof, ProofKind::Append)?;
    let id = log_address::log_id(batch.database.uuid());
    log.verify_payloads(id, logkeeper::Lsn(batch.at.0), &batch.payloads, &proof).map(LogCursor).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loss_cannot_be_submitted_as_commit_evidence() {
        let loss = portable(logkeeper::CommitProof { kind: logkeeper::ProofKind::Loss, bytes: "loss".into() });
        assert_eq!(evidence(&loss, ProofKind::Append), Err(StorageRefusal::IntegrityFault));
    }
}
