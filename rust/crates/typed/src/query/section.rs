use bincode::Options;
use rtdb_index::section::SectionKey;
use rtdb_index::read_token::{SectionCursorToken, TokenPayload};
use rtdb_value::{coord::Cut, error::Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::Query;

/// The first unexamined aggregate prefix, or the end of one examined row candidate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SectionPosition {
    Rows { suffix: Vec<u8>, place: Vec<u8> },
    Aggregate { next: Vec<u8> },
    StrictScan { next: u64, predecessor: Option<ScanPredecessor> },
}

/// Fingerprints of the preceding scan certificate's independently reusable openings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanCertificateOpening {
    pub shared: [u8; 32],
    pub owners: Vec<(u32, [u8; 32])>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanPredecessor {
    pub digest: [u8; 32],
    pub opening: ScanCertificateOpening,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SectionCursor {
    pub cut: Cut,
    pub context: [u8; 32],
    pub position: SectionPosition,
}

impl SectionCursor {
    pub fn encode(&self) -> Result<Vec<u8>> {
        encoding().serialize(self).map_err(|_| SectionCursorToken::invalid())
    }

    pub fn decode(authenticated: &[u8]) -> Result<Self> {
        encoding().deserialize(authenticated).map_err(|_| SectionCursorToken::invalid())
    }

    pub fn scan_context(query: &Query, scope: [u8; 32], erasures: [u8; 32], incarnation: u64) -> [u8; 32] {
        let mut digest = Sha256::new_with_prefix(b"rtdb.read/strict-scan-position/v1\0");
        digest.update(incarnation.to_be_bytes());
        digest.update(scope);
        digest.update(erasures);
        digest.update(bincode::serialize(&(&query.predicate, &query.shape)).expect("a typed scan has a fixed serialization"));
        digest.finalize().into()
    }

    pub fn context(
        query: &Query, section: &SectionKey, scope: [u8; 32], erasures: [u8; 32], incarnation: u64,
    ) -> [u8; 32] {
        let mut digest = Sha256::new_with_prefix(b"rtdb.read/section-position/v1\0");
        digest.update(section.identity);
        digest.update(section.generation.to_be_bytes());
        digest.update(incarnation.to_be_bytes());
        digest.update(scope);
        digest.update(erasures);
        let shape = (&query.predicate, &query.shape, &query.staged);
        digest.update(bincode::serialize(&shape).expect("a typed query has a fixed serialization"));
        digest.finalize().into()
    }
}

fn encoding() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes().with_limit(SectionCursorToken::MAX_BYTES as u64)
}
