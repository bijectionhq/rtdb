#[path = "section_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_step;

use bincode::Options;
use rtdb_index::section::SectionKey;
use rtdb_storage_encoding::read_token::{SectionCursorToken, TokenPayload};
use rtdb_storage_encoding::coord::Cut;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use super::Query;
use rtdb_storage_encoding::digest::Sha256Writer;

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

fn context_writer(
    index: Option<([u8; 32], [u8; 8])>, incarnation: u64, scope: [u8; 32], erasures: [u8; 32],
) -> Sha256Writer {
    let domain = section_step::domain(
        index.is_some(), b"rtdb.read/strict-scan-position/v1\0", b"rtdb.read/section-position/v1\0",
    );
    let mut writer = Sha256Writer::with_prefix(domain);
    writer.update(&section_step::header(index, incarnation.to_be_bytes(), scope, erasures));
    writer
}

impl SectionCursor {
    pub fn encode(&self) -> Result<Vec<u8>> {
        encoding().serialize(self).map_err(|_| SectionCursorToken::invalid())
    }

    pub fn decode(authenticated: &[u8]) -> Result<Self> {
        encoding().deserialize(authenticated).map_err(|_| SectionCursorToken::invalid())
    }

    /// Reconcile the authenticated payload with the independently selected cut.
    /// The query engine checks the plan and erasure context when it resumes.
    pub fn decode_at(cut: Cut, authenticated: &[u8]) -> Result<Self> {
        let cursor = Self::decode(authenticated)?;
        if !matches!(super::binding::at_cut(cursor.cut, cut), super::binding::Taken::GoesOn) {
            return Err(SectionCursorToken::invalid());
        }
        Ok(cursor)
    }

    /// Whether the cursor was made by a page of the read at `cut` whose context is `context`.
    pub fn goes_on(&self, cut: Cut, context: [u8; 32]) -> bool {
        super::binding::goes_on((self.cut, self.context), (cut, context))
    }

    pub fn scan_context(query: &Query, scope: [u8; 32], erasures: [u8; 32], incarnation: u64) -> [u8; 32] {
        let mut writer = context_writer(None, incarnation, scope, erasures);
        // A strict scan reads a committed cut (`Query::check`), and `section_after` holds this digest.
        let Query { predicate, shape, staged: _, section_after: _ } = query;
        writer.value(&(predicate, shape));
        writer.finalize()
    }

    pub fn context(
        query: &Query, section: &SectionKey, scope: [u8; 32], erasures: [u8; 32], incarnation: u64,
    ) -> [u8; 32] {
        // The identity is of the projection, and the predicate names the table.
        let SectionKey { table: _, identity, generation } = section;
        let index = (*identity, generation.to_be_bytes());
        let mut writer = context_writer(Some(index), incarnation, scope, erasures);
        let Query { predicate, shape, staged, section_after: _ } = query;
        writer.value(&(predicate, shape, staged));
        writer.finalize()
    }
}

fn encoding() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes().with_limit(section_step::codec_limit(SectionCursorToken::MAX_BYTES))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::{Predicate, ValidSelect}, query::Shape};
    use rtdb_schema::model::TableName;
    use sha2::{Digest, Sha256};

    #[test]
    fn section_continuation_binds_both_cut_and_context() {
        let cursor = SectionCursor {
            cut: Cut::new([1; 16], 7), context: [3; 32],
            position: SectionPosition::StrictScan { next: 1, predecessor: None },
        };
        assert!(cursor.goes_on(cursor.cut, cursor.context));
        assert!(!cursor.goes_on(Cut::new([1; 16], 8), cursor.context));
        assert!(!cursor.goes_on(Cut::new([2; 16], 7), cursor.context));
        assert!(!cursor.goes_on(cursor.cut, [4; 32]));
    }

    #[test]
    fn section_and_scan_contexts_match_bincode_serialize_digests() {
        let table = TableName::new("app", "orders").unwrap();
        let query = Query {
            predicate: Predicate {
                table: table.clone(),
                partition_in: [b"east".to_vec()].into(),
                partition_prefixes: Default::default(),
                valid: ValidSelect::All,
                filter: None,
            },
            shape: Shape::Count,
            staged: Default::default(),
            section_after: None,
        };
        let section = SectionKey { table: table.table_ref(), identity: [7; 32], generation: 11 };
        let scope = [3; 32];
        let erasures = [5; 32];
        let incarnation: u64 = 19;

        let mut expected_scan = Sha256::new_with_prefix(b"rtdb.read/strict-scan-position/v1\0");
        expected_scan.update(incarnation.to_be_bytes());
        expected_scan.update(scope);
        expected_scan.update(erasures);
        expected_scan.update(bincode::serialize(&(&query.predicate, &query.shape)).unwrap());
        assert_eq!(
            SectionCursor::scan_context(&query, scope, erasures, incarnation),
            <[u8; 32]>::from(expected_scan.finalize()),
        );

        let mut expected_section = Sha256::new_with_prefix(b"rtdb.read/section-position/v1\0");
        expected_section.update(section.identity);
        expected_section.update(section.generation.to_be_bytes());
        expected_section.update(incarnation.to_be_bytes());
        expected_section.update(scope);
        expected_section.update(erasures);
        expected_section.update(bincode::serialize(&(&query.predicate, &query.shape, &query.staged)).unwrap());
        assert_eq!(
            SectionCursor::context(&query, &section, scope, erasures, incarnation),
            <[u8; 32]>::from(expected_section.finalize()),
        );
    }
}
