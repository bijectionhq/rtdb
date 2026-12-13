use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::error::{Anomaly, ForbiddenKind, Kind};
#[cfg(feature = "arrow")]
use crate::value::Value;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelScope {
    pub read: BTreeSet<Vec<u8>>,
    pub write: BTreeSet<Vec<u8>>,
}

impl LabelScope {
    pub fn main_read_database_id(&self, database_id: [u8; 16]) -> [u8; 16] {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"rtdb.v1/main-merged-visibility");
        hash.update(&database_id);
        for label in &self.read {
            hash.update(&(label.len() as u64).to_be_bytes());
            hash.update(label);
        }
        hash.finalize()[..16].try_into().expect("SHA-256 contains 16 bytes")
    }
}

/// Effective row authority after the caller has been admitted to read a database.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReaderScope {
    #[default]
    PublicOnly,
    Unrestricted,
    Scoped { labels: LabelScope },
}

/// Effective visibility as used by a transaction decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionVisibility {
    rows: ReaderScope,
    writes: WriteLabels,
    reader_scope_token: Option<ReaderScopeToken>,
    bound_authority: BoundAuthority,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BoundAuthority {
    None,
    Write,
    EscrowHold,
    /// Both grants were proved for a Release. The ordered charge decides which grant can settle it.
    EscrowRelease,
    /// A private operation admitted by the same-cell Control mTLS mount.
    EscrowOperator,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteLabels {
    All,
    Only(BTreeSet<Vec<u8>>),
}

/// A commit's opaque scope, compared with a bound's declared set of cleared scopes.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ReaderScopeToken(pub [u8; 32]);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtectedRowUnreadable;

impl From<ProtectedRowUnreadable> for Anomaly {
    fn from(_: ProtectedRowUnreadable) -> Self {
        Self::from_code(
            Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable).code(),
            "A transaction decision encountered a protected row outside the caller's visibility",
        )
    }
}

/// How the reader sees a table under the visibility declaration at the read cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowAccess<'a> {
    All,
    Hidden,
    Labels(&'a BTreeSet<Vec<u8>>),
}

impl ReaderScope {
    pub fn scoped(labels: LabelScope) -> Self {
        Self::Scoped { labels }
    }

    pub fn for_decision(self) -> DecisionVisibility {
        let writes = match &self {
            Self::Unrestricted => WriteLabels::All,
            Self::Scoped { labels } => WriteLabels::Only(labels.write.clone()),
            Self::PublicOnly => WriteLabels::Only(BTreeSet::new()),
        };
        DecisionVisibility { rows: self, writes, reader_scope_token: None, bound_authority: BoundAuthority::Write }
    }

    /// The effective read scope, including the distinction between public and
    /// unrestricted reads. A capability's write-only labels do not affect it.
    pub fn read_fingerprint(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"rtdb.read/visibility/v1\0");
        match self {
            Self::PublicOnly => hash.update([0]),
            Self::Unrestricted => hash.update([1]),
            Self::Scoped { labels } => {
                hash.update([2]);
                for label in &labels.read {
                    hash.update((label.len() as u64).to_be_bytes());
                    hash.update(label);
                }
            }
        }
        hash.finalize().into()
    }

    pub fn for_table(&self, governed: bool) -> RowAccess<'_> {
        match (self, governed) {
            (_, false) | (Self::Unrestricted, true) => RowAccess::All,
            (Self::PublicOnly, true) => RowAccess::Hidden,
            (Self::Scoped { labels }, true) => RowAccess::Labels(&labels.read),
        }
    }
}

/// The visibility of a statement that may use either kind of read.
#[derive(Clone, Debug)]
pub enum ReadVisibility {
    Query(ReaderScope),
    Decision(DecisionVisibility),
}

impl From<ReaderScope> for ReadVisibility {
    fn from(scope: ReaderScope) -> Self { Self::Query(scope) }
}

impl From<DecisionVisibility> for ReadVisibility {
    fn from(visibility: DecisionVisibility) -> Self { Self::Decision(visibility) }
}

impl ReadVisibility {
    pub fn row_access(&self, governed: bool) -> RowAccess<'_> {
        match self {
            Self::Query(scope) => scope.for_table(governed),
            Self::Decision(visibility) => visibility.rows.for_table(governed),
        }
    }

    pub fn filters_table(&self, governed: bool) -> bool {
        matches!(self, Self::Query(scope) if scope.for_table(governed) == RowAccess::Hidden)
    }

    pub fn restricts_table(&self, governed: bool) -> bool {
        self.row_access(governed) != RowAccess::All
    }

    pub fn needs_label(&self, governed: bool) -> bool {
        matches!(self.row_access(governed), RowAccess::Labels(_))
    }

    pub fn requires_inspection(&self, governed: bool) -> bool {
        matches!(self, Self::Decision(_)) && self.restricts_table(governed)
    }

    pub fn admits_winner(&self, governed: bool, label: Option<&[u8]>) -> Result<bool, ProtectedRowUnreadable> {
        match self {
            Self::Query(scope) => Ok(scope.for_table(governed).admits(label)),
            Self::Decision(visibility) => visibility.require(governed, label).map(|()| true),
        }
    }
}

impl DecisionVisibility {
    pub fn unrestricted() -> Self {
        ReaderScope::Unrestricted.for_decision()
    }

    pub fn read_scope(&self) -> &ReaderScope { &self.rows }

    pub fn bound_authority(&self) -> BoundAuthority { self.bound_authority }

    pub fn with_bound_authority(mut self, admitted: BoundAuthority) -> Self {
        self.bound_authority = admitted;
        self
    }

    pub fn with_write_labels(mut self, admitted: WriteLabels) -> Self {
        self.writes = admitted;
        self
    }

    pub fn admits_write_label(&self, label: &[u8]) -> bool {
        match &self.writes {
            WriteLabels::All => true,
            WriteLabels::Only(labels) => labels.contains(label),
        }
    }

    pub const fn reader_scope_token(&self) -> Option<ReaderScopeToken> { self.reader_scope_token }

    /// Carries a token already admitted by the caller's authority boundary.
    pub fn with_reader_scope_token(mut self, admitted: Option<ReaderScopeToken>) -> Self {
        self.reader_scope_token = admitted;
        self
    }

    /// A retry must carry the same admitted scope before it can read the original decision.
    pub fn bind_submit_fingerprint(&self, fingerprint: [u8; 32]) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let Some(token) = self.reader_scope_token else { return fingerprint; };
        Sha256::new_with_prefix(b"rtdb.submit/reader-scope/v1\0")
            .chain_update(fingerprint).chain_update(token.0).finalize().into()
    }

    pub fn require(&self, governed: bool, label: Option<&[u8]>) -> Result<(), ProtectedRowUnreadable> {
        self.rows.for_table(governed).admits(label).then_some(()).ok_or(ProtectedRowUnreadable)
    }

    pub fn is_unrestricted(&self) -> bool {
        self.rows == ReaderScope::Unrestricted
    }

    pub fn restricts_table(&self, governed: bool) -> bool {
        self.rows.for_table(governed) != RowAccess::All
    }
}

#[cfg(feature = "arrow")]
fn binary_label(value: Option<&Value>) -> Option<&[u8]> {
    match value {
        Some(Value::Binary(label) | Value::FixedSizeBinary(label)) => Some(label),
        _ => None,
    }
}

impl RowAccess<'_> {
    pub fn admits(self, label: Option<&[u8]>) -> bool {
        match self {
            Self::All => true,
            Self::Hidden => false,
            Self::Labels(allowed) => label.is_some_and(|label| !label.is_empty() && allowed.contains(label)),
        }
    }

    #[cfg(feature = "arrow")]
    pub fn admits_cell(self, value: Option<&Value>) -> bool {
        self.admits(binary_label(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_legal_hold_table_has_a_builtin_hold_label() {
        use crate::id::TableRef;

        assert_eq!(Visibility::builtin(&TableRef::new("sys", "held")).unwrap().column, "hold");
        for (schema, table) in [("app", "held"), ("sys", "held_index"), ("sys", "HELD")] {
            assert!(Visibility::builtin(&TableRef::new(schema, table)).is_none());
        }
    }

    #[test]
    fn write_labels_do_not_grant_protected_reads() {
        let label = b"singleton";
        let decision = ReaderScope::PublicOnly.for_decision()
            .with_write_labels(WriteLabels::Only([label.to_vec()].into()));
        assert!(decision.admits_write_label(label));
        assert!(!decision.admits_write_label(b"another"));
        assert!(decision.require(true, Some(label)).is_err());
    }

    #[test]
    fn main_read_namespace_preserves_sorted_read_labels_and_ignores_write_labels() {
        let scope = LabelScope {
            read: BTreeSet::from([b"bc".to_vec(), b"a".to_vec()]),
            write: BTreeSet::from([b"write-only".to_vec()]),
        };
        let expected = [
            0xab, 0x61, 0x7c, 0x3a, 0x71, 0x77, 0x3f, 0x58,
            0xb8, 0x41, 0xbf, 0x21, 0x13, 0x62, 0xf4, 0x94,
        ];
        assert_eq!(scope.main_read_database_id([3; 16]), expected);
        assert_eq!(LabelScope { write: BTreeSet::new(), ..scope }.main_read_database_id([3; 16]), expected);
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn only_a_nonempty_label_in_the_read_scope_is_visible() {
        let scope = ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([vec![1]]),
            write: BTreeSet::new(),
        });
        let access = scope.for_table(true);
        assert!(access.admits_cell(Some(&Value::Binary(vec![1]))));
        assert!(access.admits_cell(Some(&Value::FixedSizeBinary(vec![1]))));
        assert!(!access.admits_cell(Some(&Value::Binary(vec![2]))));
        assert!(!access.admits_cell(Some(&Value::Binary(vec![]))));
        assert!(!access.admits_cell(Some(&Value::Null)));
        assert!(ReaderScope::Unrestricted.for_table(true).admits(None));
    }

    #[test]
    fn public_reads_admit_only_ungoverned_tables() {
        let scope = ReaderScope::PublicOnly;
        assert!(scope.for_table(false).admits(None));
        assert!(!scope.for_table(true).admits(None));
        assert!(!scope.for_table(true).admits(Some(b"label")));
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Visibility {
    pub column: String,
}

impl Visibility {
    /// The kernel's held copies are governed by their hold ID at every cut.
    pub fn builtin(table: &crate::id::TableRef) -> Option<&'static Self> {
        static HELD: std::sync::LazyLock<Visibility> = std::sync::LazyLock::new(|| Visibility { column: "hold".into() });
        table.is_legal_hold().then(|| &*HELD)
    }

    #[cfg(feature = "arrow")]
    pub fn label<'a>(&self, cells: &'a crate::ordered::StructFields<crate::value::Value>) -> Option<&'a [u8]> {
        use crate::value::Value;
        match cells.get(&self.column)? {
            Value::Binary(label) | Value::FixedSizeBinary(label) if !label.is_empty() => Some(label),
            _ => None,
        }
    }
}
