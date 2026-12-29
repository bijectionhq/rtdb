use rtdb_value::error::public;

use serde::{Deserialize, Serialize};

use rtdb_value::error::Anomaly;
#[cfg(feature = "owned")]
use rtdb_storage_encoding::value::Value;

/// The opaque scope that a row carries. The caller chose its bytes, and RTDB compares them and nothing else.
pub type ScopeTag = Vec<u8>;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod authority;
pub use authority::{DecisionScope, DecisionSupport, ProtectedRowUnreadable, RowAccess, RowAnswers, RowWrites, ScopeFilter, StatementScope};

impl From<ProtectedRowUnreadable> for Anomaly {
    fn from(_: ProtectedRowUnreadable) -> Self {
        Self::from_code(
            public::PROTECTED_ROW_UNREADABLE.code(),
            "A transaction decision requires read authority",
        )
    }
}

impl ScopeFilter {
    pub fn read_fingerprint(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        Sha256::new_with_prefix(b"rtdb.read/authority/v2").chain_update([u8::from(self.access().is_allowed())]).finalize().into()
    }
}

impl From<ScopeFilter> for StatementScope {
    fn from(scope: ScopeFilter) -> Self { Self::Query(scope) }
}

impl From<DecisionScope> for StatementScope {
    fn from(scope: DecisionScope) -> Self { Self::Decision(scope) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "owned")]
    #[test]
    fn scope_labels_require_nonempty_binary_cells() {
        let column = ScopeTagColumn { column: "tag".into() };
        let cells = rtdb_storage_encoding::ordered::StructFields::from([
            ("tag".into(), Value::Binary(vec![1])),
            ("fixed".into(), Value::FixedSizeBinary(vec![2])),
            ("empty".into(), Value::Binary(Vec::new())),
        ]);
        assert_eq!(column.label(&cells), Some([1].as_slice()));
        assert_eq!(ScopeTagColumn::label_in("fixed", &cells), Some([2].as_slice()));
        assert_eq!(ScopeTagColumn::label_in("empty", &cells), None);
        assert_eq!(ScopeTagColumn::label_in("absent", &cells), None);
    }

    #[test]
    fn default_scope_hides_query_rows_and_refuses_decision_reads() {
        let scope = ScopeFilter::default();
        assert_eq!(StatementScope::Query(scope).admits_winner(), Ok(false));
        assert_eq!(scope.for_decision().require_read(), Err(ProtectedRowUnreadable));
    }

    #[test]
    fn database_roles_apply_independently_of_the_row_contents() {
        let read = StatementScope::Query(ScopeFilter::Database);
        assert_eq!(read.admits_winner(), Ok(true));
        assert_eq!(StatementScope::Query(ScopeFilter::Denied).admits_winner(), Ok(false));
        let write = ScopeFilter::Denied.for_decision();
        assert_eq!(write.clear(DecisionSupport::Written), Ok(()));
        assert_eq!(write.clear(DecisionSupport::Open), Err(ProtectedRowUnreadable));
        assert_eq!(StatementScope::Decision(write).admit_table(), Err(ProtectedRowUnreadable));
    }
}

#[cfg(feature = "owned")]
fn binary_label(value: Option<&Value>) -> Option<&[u8]> {
    match value {
        Some(Value::Binary(label) | Value::FixedSizeBinary(label)) => Some(label),
        _ => None,
    }
}

/// The column whose cell is the [`ScopeTag`] of its row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeTagColumn {
    pub column: String,
}

#[cfg(feature = "owned")]
impl ScopeTagColumn {
    pub fn label<'a>(&self, cells: &'a rtdb_storage_encoding::ordered::StructFields<Value>) -> Option<&'a [u8]> {
        Self::label_in(&self.column, cells)
    }

    /// The label a stored row carries in `column`.
    pub fn label_in<'a>(column: &str, cells: &'a rtdb_storage_encoding::ordered::StructFields<Value>) -> Option<&'a [u8]> {
        binary_label(cells.get(column)).filter(|label| !label.is_empty())
    }
}
