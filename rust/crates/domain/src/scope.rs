use rtdb_value::error::public;

use serde::{Deserialize, Serialize};

use rtdb_value::error::Anomaly;
#[cfg(feature = "owned")]
use rtdb_storage_encoding::value::Value;

/// The opaque scope that a row carries. The caller chose its bytes, and RTDB compares them and nothing else.
pub type ScopeTag = Vec<u8>;

/// Database read authority after admission. Table grants are checked before binding a request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScopeFilter {
    #[default]
    Denied,
    Database,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionScope {
    rows: ScopeFilter,
    row_writes: RowWrites,
}

/// Whether the answer of a decision may tell its caller about stored rows, which the Read right grants on every table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowAnswers {
    Refused,
    Given,
}

/// Whether the decision may do more than erase, which the Write right grants.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowWrites {
    Refused,
    Given,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtectedRowUnreadable;

impl From<ProtectedRowUnreadable> for Anomaly {
    fn from(_: ProtectedRowUnreadable) -> Self {
        Self::from_code(
            public::PROTECTED_ROW_UNREADABLE.code(),
            "A transaction decision requires read authority",
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecisionSupport {
    Written,
    Open,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowAccess {
    All,
    Hidden,
}

impl RowAccess {
    pub fn is_allowed(self) -> bool { self == Self::All }
}

impl ScopeFilter {
    pub fn for_decision(self) -> DecisionScope {
        DecisionScope { rows: self, row_writes: RowWrites::Given }
    }

    pub fn read_fingerprint(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        Sha256::new_with_prefix(b"rtdb.read/authority/v2").chain_update([u8::from(self.access().is_allowed())]).finalize().into()
    }

    pub fn access(&self) -> RowAccess {
        match self {
            Self::Database => RowAccess::All,
            Self::Denied => RowAccess::Hidden,
        }
    }
}

/// The scope of a statement that may use either kind of read.
#[derive(Clone, Debug)]
pub enum StatementScope {
    Query(ScopeFilter),
    Decision(DecisionScope),
}

impl From<ScopeFilter> for StatementScope {
    fn from(scope: ScopeFilter) -> Self { Self::Query(scope) }
}

impl From<DecisionScope> for StatementScope {
    fn from(scope: DecisionScope) -> Self { Self::Decision(scope) }
}

impl StatementScope {
    /// The scope that a row of this statement is seen under.
    fn scope(&self) -> &ScopeFilter {
        match self {
            Self::Query(scope) => scope,
            Self::Decision(decision) => &decision.rows,
        }
    }

    pub fn row_access(&self) -> RowAccess { self.scope().access() }

    pub fn filters_table(&self) -> bool { matches!(self, Self::Query(ScopeFilter::Denied)) }

    pub fn restricts_table(&self) -> bool { self.row_access() == RowAccess::Hidden }

    pub fn admit_table(&self) -> Result<(), ProtectedRowUnreadable> {
        match self {
            Self::Query(_) => Ok(()),
            Self::Decision(decision) => decision.require_read(),
        }
    }

    pub fn admits_winner(&self) -> Result<bool, ProtectedRowUnreadable> {
        self.admit_table()?;
        Ok(self.row_access().is_allowed())
    }
}

impl DecisionScope {
    pub fn unrestricted() -> Self { ScopeFilter::Database.for_decision() }

    pub fn read_scope(&self) -> &ScopeFilter { &self.rows }

    pub fn row_writes(&self) -> RowWrites { self.row_writes }

    pub fn with_row_writes(mut self, admitted: RowWrites) -> Self {
        self.row_writes = admitted;
        self
    }

    pub fn row_answers(&self) -> RowAnswers {
        match self.rows {
            ScopeFilter::Database => RowAnswers::Given,
            ScopeFilter::Denied => RowAnswers::Refused,
        }
    }

    pub fn with_row_answers(mut self, admitted: RowAnswers) -> Self {
        self.rows = match admitted {
            RowAnswers::Given => ScopeFilter::Database,
            RowAnswers::Refused => ScopeFilter::Denied,
        };
        self
    }

    pub fn may_write(&self) -> bool { self.row_writes == RowWrites::Given }

    pub fn require_read(&self) -> Result<(), ProtectedRowUnreadable> {
        self.rows.access().is_allowed().then_some(()).ok_or(ProtectedRowUnreadable)
    }

    pub fn clear(&self, support: DecisionSupport) -> Result<(), ProtectedRowUnreadable> {
        if support == DecisionSupport::Written && self.may_write() { return Ok(()); }
        self.require_read()
    }

    pub fn is_unrestricted(&self) -> bool { self.rows == ScopeFilter::Database && self.may_write() }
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
