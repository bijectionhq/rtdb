//! Pure erasure decision over pending-erase state, independent of the writer head.

use rtdb_value::{
    coord::Version,
    error::{Anomaly, AnomalyCategory, NOT_ERASABLE, UNKNOWN_TABLE},
    id::{EntityId, Iid, TableRef},
};
use serde::{Deserialize, Serialize};

/// A row of a placed table erased by its `_id` and locality value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacedEraseRow {
    pub id: EntityId,
    pub locality: EntityId,
}

/// Which rows an erasure request removes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EraseForm {
    /// Erase every version of the named entities in `table`.
    Entities { table: TableRef, ids: Vec<EntityId> },
    /// Erase every version of the named rows of a placed table.
    Placed { table: TableRef, rows: Vec<PlacedEraseRow> },
    /// Erase every version of the named internal entity ids in `table`.
    Iids { table: TableRef, iids: Vec<Iid> },
    /// Record an erase scope for `table` when no local rows matched, for fork descendants.
    Scope { table: TableRef },
}

impl EraseForm {
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Entities { table, .. }
            | Self::Placed { table, .. }
            | Self::Iids { table, .. }
            | Self::Scope { table } => table,
        }
    }
}

/// A single erasure request submitted at the database's ordering point.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasureRequest {
    pub key: Vec<u8>,
    pub form: EraseForm,
    pub permit_digest: Option<[u8; 32]>,
    pub require_erasable: bool,
}

impl ErasureRequest {
    pub fn entities(
        key: Vec<u8>,
        table: TableRef,
        ids: Vec<EntityId>,
        permit_digest: Option<[u8; 32]>,
        require_erasable: bool,
    ) -> Self {
        Self {
            key,
            form: EraseForm::Entities { table, ids },
            permit_digest,
            require_erasable,
        }
    }

    pub fn placed(
        key: Vec<u8>,
        table: TableRef,
        rows: Vec<PlacedEraseRow>,
        permit_digest: Option<[u8; 32]>,
        require_erasable: bool,
    ) -> Self {
        Self {
            key,
            form: EraseForm::Placed { table, rows },
            permit_digest,
            require_erasable,
        }
    }

    pub fn iids(key: Vec<u8>, table: TableRef, iids: Vec<Iid>) -> Self {
        Self {
            key,
            form: EraseForm::Iids { table, iids },
            permit_digest: None,
            require_erasable: false,
        }
    }

    pub fn scope(
        key: Vec<u8>,
        table: TableRef,
        permit_digest: Option<[u8; 32]>,
        require_erasable: bool,
    ) -> Self {
        Self {
            key,
            form: EraseForm::Scope { table },
            permit_digest,
            require_erasable,
        }
    }

    pub fn table(&self) -> &TableRef {
        self.form.table()
    }
}

/// Reclaim-owned pending-erase state passed to [`decide_erasure`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingEraseState {
    /// Position of an earlier erase whose receipt is still pending arming.
    pub pending_erasure: Option<Version>,
    /// Whether the target table has a definition or held rows in the database.
    pub table_known: bool,
    /// Whether the target table is declared erasable.
    pub table_erasable: bool,
}

/// The pure decision of an [`ErasureRequest`] against [`PendingEraseState`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErasureDecision {
    /// Apply the erase form and start its receipt as pending arming.
    Apply(EraseForm),
    /// Refuse with a receipted caller error.
    Refuse(Anomaly),
    /// An earlier erase is still pending arming; non-terminal busy reply.
    PendingErasure { at: Version },
}

/// Decides an erasure request against reclaim's pending-erase state alone.
pub fn decide_erasure(state: PendingEraseState, request: &ErasureRequest) -> ErasureDecision {
    if let Some(at) = state.pending_erasure {
        return ErasureDecision::PendingErasure { at };
    }
    let table = request.table();
    if request.require_erasable {
        if !state.table_known {
            return ErasureDecision::Refuse(Anomaly::new(
                AnomalyCategory::NotFound,
                UNKNOWN_TABLE,
                format!("The table {table} is not defined"),
            ));
        }
        if !state.table_erasable {
            return ErasureDecision::Refuse(Anomaly::incorrect(
                NOT_ERASABLE,
                format!("The table {table} is not declared erasable"),
            ));
        }
    }
    ErasureDecision::Apply(request.form.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> TableRef {
        TableRef::new("public", "docs")
    }

    #[test]
    fn a_pending_erase_blocks_a_second_erase_before_table_checks() {
        let request = ErasureRequest::entities(
            vec![1; 16],
            table(),
            vec![EntityId::Integer(1)],
            None,
            true,
        );
        let decision = decide_erasure(
            PendingEraseState {
                pending_erasure: Some(Version(7)),
                table_known: false,
                table_erasable: false,
            },
            &request,
        );
        assert_eq!(decision, ErasureDecision::PendingErasure { at: Version(7) });
    }

    #[test]
    fn an_erasable_required_request_refuses_unknown_and_non_erasable_tables() {
        let request = ErasureRequest::scope(vec![2; 16], table(), Some([9; 32]), true);

        let unknown = decide_erasure(
            PendingEraseState {
                pending_erasure: None,
                table_known: false,
                table_erasable: false,
            },
            &request,
        );
        assert!(matches!(unknown, ErasureDecision::Refuse(error) if error.code == UNKNOWN_TABLE));

        let not_erasable = decide_erasure(
            PendingEraseState {
                pending_erasure: None,
                table_known: true,
                table_erasable: false,
            },
            &request,
        );
        assert!(matches!(not_erasable, ErasureDecision::Refuse(error) if error.code == NOT_ERASABLE));

        let applied = decide_erasure(
            PendingEraseState {
                pending_erasure: None,
                table_known: true,
                table_erasable: true,
            },
            &request,
        );
        assert_eq!(applied, ErasureDecision::Apply(EraseForm::Scope { table: table() }));
    }

    #[test]
    fn an_erase_without_require_erasable_applies_each_form() {
        let state = PendingEraseState {
            pending_erasure: None,
            table_known: true,
            table_erasable: false,
        };
        let entities = ErasureRequest::entities(vec![3; 16], table(), vec![EntityId::Integer(4)], None, false);
        assert_eq!(decide_erasure(state, &entities), ErasureDecision::Apply(entities.form.clone()));

        let placed = ErasureRequest::placed(
            vec![4; 16],
            table(),
            vec![PlacedEraseRow { id: EntityId::Integer(4), locality: EntityId::String("a".into()) }],
            Some([5; 32]),
            false,
        );
        assert_eq!(decide_erasure(state, &placed), ErasureDecision::Apply(placed.form.clone()));

        let iids = ErasureRequest::iids(vec![5; 16], table(), vec![Iid([1; 16])]);
        assert_eq!(decide_erasure(state, &iids), ErasureDecision::Apply(iids.form.clone()));
    }
}
