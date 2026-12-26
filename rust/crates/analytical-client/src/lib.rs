#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

//! A single exact-cut PrimaryRows query, its continuation and its admitted answer.
//!
//! The caller carries the request and its required names together on each Data.Read call.
//! It owns authentication, the transport, budget, retry and delivery, including a final successful gRPC status.
//! This reader trusts the authenticated server. It neither requests nor verifies a signed cut or audit proof.

use bytes::Bytes;

mod data {
    pub mod v1 {
        include!("../../wire/data.rs");
    }
}

mod admission;
#[path = "../../wire/limit.rs"]
mod limit;
mod request;
mod request_step;
mod refusal;
#[cfg(test)]
mod tests;

pub use data::v1::CompareOp as TypedCompareOp;
pub use refusal::{ReadError, ReadStatus, ERROR_HEADER};
pub const ANOMALY_ERASED_SINCE_BASIS: &str = {
    let code = rtdb_value::error::ERASED_SINCE_BASIS;
    let name = code.name;
    std::mem::forget(code);
    name
};
pub use rtdb_value::MAX_ANSWER_ROWS as MAX_PRIMARY_ROWS_PAGE_LIMIT;
pub use rtdb_wire::{requirement::{DATA_READ_PATH, REQUIRE_HEADER}, told::cut::Named as TypedCut};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedTable {
    pub schema: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypedColumn {
    Id,
    Units,
    ValidFrom,
    ValidTo,
    Expires,
    Field(String),
}

/// Scalar `rtdb.data.v1.TypedValue` arms used in filters and `PrimaryRows` keysets.
#[derive(Clone, Debug)]
pub enum TypedValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Utf8(String),
    Binary(Vec<u8>),
    TimestampMicros(i64),
    Id(Vec<u8>),
}

impl TypedValue {
    fn scalar(&self) -> request_step::Scalar<'_> {
        use request_step::{CursorTerm, Scalar, write_term};
        match self {
            Self::Null => Scalar::Null,
            Self::Bool(value) => Scalar::Bool(*value),
            Self::Int64(value) => Scalar::Int64(*value),
            Self::Float64(value) => Scalar::Float64(value.to_bits()),
            Self::Utf8(text) => Scalar::Utf8(text),
            Self::Binary(bytes) => write_term(CursorTerm::Key(bytes)),
            Self::TimestampMicros(time) => write_term(CursorTerm::Start(*time)),
            Self::Id(bytes) => Scalar::Id(bytes),
        }
    }
}

impl PartialEq for TypedValue {
    fn eq(&self, other: &Self) -> bool {
        request_step::same_scalar(self.scalar(), other.scalar())
    }
}

impl Eq for TypedValue {}

/// `rtdb.data.v1.Keyset` carried in `Query.PrimaryRows.after` and `Answer.Rows.resume`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TypedKeyset {
    pub values: Vec<TypedValue>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypedFilter {
    Compare {
        column: TypedColumn,
        op: TypedCompareOp,
        value: TypedValue,
    },
    In {
        column: TypedColumn,
        values: Vec<TypedValue>,
    },
    IsNull(TypedColumn),
    And(Vec<TypedFilter>),
    Or(Vec<TypedFilter>),
    Not(Box<TypedFilter>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypedValidSelect {
    All,
    AtMicros(i64),
    Overlaps {
        from_micros: i64,
        to_micros: Option<i64>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypedProjection {
    All,
    Columns(Vec<String>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedPredicate {
    pub table: TypedTable,
    pub places: Vec<Vec<u8>>,
    pub valid: TypedValidSelect,
    pub filter: Option<TypedFilter>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedPrimaryRows {
    pub project: TypedProjection,
    pub limit: u32,
    pub after: Option<TypedKeyset>,
    pub include_system_from: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedReadRequest {
    pub database: String,
    pub database_id: [u8; 16],
    pub at: u64,
    pub predicate: TypedPredicate,
    pub primary_rows: TypedPrimaryRows,
    pub max_page_bytes: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TypedRowsAnswer {
    pub arrow_ipc: Bytes,
    pub resume: Option<TypedKeyset>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedReadPage {
    pub cut: TypedCut,
    pub answer: TypedRowsAnswer,
    pub complete: bool,
    /// The newest custody version that RTDB observed. `None` is its word that
    /// it looked up to the page's cut and observed none. A page that does not
    /// say is refused.
    pub edep_evidence: Option<u64>,
}
