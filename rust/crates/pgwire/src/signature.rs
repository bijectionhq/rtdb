//! PostgreSQL prepared-statement result signature (`PgSignature`).
//!
//! Enforces PostgreSQL result-type stability at execute time in `rtdb-pgwire`,
//! allowing `rtdb-session` to return logical `Schema`s without knowing `PgType`.

use arrow_schema::Schema;
use rtdb_value::pg_type::PgType;
use rtdb_value::error::{Anomaly, Code, ConflictKind, Kind, Result};
use serde::{Deserialize, Serialize};

pub const PREPARED_QUERY_OUT_OF_DATE: Code = Code::new(
    "rtdb.pgwire/prepared-query-out-of-date",
    Kind::Conflict(ConflictKind::PreparedQueryOutOfDate),
);

/// Declared parameter OIDs and resolved PostgreSQL result column types of a prepared statement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgSignature {
    pub declared_oids: Vec<i32>,
    pub result_types: Vec<PgType>,
}

impl PgSignature {
    pub fn new(declared_oids: Vec<i32>, result_types: Vec<PgType>) -> Self {
        Self { declared_oids, result_types }
    }

    /// Derives a [`PgSignature`] from declared parameter OIDs and a resolved Arrow [`Schema`].
    pub fn from_schema(declared_oids: Vec<i32>, schema: &Schema) -> Result<Self> {
        let result_types = schema_pg_types(schema)?;
        Ok(Self { declared_oids, result_types })
    }

    /// Checks that an execution's resolved Arrow [`Schema`] matches the prepared PostgreSQL types.
    pub fn admits(&self, schema: &Schema) -> Result<()> {
        let current = schema_pg_types(schema)?;
        self.admits_types(&current)
    }

    /// Checks that an execution's resolved [`PgType`] slice matches the prepared signature.
    pub fn admits_types(&self, current: &[PgType]) -> Result<()> {
        if self.result_types.as_slice() != current {
            return Err(Anomaly::from_code(
                PREPARED_QUERY_OUT_OF_DATE,
                "Prepared query result types have changed since preparation",
            ));
        }
        Ok(())
    }

    /// Checks that an execution's logical result schema matches the prepared PostgreSQL types.
    pub fn admits_logical(expected: &[PgType], actual: &rtdb_session::Schema) -> Result<()> {
        if expected.len() != actual.len() {
            return Err(Anomaly::from_code(
                PREPARED_QUERY_OUT_OF_DATE,
                "Prepared query result types have changed since preparation",
            ));
        }
        for (prepared, field) in expected.iter().zip(actual.fields()) {
            if !prepared.accepts_result(&field.data_type)? {
                return Err(Anomaly::from_code(
                    PREPARED_QUERY_OUT_OF_DATE,
                    "Prepared query result types have changed since preparation",
                ));
            }
        }
        Ok(())
    }
}

fn schema_pg_types(schema: &Schema) -> Result<Vec<PgType>> {
    schema
        .fields()
        .iter()
        .map(|field| {
            let logical = rtdb_columnar::from_field(field)?;
            PgType::from_logical(&logical)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};

    #[test]
    fn admits_matching_schema_and_refuses_changed_result_types_with_prepared_query_out_of_date() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let signature = PgSignature::from_schema(vec![20], &schema).unwrap();
        assert_eq!(signature.result_types, vec![PgType::Int8, PgType::Text]);
        assert!(signature.admits(&schema).is_ok());

        let changed = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let err = signature.admits(&changed).unwrap_err();
        assert_eq!(err.kind, Kind::Conflict(ConflictKind::PreparedQueryOutOfDate));
        assert_eq!(crate::sqlstate::sqlstate(&err.kind).as_str(), "0A000");

        let narrower = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let err = signature.admits(&narrower).unwrap_err();
        assert_eq!(err.kind, Kind::Conflict(ConflictKind::PreparedQueryOutOfDate));
    }

    #[test]
    fn a_null_result_type_admits_only_a_null_runtime_column() {
        let schema = |data_type| {
            let arrow = Field::new("m", data_type, true);
            let logical = rtdb_columnar::from_field(&arrow).unwrap();
            serde_json::from_value::<rtdb_session::Schema>(serde_json::json!([{
                "id": 0,
                "name": "m",
                "qualifier": null,
                "data_type": logical
            }])).unwrap()
        };
        let null = schema(DataType::Null);
        assert!(PgSignature::admits_logical(&[PgType::Null], &null).is_ok());
        let boolean = schema(DataType::Boolean);
        let err = PgSignature::admits_logical(&[PgType::Null], &boolean).unwrap_err();
        assert_eq!(err.code, PREPARED_QUERY_OUT_OF_DATE);
        assert_eq!(crate::sqlstate::sqlstate(&err.kind).as_str(), "0A000");
    }
}
