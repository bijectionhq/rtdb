//! Typed Flight SQL bulk ingest mode (`IngestMode`, Pass N §3.1, I09-15).
//!
//! Only `AppendOnExists` and `CreateOnMissing` (including default unspecified) are representable;
//! every other option combination is refused with `Kind::Unsupported` at decode.

use arrow_flight::sql::{TableDefinitionOptions, TableExistsOption, TableNotExistOption};
use rtdb_value::error::{Anomaly, Code, Kind, UnsupportedKind};
use tonic::Status;

use rtdb_native_api::flight::error::status;

pub const UNSUPPORTED_INGEST_MODE: Code = Code::new(
    "rtdb.flight-sql/unsupported-ingest-mode",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);

/// Supported Flight SQL bulk-ingest table definition mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngestMode {
    AppendOnExists,
    CreateOnMissing,
    AppendOrCreate,
}

impl IngestMode {
    /// Decodes Arrow Flight SQL `TableDefinitionOptions` into [`IngestMode`],
    /// refusing every unsupported combination with `Kind::Unsupported` (`UNIMPLEMENTED`).
    pub fn from_options(options: Option<TableDefinitionOptions>) -> Result<Self, Status> {
        let Some(options) = options else {
            return Ok(Self::AppendOrCreate);
        };
        let exists_ok = options.if_exists == TableExistsOption::Unspecified as i32
            || options.if_exists == TableExistsOption::Append as i32;
        if !exists_ok {
            let got = TableExistsOption::try_from(options.if_exists)
                .map(|option| std::borrow::Cow::Borrowed(option.as_str_name()))
                .unwrap_or_else(|_| std::borrow::Cow::Owned(options.if_exists.to_string()));
            return Err(status(Anomaly::from_code(
                UNSUPPORTED_INGEST_MODE,
                format!("Bulk ingest only supports append-on-exists (got {got})"),
            )));
        }
        let not_exist_ok = options.if_not_exist == TableNotExistOption::Unspecified as i32
            || options.if_not_exist == TableNotExistOption::Create as i32;
        if !not_exist_ok {
            let got = TableNotExistOption::try_from(options.if_not_exist)
                .map(|option| std::borrow::Cow::Borrowed(option.as_str_name()))
                .unwrap_or_else(|_| std::borrow::Cow::Owned(options.if_not_exist.to_string()));
            return Err(status(Anomaly::from_code(
                UNSUPPORTED_INGEST_MODE,
                format!("Bulk ingest only supports create-on-missing (got {got})"),
            )));
        }
        Ok(match (options.if_exists, options.if_not_exist) {
            (e, n) if e == TableExistsOption::Append as i32 && n == TableNotExistOption::Unspecified as i32 => {
                Self::AppendOnExists
            }
            (e, n) if e == TableExistsOption::Unspecified as i32 && n == TableNotExistOption::Create as i32 => {
                Self::CreateOnMissing
            }
            _ => Self::AppendOrCreate,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admits_supported_modes_and_refuses_others_with_unsupported() {
        assert_eq!(IngestMode::from_options(None).unwrap(), IngestMode::AppendOrCreate);
        assert_eq!(
            IngestMode::from_options(Some(TableDefinitionOptions {
                if_exists: TableExistsOption::Append as i32,
                if_not_exist: TableNotExistOption::Create as i32,
            }))
            .unwrap(),
            IngestMode::AppendOrCreate
        );
        assert_eq!(
            IngestMode::from_options(Some(TableDefinitionOptions {
                if_exists: TableExistsOption::Append as i32,
                if_not_exist: TableNotExistOption::Unspecified as i32,
            }))
            .unwrap(),
            IngestMode::AppendOnExists
        );
        assert_eq!(
            IngestMode::from_options(Some(TableDefinitionOptions {
                if_exists: TableExistsOption::Unspecified as i32,
                if_not_exist: TableNotExistOption::Create as i32,
            }))
            .unwrap(),
            IngestMode::CreateOnMissing
        );

        let replace_err = IngestMode::from_options(Some(TableDefinitionOptions {
            if_exists: TableExistsOption::Replace as i32,
            if_not_exist: TableNotExistOption::Create as i32,
        }))
        .unwrap_err();
        assert_eq!(replace_err.code(), tonic::Code::Unimplemented);

        let fail_err = IngestMode::from_options(Some(TableDefinitionOptions {
            if_exists: TableExistsOption::Append as i32,
            if_not_exist: TableNotExistOption::Fail as i32,
        }))
        .unwrap_err();
        assert_eq!(fail_err.code(), tonic::Code::Unimplemented);
    }
}
