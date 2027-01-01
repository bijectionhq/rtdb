//! Typed Flight SQL bulk ingest mode (`IngestMode`, Pass N §3.1, I09-15).
//!
//! Only `AppendOnExists` and `CreateOnMissing` (including default unspecified) are representable;
//! every other option combination is refused with `Kind::Unsupported` at decode.

use std::borrow::Cow;

use arrow_flight::sql::{TableDefinitionOptions, TableExistsOption, TableNotExistOption};
use rtdb_value::error::{Anomaly, Code, Kind, UnsupportedKind};
use tonic::Status;

use crate::flight_step::{self, IngestDecision};
use rtdb_wire::grpc::anomaly as status;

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
        match flight_step::decode_ingest_mode(options.if_exists, options.if_not_exist) {
            Some(IngestDecision::AppendOnExists) => Ok(Self::AppendOnExists),
            Some(IngestDecision::CreateOnMissing) => Ok(Self::CreateOnMissing),
            Some(IngestDecision::AppendOrCreate) => Ok(Self::AppendOrCreate),
            None => Err(unsupported_ingest_error(options)),
        }
    }
}

fn unsupported_ingest_error(options: TableDefinitionOptions) -> Status {
    let message = if flight_step::exists_option_supported(options.if_exists) {
        let got = option_text(TableNotExistOption::try_from(options.if_not_exist), TableNotExistOption::as_str_name, options.if_not_exist);
        format!("Bulk ingest only supports create-on-missing (got {got})")
    } else {
        let got = option_text(TableExistsOption::try_from(options.if_exists), TableExistsOption::as_str_name, options.if_exists);
        format!("Bulk ingest only supports append-on-exists (got {got})")
    };
    status(Anomaly::from_code(UNSUPPORTED_INGEST_MODE, message))
}

/// The name of an option of the protocol, or the number that the client sent where the protocol has no such option.
fn option_text<O, E>(option: Result<O, E>, name: impl FnOnce(&O) -> &'static str, number: i32) -> Cow<'static, str> {
    match option {
        Ok(option) => Cow::Borrowed(name(&option)),
        Err(_) => Cow::Owned(number.to_string()),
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
