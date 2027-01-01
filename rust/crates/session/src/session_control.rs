use rtdb_plan::{Binder, ControlStatement, Schema};
use rtdb_schema_vocab::control_modes::DiscardTarget;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType, TimeUnit};
use rtdb_value::error::Result;

use columns_step::{Columns, ShownName, columns_of};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod columns_step;

/// A control's connection effects and wire-visible result, without its expressions.
#[derive(Clone, Copy)]
pub struct SessionControl<'a>(pub(crate) &'a ControlStatement);

#[derive(Clone, Copy)]
pub enum ControlKind<'a> {
    Begin,
    SetTransaction,
    SetSessionCharacteristics,
    Commit,
    Rollback,
    CloseAll,
    SetTimeZone,
    SetClockTime,
    SetAwaitToken,
    SetParameter,
    Reset,
    DiscardAll,
    Show(&'a str),
    ShowTransactionIsolationLevel,
    ShowSessionParameter,
    Execute(&'a str),
    CopyIn,
    CopyOut { query: &'a str },
    Other,
}

impl<'a> SessionControl<'a> {
    pub fn kind(self) -> ControlKind<'a> {
        match self.0 {
            ControlStatement::Begin(_) => ControlKind::Begin,
            ControlStatement::SetTransaction(_) => ControlKind::SetTransaction,
            ControlStatement::SetSessionCharacteristics(_) => ControlKind::SetSessionCharacteristics,
            other => control_kind_end_or_session(other),
        }
    }

    pub fn is_show(self) -> bool {
        self.0.is_show()
    }

    pub fn requires_read_transaction(self) -> bool {
        self.0.requires_read_transaction()
    }

    pub fn parameter_count(self) -> usize {
        self.0.parameter_count()
    }

    pub fn schema(self) -> Result<Option<Schema>> {
        control_schema(self.0)
    }
}

fn control_kind_end_or_session(statement: &ControlStatement) -> ControlKind<'_> {
    match statement {
        ControlStatement::Commit(_) => ControlKind::Commit,
        ControlStatement::Rollback => ControlKind::Rollback,
        ControlStatement::CloseAll => ControlKind::CloseAll,
        other => control_kind_session_or_query(other),
    }
}

fn control_kind_session_or_query(statement: &ControlStatement) -> ControlKind<'_> {
    match statement {
        ControlStatement::SetTimeZone(_) => ControlKind::SetTimeZone,
        ControlStatement::SetClockTime(_) => ControlKind::SetClockTime,
        ControlStatement::SetAwaitToken(_) => ControlKind::SetAwaitToken,
        ControlStatement::SetParameter { .. } => ControlKind::SetParameter,
        other => control_kind_reset_or_show(other),
    }
}

fn control_kind_reset_or_show(statement: &ControlStatement) -> ControlKind<'_> {
    match statement {
        ControlStatement::Reset(_) => ControlKind::Reset,
        ControlStatement::Discard(DiscardTarget::All) => ControlKind::DiscardAll,
        ControlStatement::Show { name } => ControlKind::Show(name),
        ControlStatement::ShowTransactionIsolationLevel => ControlKind::ShowTransactionIsolationLevel,
        other => control_kind_show_or_protocol(other),
    }
}

fn control_kind_show_or_protocol(statement: &ControlStatement) -> ControlKind<'_> {
    match statement {
        ControlStatement::ShowSessionParameter { .. } => ControlKind::ShowSessionParameter,
        ControlStatement::Execute { name, .. } => ControlKind::Execute(name),
        ControlStatement::CopyIn { .. } => ControlKind::CopyIn,
        ControlStatement::CopyOut { query } => ControlKind::CopyOut { query },
        _ => ControlKind::Other,
    }
}

pub fn control_schema(statement: &ControlStatement) -> Result<Option<Schema>> {
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let fields = match statement {
        ControlStatement::ShowTransactionIsolationLevel => vec![("transaction_isolation", text)],
        ControlStatement::ShowSessionParameter { name } => vec![(name.as_str(), text.maybe())],
        ControlStatement::Show { name } => show_control_schema_fields(name.as_str(), text),
        _ => return Ok(None),
    };
    let mut binder = Binder::default();
    Schema::new(fields.into_iter().map(|(name, ty)| binder.field(name, None, ty)).collect::<Result<Vec<_>>>()?).map(Some)
}

fn show_control_schema_fields(name: &str, text: LogicalType) -> Vec<(&str, LogicalType)> {
    let columns = columns_of(shown_name(name));
    match columns {
        Columns::Submitted => submitted_fields(text),
        Columns::Completed => completed_fields(text),
        Columns::Instant | Columns::Text | Columns::MaybeText | Columns::MaybeFlag => vec![(name, column_type(columns, text))],
    }
}

fn column_type(columns: Columns, text: LogicalType) -> LogicalType {
    match columns {
        Columns::Instant => instant(),
        Columns::Text => text,
        Columns::MaybeFlag => LogicalType::Scalar(ScalarType::Bool).maybe(),
        Columns::MaybeText | Columns::Submitted | Columns::Completed => text.maybe(),
    }
}

fn instant() -> LogicalType {
    LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) })
}

fn submitted_fields(text: LogicalType) -> Vec<(&'static str, LogicalType)> {
    let integer = LogicalType::Scalar(ScalarType::I64).maybe();
    vec![("tx_id", integer), ("system_time", instant().maybe()), ("committed", LogicalType::Scalar(ScalarType::Bool).maybe()), ("error", text.clone().maybe()), ("await_token", text.maybe())]
}

fn completed_fields(text: LogicalType) -> Vec<(&'static str, LogicalType)> {
    let integer = LogicalType::Scalar(ScalarType::I64).maybe();
    vec![("db_name", text), ("part", LogicalType::Scalar(ScalarType::I32)), ("tx_id", integer), ("system_time", instant().maybe())]
}

/// The names whose SHOW has columns of its own. Every other name is that of a setting.
const SHOWN_NAMES: [(&str, ShownName); 7] = [
    ("clock_time", ShownName::ClockTime),
    ("snapshot_token", ShownName::SnapshotToken),
    ("timezone", ShownName::TimeZone),
    ("rtdb_bounded_retry", ShownName::BoundedRetry),
    ("standard_conforming_strings", ShownName::StandardStrings),
    ("latest_submitted_tx", ShownName::LatestSubmitted),
    ("latest_completed_txs", ShownName::LatestCompleted),
];

fn shown_name(name: &str) -> ShownName {
    SHOWN_NAMES.iter().find(|(known, _)| *known == name).map_or(ShownName::Setting, |(_, shown)| *shown)
}
