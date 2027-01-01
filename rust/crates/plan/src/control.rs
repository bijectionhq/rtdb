#[path = "control_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;
use control_step as step;
pub(crate) use control_step::parameter_bound;

use rtdb_schema_vocab::control_modes::{AccessMode, CommitMode, DiscardTarget};

use crate::{Expr, Identifier};
use serde::{Deserialize, Serialize};
use rtdb_value::error::Result;
use rtdb_schema_vocab::copy_format::CopyFormat;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ControlValue<E = Expr> {
    Default,
    Expression(E),
    /// A CLOCK_TIME timestamp literal resolved in the transaction's effective timezone before Arrow admission.
    TimestampLiteral(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReadOnlyOptions<E = Expr> {
    pub snapshot_token: Option<ControlValue<E>>,
    pub snapshot_time: Option<ControlValue<E>>,
    pub clock_time: Option<ControlValue<E>>,
    pub await_token: Option<ControlValue<E>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReadWriteOptions<E = Expr> {
    pub system_time: Option<ControlValue<E>>,
    pub metadata: Option<ControlValue<E>>,
    pub asynchronous: Option<ControlValue<E>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ControlAccessOptions<E = Expr> { ReadOnly(ReadOnlyOptions<E>), ReadWrite(ReadWriteOptions<E>) }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TransactionOptions<E = Expr> {
    pub access: Option<ControlAccessOptions<E>>,
    pub timezone: Option<ControlValue<E>>,
}

impl<E> Default for ReadOnlyOptions<E> {
    fn default() -> Self {
        Self { snapshot_token: None, snapshot_time: None, clock_time: None, await_token: None }
    }
}

impl<E> Default for ReadWriteOptions<E> {
    fn default() -> Self { Self { system_time: None, metadata: None, asynchronous: None } }
}

impl<E> Default for TransactionOptions<E> {
    fn default() -> Self { Self { access: None, timezone: None } }
}

/// What `RESET` returns to its value of when the session opened.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResetTarget { All, Setting(String) }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ControlStatement<E = Expr> {
    Begin(TransactionOptions<E>),
    SetTransaction(TransactionOptions<E>),
    Commit(Option<CommitMode>),
    Rollback,
    CloseAll,
    UnlistenAll,
    SetSessionCharacteristics(Option<AccessMode>),
    SetTimeZone(E),
    SetClockTime(ControlValue<E>),
    SetAwaitToken(E),
    SetParameter { name: String, value: E },
    Reset(ResetTarget),
    Discard(DiscardTarget),
    Show { name: String },
    ShowTransactionIsolationLevel,
    Prepare { name: String, source: String },
    Execute { name: String, arguments: Vec<E> },
    CopyIn { table: Vec<Identifier>, format: Option<CopyFormat> },
    CopyOut { query: String },
    ShowSessionParameter { name: String },
}

impl<E> ControlStatement<E> {
    /// Converts control operands in resolution order, including the clock value's separate timestamp representation.
    pub fn try_map_expressions<T>(
        self, mut map: impl FnMut(E) -> Result<T>, map_clock: impl FnOnce(E) -> Result<ControlValue<T>>,
    ) -> Result<ControlStatement<T>> {
        Ok(match self {
            Self::Begin(options) => ControlStatement::Begin(options.try_map_expressions(&mut map, map_clock)?),
            Self::SetTransaction(options) => ControlStatement::SetTransaction(options.try_map_expressions(&mut map, map_clock)?),
            Self::SetTimeZone(value) => ControlStatement::SetTimeZone(map(value)?),
            Self::SetClockTime(value) => ControlStatement::SetClockTime(
                map_control_value(value, map_clock)?,
            ),
            other => return other.map_arguments(map),
        })
    }

    fn map_arguments<T>(self, mut map: impl FnMut(E) -> Result<T>) -> Result<ControlStatement<T>> {
        Ok(match self {
            Self::SetAwaitToken(value) => ControlStatement::SetAwaitToken(map(value)?),
            Self::SetParameter { name, value } => ControlStatement::SetParameter { name, value: map(value)? },
            Self::Execute { name, arguments } => ControlStatement::Execute { name, arguments: arguments.into_iter().map(map).collect::<Result<_>>()? },
            other => other.map_session(),
        })
    }

    fn map_session<T>(self) -> ControlStatement<T> {
        match self {
            Self::Commit(mode) => ControlStatement::Commit(mode),
            Self::Rollback => ControlStatement::Rollback,
            Self::CloseAll => ControlStatement::CloseAll,
            Self::UnlistenAll => ControlStatement::UnlistenAll,
            other => other.map_settings(),
        }
    }

    fn map_settings<T>(self) -> ControlStatement<T> {
        match self {
            Self::SetSessionCharacteristics(access) => ControlStatement::SetSessionCharacteristics(access),
            Self::Reset(target) => ControlStatement::Reset(target),
            Self::Discard(target) => ControlStatement::Discard(target),
            other => other.map_command(),
        }
    }

    fn map_command<T>(self) -> ControlStatement<T> {
        match self {
            Self::Show { name } => ControlStatement::Show { name },
            Self::ShowTransactionIsolationLevel => ControlStatement::ShowTransactionIsolationLevel,
            Self::Prepare { name, source } => ControlStatement::Prepare { name, source },
            other => other.map_transfer(),
        }
    }

    fn map_transfer<T>(self) -> ControlStatement<T> {
        match self {
            Self::CopyIn { table, format } => ControlStatement::CopyIn { table, format },
            Self::CopyOut { query } => ControlStatement::CopyOut { query },
            Self::ShowSessionParameter { name } => ControlStatement::ShowSessionParameter { name },
            Self::Begin(_) | Self::SetTransaction(_) | Self::SetTimeZone(_) | Self::SetClockTime(_)
            | Self::SetAwaitToken(_) | Self::SetParameter { .. } | Self::Execute { .. }
            | Self::Commit(_) | Self::Rollback | Self::CloseAll | Self::UnlistenAll
            | Self::SetSessionCharacteristics(_) | Self::Reset(_) | Self::Discard(_)
            | Self::Show { .. } | Self::ShowTransactionIsolationLevel | Self::Prepare { .. } =>
                unreachable!("expression, session and command variants were handled before transfer"),
        }
    }

    pub fn is_show(&self) -> bool {
        step::show_statement(
            matches!(self, Self::Show { .. }),
            matches!(self, Self::ShowTransactionIsolationLevel),
            matches!(self, Self::ShowSessionParameter { .. }),
        )
    }
}

impl<E> TransactionOptions<E> {
    fn try_map_expressions<T>(
        self, mut bind: impl FnMut(E) -> Result<T>, bind_clock: impl FnOnce(E) -> Result<ControlValue<T>>,
    ) -> Result<TransactionOptions<T>> {
        let mut map = |value: Option<ControlValue<E>>| value
            .map(|value| map_control_value(value, |expression| bind(expression).map(ControlValue::Expression))).transpose();
        let timezone = map(self.timezone)?;
        let access = match self.access {
            Some(ControlAccessOptions::ReadOnly(options)) => Some(ControlAccessOptions::ReadOnly(ReadOnlyOptions {
                snapshot_token: map(options.snapshot_token)?,
                snapshot_time: map(options.snapshot_time)?,
                clock_time: options.clock_time.map(|value| map_control_value(value, bind_clock)).transpose()?,
                await_token: map(options.await_token)?,
            })),
            Some(ControlAccessOptions::ReadWrite(options)) => Some(ControlAccessOptions::ReadWrite(ReadWriteOptions {
                system_time: map(options.system_time)?,
                metadata: map(options.metadata)?,
                asynchronous: map(options.asynchronous)?,
            })),
            None => None,
        };
        Ok(TransactionOptions { timezone, access })
    }
}

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value matches ControlValue::Expression(expr) ==> call_requires(map, (expr,)),
    ensures
    value is Default ==> out == Ok(ControlValue::Default),
    value matches ControlValue::TimestampLiteral(text) ==> out == Ok(ControlValue::TimestampLiteral(text)),
    value matches ControlValue::Expression(expr) ==> call_ensures(map, (expr,), out),
))]
fn map_control_value<E, T, Error, F: FnOnce(E) -> core::result::Result<ControlValue<T>, Error>>(
    value: ControlValue<E>, map: F,
) -> core::result::Result<ControlValue<T>, Error> {
    match value {
        ControlValue::Default => Ok(ControlValue::Default),
        ControlValue::TimestampLiteral(text) => Ok(ControlValue::TimestampLiteral(text)),
        ControlValue::Expression(expression) => map(expression),
    }
}

impl ControlStatement {
    pub fn parameter_count(&self) -> usize {
        self.expressions().into_iter().map(Expr::parameter_count).fold(0, step::parameter_bound)
    }
    pub fn expressions(&self) -> Vec<&Expr> {
        match self {
            Self::Begin(options) | Self::SetTransaction(options) => options.expressions(),
            Self::SetTimeZone(expr) | Self::SetAwaitToken(expr) | Self::SetParameter { value: expr, .. } => step::single(expr),
            Self::SetClockTime(value) => step::append(Vec::new(), expression(Some(value))),
            Self::Execute { arguments, .. } => arguments.iter().collect(),
            _ => Vec::new(),
        }
    }
    pub fn requires_read_transaction(&self) -> bool {
        let setting = match self {
            Self::Show { name } => step::transaction_setting(name == "snapshot_token", name == "clock_time", name == "timezone"),
            _ => false,
        };
        step::needs_read(matches!(self, Self::ShowTransactionIsolationLevel), setting)
    }
}

fn expression(value: Option<&ControlValue>) -> Option<&Expr> {
    match value {
        Some(ControlValue::Expression(expr)) => Some(expr),
        Some(ControlValue::Default | ControlValue::TimestampLiteral(_)) | None => None,
    }
}

impl TransactionOptions {
    pub fn expressions(&self) -> Vec<&Expr> {
        let values = step::append(Vec::new(), expression(self.timezone.as_ref()));
        match &self.access {
            Some(ControlAccessOptions::ReadOnly(options)) => step::read_operands(
                values, expression(options.snapshot_token.as_ref()), expression(options.snapshot_time.as_ref()),
                expression(options.clock_time.as_ref()), expression(options.await_token.as_ref()),
            ),
            Some(ControlAccessOptions::ReadWrite(options)) => step::write_operands(
                values, expression(options.system_time.as_ref()), expression(options.metadata.as_ref()),
                expression(options.asynchronous.as_ref()),
            ),
            None => values,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_operands_keep_resolution_order_and_skip_literals() {
        let options = TransactionOptions {
            timezone: Some(ControlValue::Expression(1)),
            access: Some(ControlAccessOptions::ReadOnly(ReadOnlyOptions {
                snapshot_token: Some(ControlValue::Expression(2)),
                snapshot_time: Some(ControlValue::Default),
                clock_time: Some(ControlValue::TimestampLiteral("now".into())),
                await_token: Some(ControlValue::Expression(3)),
            })),
        };
        let mut visited = Vec::new();
        let mapped = ControlStatement::Begin(options).try_map_expressions(
            |value| { visited.push(value); Ok(value) },
            |value| Ok(ControlValue::Expression(value)),
        ).unwrap();
        assert_eq!(visited, [1, 2, 3]);
        assert!(matches!(mapped, ControlStatement::Begin(_)));
        assert_eq!(step::read_operands(vec![1], Some(2), None, None, Some(3)), [1, 2, 3]);
        assert_eq!(step::write_operands(vec![1], None, Some(2), Some(3)), [1, 2, 3]);
    }
}
