use rtdb_types::Result;

use rtdb_tx::TxOp;

use crate::{SqlParameters, WriteOperation};

/// A pending write that can retain a prepared submission plan until resolution.
pub trait ScheduledWrite: From<WriteOperation> + Send + Sync + 'static {
    fn operation(&self) -> &WriteOperation;
    fn into_operation(self) -> WriteOperation;
    /// Coalesces consecutive equal SQL texts while preserving positional argument order.
    fn append_sql(&mut self, next: Self) -> Result<Option<Self>>;
}

/// A pending operation and its optional in-process submission plan owner.
pub struct ScheduledOperation<P> {
    operation: WriteOperation,
    prepared: Option<P>,
}

impl<P: AsRef<str>> ScheduledOperation<P> {
    pub fn prepared_sql(prepared: P, args: Option<SqlParameters>) -> Self {
        let operation = WriteOperation::sql(prepared.as_ref().to_owned(), args);
        Self { operation, prepared: Some(prepared) }
    }
}

impl<P> ScheduledOperation<P> {
    pub(crate) fn into_parts(self) -> (TxOp, Option<P>) { (self.operation.into(), self.prepared) }
}

impl<P> From<TxOp> for ScheduledOperation<P> {
    fn from(operation: TxOp) -> Self { Self::from(WriteOperation::from(operation)) }
}

impl<P> From<WriteOperation> for ScheduledOperation<P> {
    fn from(operation: WriteOperation) -> Self { Self { operation, prepared: None } }
}

impl<P: Send + Sync + 'static> ScheduledWrite for ScheduledOperation<P> {
    fn operation(&self) -> &WriteOperation { &self.operation }
    fn into_operation(self) -> WriteOperation { self.operation }

    fn append_sql(&mut self, next: Self) -> Result<Option<Self>> {
        match (&mut self.operation.0, next.operation.0) {
            (TxOp::Sql { sql, args: Some(target) }, TxOp::Sql { sql: next_sql, args: Some(args) }) if *sql == next_sql => {
                target.append(args)?;
                if self.prepared.is_none() { self.prepared = next.prepared; }
                Ok(None)
            }
            (_, operation) => Ok(Some(Self { operation: WriteOperation(operation), prepared: next.prepared })),
        }
    }
}
