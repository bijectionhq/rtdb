use rtdb_types::Result;

use rtdb_tx::{SqlArguments, TxOp};

/// A pending write that can retain a prepared submission plan until resolution.
pub trait ScheduledWrite: From<TxOp> + Send + Sync + 'static {
    fn operation(&self) -> &TxOp;
    fn into_operation(self) -> TxOp;
    /// Coalesces consecutive equal SQL texts while preserving positional argument order.
    fn append_sql(&mut self, next: Self) -> Result<Option<Self>>;
}

/// A pending operation and its optional in-process submission plan owner.
pub struct ScheduledOperation<P> {
    operation: TxOp,
    prepared: Option<P>,
}

impl<P: AsRef<str>> ScheduledOperation<P> {
    pub fn prepared_sql(prepared: P, args: Option<SqlArguments>) -> Self {
        let operation = TxOp::Sql { sql: prepared.as_ref().to_owned(), args };
        Self { operation, prepared: Some(prepared) }
    }
}

impl<P> ScheduledOperation<P> {
    pub fn into_parts(self) -> (TxOp, Option<P>) { (self.operation, self.prepared) }
}

impl<P> From<TxOp> for ScheduledOperation<P> {
    fn from(operation: TxOp) -> Self { Self { operation, prepared: None } }
}

impl<P: Send + Sync + 'static> ScheduledWrite for ScheduledOperation<P> {
    fn operation(&self) -> &TxOp { &self.operation }
    fn into_operation(self) -> TxOp { self.operation }

    fn append_sql(&mut self, next: Self) -> Result<Option<Self>> {
        match (&mut self.operation, next.operation) {
            (TxOp::Sql { sql, args: Some(target) }, TxOp::Sql { sql: next_sql, args: Some(args) }) if *sql == next_sql => {
                target.append(args)?;
                if self.prepared.is_none() { self.prepared = next.prepared; }
                Ok(None)
            }
            (_, operation) => Ok(Some(Self { operation, prepared: next.prepared })),
        }
    }
}
