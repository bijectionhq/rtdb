use rtdb_value::error::Result;

use crate::values::TxOp;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scheduled_operation_step;

/// A pending write operation that can coalesce consecutive identical parameterized SQL statements.
pub trait ScheduledWrite: From<TxOp> + Send + Sync + 'static {
    fn operation(&self) -> &TxOp;
    fn into_operation(self) -> TxOp;
    /// Coalesces consecutive equal SQL texts of one binding while preserving positional argument order. A session does it only
    /// for statements that read no stored rows, because the names of one operation are looked up once for all its rows.
    fn append_sql(&mut self, next: Self) -> Result<Option<Self>>;
}

impl ScheduledWrite for TxOp {
    fn operation(&self) -> &TxOp { self }
    fn into_operation(self) -> TxOp { self }

    fn append_sql(&mut self, next: Self) -> Result<Option<Self>> {
        match (self, next) {
            (TxOp::Sql { sql, args: Some(target), binding }, TxOp::Sql { sql: next_sql, args: Some(args), binding: next_binding })
                if scheduled_operation_step::joins(*sql == next_sql, *binding == next_binding) =>
            {
                target.append(args)?;
                Ok(None)
            }
            (_, operation) => Ok(Some(operation)),
        }
    }
}

#[cfg(test)]
#[test]
fn coalescing_appends_matching_sql_arguments_in_order() {
    use {crate::values::SqlArguments, rtdb_budget::memory::MemoryBudget, rtdb_storage_encoding::value::Value};

    let memory = MemoryBudget::new(1 << 20);
    let args = |value| SqlArguments::from_rows(vec![vec![Value::I64(value)]], &memory).unwrap();
    let mut buffer = TxOp::sql("INSERT ?".into(), Some(args(3)));
    let next = TxOp::sql("INSERT ?".into(), Some(args(7)));
    assert!(buffer.append_sql(next).unwrap().is_none());
    let in_schema = |schema: &str| {
        let binding = crate::values::SqlBinding { search_path: vec![schema.into()], ..crate::values::SqlBinding::in_public() };
        TxOp::bound_sql("INSERT ?".into(), Some(args(9)), std::sync::Arc::new(binding))
    };
    assert!(in_schema("app").append_sql(in_schema("app")).unwrap().is_none());
    assert!(in_schema("app").append_sql(in_schema("other")).unwrap().is_some(), "one text names two tables");
    let TxOp::Sql { args: Some(args), .. } = buffer else { panic!("expected a parameterized SQL operation") };
    assert_eq!(args.row_count(), 2);
    let values = args.rows().map(|row| row.unwrap()[0].clone()).collect::<Vec<_>>();
    assert_eq!(values, [Value::I64(3), Value::I64(7)]);
}
