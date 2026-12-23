use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::SchemaRef;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::documents::ArrowDocuments;
use rtdb_tx::values::{ArrowArgumentTypes, SqlArguments, TxOp};
use rtdb_value::{logical::LogicalType, error::Result, ordered::StructFields, id::TableRef, value::Value};

/// The admitted Arrow arguments of a prepared SQL statement.
#[derive(Clone)]
pub struct BoundSqlArguments(SqlArguments);

impl BoundSqlArguments {
    pub fn from_canonical_row(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        SqlArguments::from_canonical_arrow_row(batch, memory).map(Self)
    }

    #[allow(clippy::expect_used, reason = "`from_canonical_row` alone makes this type, and it binds one Arrow page.")]
    pub fn page(&self) -> &FundedBatch {
        self.0.single_arrow_page().expect("a bound portal owns one argument page")
    }

    pub fn types(&self) -> &[LogicalType] {
        self.0.types()
    }

    pub fn execution_types(&self) -> impl Iterator<Item = LogicalType> + '_ {
        self.0.execution_types()
    }

    pub(crate) fn into_arguments(self) -> SqlArguments {
        self.0
    }
}

/// A readable Arrow schema admitted against the original columns before a protocol takes ownership of the page.
pub struct ReadableSqlArgumentSchema(ArrowArgumentTypes);

impl ReadableSqlArgumentSchema {
    pub fn admit(schema: SchemaRef, columns: &[ArrayRef], memory: &Arc<MemoryBudget>) -> Result<Self> {
        ArrowArgumentTypes::for_readable_columns(schema, columns, memory).map(Self)
    }

    pub fn bind(self, batch: FundedBatch) -> Result<UploadedSqlArguments> {
        SqlArguments::from_admitted_arrow_with_canonical_source(batch, self.0).map(UploadedSqlArguments)
    }
}

/// Positional arguments admitted from a protocol upload, retaining every Arrow page through submission.
#[derive(Clone, Debug)]
pub struct UploadedSqlArguments(SqlArguments);

impl UploadedSqlArguments {
    pub fn from_arrow(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        SqlArguments::from_arrow(batch, memory).map(Self)
    }

    pub fn types(&self) -> &[LogicalType] {
        self.0.types()
    }

    pub fn row_count(&self) -> usize {
        self.0.row_count()
    }

    pub fn single_page(&self) -> Option<&FundedBatch> {
        self.0.single_arrow_page()
    }

    pub fn single_row(&self) -> Option<BoundSqlArguments> {
        let page = self.single_page()?;
        (page.as_record_batch().num_rows() == 1).then(|| BoundSqlArguments(self.0.clone()))
    }

    pub fn append(&mut self, next: Self) -> Result<()> {
        self.0.append(next.0)
    }

    pub(crate) fn arguments(&self) -> &SqlArguments {
        &self.0
    }

    pub(crate) fn into_arguments(self) -> SqlArguments {
        self.0
    }
}

/// A funded batch of documents admitted for a write.
pub struct IngestDocuments(ArrowDocuments);

impl IngestDocuments {
    pub fn from_arrow(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        ArrowDocuments::from_ingest_batch(batch, memory).map(Self)
    }

    pub fn from_flight(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        match ArrowDocuments::from_batch(batch, memory)? {
            Some(documents) => Ok(Self(documents)),
            None => Self::from_arrow(batch, memory),
        }
    }

    pub fn from_payload(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        ArrowDocuments::from_owned_payload(batch, memory).map(|documents| documents.map(Self))
    }

    pub fn coalesce(pages: Vec<Self>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        ArrowDocuments::coalesce_pages(pages.into_iter().map(|page| page.0).collect(), memory).map(Self)
    }

    pub fn row_count(&self) -> usize {
        self.0.row_count()
    }
}

/// A document write prepared by the session for submission.
pub struct PutDocuments(TxOp);

impl PutDocuments {
    pub fn arrow(table: TableRef, documents: IngestDocuments) -> Self {
        Self(TxOp::put_arrow(table, documents.0))
    }

    pub fn rows(table: TableRef, rows: Vec<StructFields<Value>>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        TxOp::put_rows(table, rows, memory).map(Self)
    }
}

impl From<PutDocuments> for TxOp {
    fn from(write: PutDocuments) -> Self {
        write.0
    }
}

#[cfg(test)]
#[test]
fn uploaded_sql_arguments_keep_the_first_page_and_count_every_row() {
    use arrow_array::{Int64Array, RecordBatch};

    let memory = MemoryBudget::new(1 << 20);
    let bind = |value| {
        let batch = RecordBatch::try_from_iter([("argument", Arc::new(Int64Array::from(vec![value])) as arrow_array::ArrayRef)]).unwrap();
        UploadedSqlArguments::from_arrow(FundedBatch::admit_raw(batch, &memory).unwrap(), &memory).unwrap()
    };
    let mut arguments = bind(3);
    arguments.append(bind(7)).unwrap();
    assert_eq!(arguments.arguments().row_count(), 2);
    let first = arguments.arguments().first_arrow_page().unwrap().as_record_batch();
    assert_eq!(first.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3);
}
