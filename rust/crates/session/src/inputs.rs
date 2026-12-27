#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod input_step;

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::SchemaRef;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::documents::ArrowDocuments;
use rtdb_tx_contract::values::{ArrowArgumentTypes, SqlArguments, TxOp};
use rtdb_value::{logical::LogicalType, error::Result, ordered::StructFields, id::TableRef, value::Value};

fn validate_page(batch: &FundedBatch) -> Result<()> {
    let batch = batch.as_record_batch();
    rtdb_columnar::validate_client_columns(batch.schema_ref().fields(), batch.columns())
}

/// The admitted Arrow arguments of a prepared SQL statement.
#[derive(Clone)]
pub struct BoundSqlArguments(SqlArguments);

impl BoundSqlArguments {
    pub fn from_canonical_row(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        SqlArguments::from_canonical_arrow_row(batch, memory).map(Self)
    }

    #[allow(clippy::expect_used, reason = "Both the canonical row constructor and single_row bind exactly one Arrow page.")]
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
        let types = ArrowArgumentTypes::for_readable_columns(Arc::clone(&schema), columns, memory)?;
        rtdb_columnar::validate_client_columns(schema.fields(), columns)?;
        Ok(Self(types))
    }

    pub fn bind(self, batch: FundedBatch) -> Result<UploadedSqlArguments> {
        SqlArguments::from_admitted_arrow(batch, self.0).map(UploadedSqlArguments)
    }
}

/// Positional arguments admitted from a protocol upload, retaining every Arrow page through submission.
#[derive(Clone, Debug)]
pub struct UploadedSqlArguments(SqlArguments);

impl UploadedSqlArguments {
    pub fn from_arrow(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        validate_page(&batch)?;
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
        let rows = self.single_page().map(|page| page.as_record_batch().num_rows());
        input_step::bind_one(rows, &self.0).cloned().map(BoundSqlArguments)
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
        validate_page(batch)?;
        ArrowDocuments::from_ingest_batch(batch, memory).map(Self)
    }

    pub fn from_flight(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        validate_page(batch)?;
        match input_step::flight_page(ArrowDocuments::from_batch(batch, memory)) {
            Some(decoded) => decoded.map(Self),
            None => Self::from_arrow(batch, memory),
        }
    }

    pub fn from_payload(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        validate_page(batch)?;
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
fn exactly_one_arrow_page_of_one_row_binds_a_portal() {
    use arrow_array::{Int64Array, RecordBatch};

    let memory = MemoryBudget::new(1 << 20);
    let upload = |values: Vec<i64>| {
        let batch = RecordBatch::try_from_iter([("argument", Arc::new(Int64Array::from(values)) as ArrayRef)]).unwrap();
        UploadedSqlArguments::from_arrow(FundedBatch::admit_raw(batch, &memory).unwrap(), &memory).unwrap()
    };
    assert!(upload(vec![]).single_row().is_none());
    assert!(upload(vec![2, 3]).single_row().is_none());
    let mut one = upload(vec![7]);
    let bound = one.single_row().unwrap();
    one.append(upload(vec![])).unwrap();
    assert_eq!(one.row_count(), 1);
    assert!(one.single_row().is_none());
    assert_eq!(bound.page().as_record_batch().num_rows(), 1);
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

#[cfg(test)]
#[test]
fn an_arrow_decimal_with_more_digits_than_its_type_is_refused_at_each_entry() {
    use arrow_array::{Decimal128Array, Int64Array, RecordBatch, StructArray};

    let memory = MemoryBudget::new(1 << 20);
    let page = |coefficients: Vec<Option<i128>>, nested: bool| {
        let ids = Arc::new(Int64Array::from_iter_values(0..coefficients.len() as i64)) as ArrayRef;
        let mut price = Arc::new(Decimal128Array::from(coefficients).with_precision_and_scale(4, 2).unwrap()) as ArrayRef;
        if nested {
            let field = Arc::new(arrow_schema::Field::new("price", price.data_type().clone(), true));
            price = Arc::new(StructArray::from(vec![(field, price)]));
        }
        FundedBatch::admit_raw(RecordBatch::try_from_iter([("_id", ids), ("price", price)]).unwrap(), &memory).unwrap()
    };
    let refusals = |batch: &FundedBatch| {
        let record = batch.as_record_batch();
        [
            UploadedSqlArguments::from_arrow(batch.clone(), &memory).err(),
            ReadableSqlArgumentSchema::admit(record.schema(), record.columns(), &memory).err(),
            IngestDocuments::from_arrow(batch, &memory).err(),
            IngestDocuments::from_flight(batch, &memory).err(),
            IngestDocuments::from_payload(batch, &memory).err(),
            rtdb_columnar::arguments::ParameterTypes::from_batch(record, &memory)
                .and_then(|types| rtdb_columnar::arguments::validate_argument_columns(record, types.as_slice(), &memory)).err(),
        ]
    };
    for nested in [false, true] {
        for lost in [10_000, -10_000, i128::MIN] {
            for refusal in refusals(&page(vec![Some(1), None, Some(lost)], nested)) {
                assert_eq!(refusal.unwrap().code, rtdb_columnar::errors::DECIMAL_PRECISION, "{lost}");
            }
        }
        assert!(refusals(&page(vec![Some(9_999), None, Some(-9_999)], nested)).iter().all(Option::is_none));
    }
}

#[cfg(test)]
#[test]
fn an_unsigned_arrow_value_above_the_signed_range_is_refused_at_each_entry_and_named() {
    use arrow_array::{ListArray, RecordBatch, UInt64Array, types::UInt64Type};

    let memory = MemoryBudget::new(1 << 20);
    let page = |value: u64, nested: bool| {
        let ids = Arc::new(arrow_array::Int64Array::from(vec![1, 2])) as ArrayRef;
        let count = if nested {
            Arc::new(ListArray::from_iter_primitive::<UInt64Type, _, _>([None, Some(vec![None, Some(value)])])) as ArrayRef
        } else {
            Arc::new(UInt64Array::from(vec![None, Some(value)])) as ArrayRef
        };
        FundedBatch::admit_raw(RecordBatch::try_from_iter([("_id", ids), ("count", count)]).unwrap(), &memory).unwrap()
    };
    let refusals = |batch: &FundedBatch| {
        let record = batch.as_record_batch();
        [
            UploadedSqlArguments::from_arrow(batch.clone(), &memory).err(),
            ReadableSqlArgumentSchema::admit(record.schema(), record.columns(), &memory).err(),
            IngestDocuments::from_arrow(batch, &memory).err(),
            IngestDocuments::from_flight(batch, &memory).err(),
        ]
    };
    for nested in [false, true] {
        assert!(refusals(&page(i64::MAX as u64, nested)).iter().all(Option::is_none));
        for refusal in refusals(&page(1 << 63, nested)) {
            let refusal = refusal.unwrap();
            assert_eq!(refusal.code, rtdb_columnar::errors::UNSIGNED_RANGE);
            assert_eq!(refusal.message.as_deref().unwrap(),
                "Column 2 (\"count\") holds 9223372036854775808, which is above the largest signed integer of 64 bits");
        }
    }
}
