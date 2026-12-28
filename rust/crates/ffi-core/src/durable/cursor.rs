//! The answer of a typed query, page by page at one cut.
#![forbid(unsafe_code)]

use std::{collections::VecDeque, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parking_lot::Mutex;
use prost::Message as _;
use rtdb_adapter_api::typed::{self, rows};
use rtdb_columnar::FundedBatch;
use rtdb_schema::model::{Row, TableDef};
use rtdb_typed_model::query::{Answer as Rows, Projection, Query, Shape};
use rtdb_client_api::{ReadAt, ReadRequest};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Anomaly;
use crate::{arrow::arrow_error, errors, fault::{Answer, Fault, Status}, wire};
use super::{Durable, malformed};

/// The most that one page decodes to, where the allocation limit does not say less.
const PAGE_BYTES: usize = 16 << 20;

struct Pages {
    ready: VecDeque<RecordBatch>,
    /// The query for the page after, or `None` after the last one.
    next: Option<Query>,
}

pub(crate) struct TypedCursor {
    durable: Arc<Durable>,
    position: u64,
    schema: SchemaRef,
    ended: AtomicBool,
    /// Why the cursor gives no more rows. Asked again, it answers the same and not the end of the rows.
    pages: Mutex<Result<Pages, (Status, Anomaly)>>,
}

impl TypedCursor {
    pub(crate) fn open(durable: Arc<Durable>, bytes: &[u8]) -> Answer<Arc<Self>> {
        let _input = durable.memory().reserve(crate::add(crate::mul(bytes.len(), 4)?, 1024)?)?;
        let request = wire::QueryRequest::decode(bytes).map_err(malformed)?;
        let query = request.query.as_ref().ok_or_else(|| crate::invalid("The query is missing"))?;
        let decoded = typed::query(query).map_err(malformed)?;
        if decoded.section_after.is_some() || !matches!(decoded.query.shape, Shape::Rows { .. } | Shape::Count) {
            return Err(Fault::refused(errors::UNSUPPORTED, "An embedded database answers row pages and counts"));
        }
        Self::read(durable, decoded.query, request.position)
    }

    pub(crate) fn read(durable: Arc<Durable>, query: Query, at: Option<u64>) -> Answer<Arc<Self>> {
        let (position, schema, pages) = page(&durable, query, at)?;
        Ok(Arc::new(Self { durable, position, schema, ended: AtomicBool::new(false), pages: Mutex::new(Ok(pages)) }))
    }
    pub(crate) fn durable(&self) -> &Arc<Durable> { &self.durable }
    pub(crate) fn schema(&self) -> Answer<&SchemaRef> { self.check()?; Ok(&self.schema) }

    /// Ends the cursor, also while another thread asks it for a batch.
    pub(crate) fn close(&self) {
        self.ended.store(true, Ordering::Release);
        // A call that holds the pages drops nothing of them. The last handle does.
        if let Some(mut pages) = self.pages.try_lock() { *pages = Err((Status::Refused, crate::cancelled())); }
    }
    /// The caller could not take what it was given, so no more follows.
    pub(crate) fn consumer_error(&self) { self.close(); }

    fn check(&self) -> Answer<()> {
        self.durable.standing().check()?;
        if self.ended.load(Ordering::Acquire) { return Err(crate::cancelled().into()); }
        Ok(())
    }

    /// The next batch, or `None` at the end. `export` hands it over, and a failure of that ends the cursor.
    pub(crate) fn deliver<T>(&self, export: impl FnOnce(FundedBatch) -> rtdb_value::error::Result<T>) -> Answer<Option<T>> {
        let mut pages = self.pages.lock();
        self.check()?;
        let answer = match &mut *pages {
            Ok(open) => self.pull(open).and_then(|batch| {
                let Some(batch) = batch else { return Ok(None) };
                let batch = FundedBatch::admit_raw(batch, self.durable.memory())?;
                Ok(Some(export(batch)?))
            }),
            Err((status, reason)) => return Err(Fault { status: *status, anomaly: Box::new(reason.clone()), detail: None }),
        };
        if let Err(fault) = &answer { *pages = Err((fault.status, (*fault.anomaly).clone())); }
        self.check()?;
        answer
    }

    fn pull(&self, open: &mut Pages) -> Answer<Option<RecordBatch>> {
        loop {
            if let Some(batch) = open.ready.pop_front() { return Ok(Some(batch)); }
            // A page can be empty and still not be the last one.
            let Some(query) = open.next.take() else { return Ok(None) };
            self.check()?;
            *open = page(&self.durable, query, Some(self.position))?.2;
        }
    }
}

/// Reads one page. Every page of a cursor names its position, so all of them are of one cut.
fn page(durable: &Durable, query: Query, at: Option<u64>) -> Answer<(u64, SchemaRef, Pages)> {
    let budget = durable.memory().available_bytes();
    let request = ReadRequest {
        asks: vec![query.clone().into()],
        at: at.map_or(ReadAt::Head, |version| ReadAt::Exact(Version(version))),
        max_page_bytes: Some((budget / 4).clamp(1, PAGE_BYTES) as u64),
        ..Default::default()
    };
    let read = durable.reads(|database| Ok(database.read_bounded(&request, budget)?))?;
    let position = read.cut.basis.position();
    let answer = read.answers.into_iter().next().ok_or_else(|| Fault::failed(errors::STORAGE, "The engine gave no answer"))?;
    let (schema, ready, resume) = match answer.answer {
        Rows::Count(count) => {
            let count = i64::try_from(count).map_err(|_| crate::invalid("The count exceeds a 64-bit integer"))?;
            let schema = Arc::new(Schema::new(vec![Field::new("count", DataType::Int64, false)]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![count]))]).map_err(arrow_error)?;
            (schema, vec![batch], None)
        }
        Rows::Rows { rows, resume } => {
            let def = projected(&answer.def, &query);
            let rows: Vec<Row> = rows.into_iter().map(|(row, _)| row).collect();
            let encoded = rows::encode(&def, &rows, None).map_err(|error| Fault::failed(errors::ARROW_ANSWER, error.to_string()))?;
            let reader = rtdb_arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(encoded), None).map_err(arrow_error)?;
            let schema = reader.schema();
            (schema, reader.collect::<Result<Vec<_>, _>>().map_err(arrow_error)?, resume)
        }
        _ => return Err(Fault::failed(errors::STORAGE, "The engine answered another question")),
    };
    let mut metadata = schema.metadata().clone();
    metadata.insert(rtdb_wire::limits::POSITION_METADATA_KEY.to_owned(), position.to_string());
    let schema: SchemaRef = Arc::new(schema.as_ref().clone().with_metadata(metadata));
    let ready = ready.into_iter().filter(|batch| batch.num_rows() > 0)
        .map(|batch| batch.with_schema(Arc::clone(&schema))).collect::<Result<_, _>>().map_err(arrow_error)?;
    let next = resume.map(|resume| {
        let mut query = query;
        if let Shape::Rows { after, .. } = &mut query.shape { *after = Some(resume); }
        query
    });
    Ok((position, schema, Pages { ready, next }))
}

/// The table as the query's projection shows it.
fn projected(def: &TableDef, query: &Query) -> TableDef {
    let mut def = def.clone();
    match &query.shape {
        Shape::Rows { project: Projection::Columns(columns), .. } => def.columns.retain(|column| columns.contains(&column.name)),
        Shape::Rows { project: Projection::Expiry, .. } => def.columns.clear(),
        _ => {}
    }
    def
}
