use std::sync::Arc;
use async_trait::async_trait;
use rtdb_plan::OrdinalityScope;
use rtdb_value::{error::Result, value::Value};
use crate::{QueryContext, invalid};

pub(crate) struct ListCursor {
    values: Vec<Value>,
    offset: usize,
    page_rows: usize,
    context: Arc<QueryContext>,
}

impl ListCursor {
    pub fn from_values(values: Vec<Value>, page_rows: usize, context: Arc<QueryContext>) -> Self {
        Self {
            values,
            offset: 0,
            page_rows: page_rows.max(1),
            context,
        }
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for ListCursor {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        self.context.check_cancelled()?;
        if self.offset >= self.values.len() {
            return Ok(None);
        }
        let end = (self.offset + self.page_rows).min(self.values.len());
        let slice = &self.values[self.offset..end];
        self.offset = end;
        let memory = &self.context.memory;
        let mut output = rtdb_columnar::ColumnBatch::settled(
            Vec::new(),
            slice.len(),
            memory.reserve(256)?,
        )?;
        let (column, charge) = rtdb_columnar::pack_evaluated_column(slice, memory)?;
        output.append_column(column, charge, memory)?;
        Ok(Some(output))
    }

    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        self.context.check_cancelled()?;
        let remaining = self.values.len().saturating_sub(self.offset);
        let complete_pages = (rows as usize / self.page_rows).min(remaining / self.page_rows);
        let skipped = complete_pages * self.page_rows;
        self.offset += skipped;
        Ok(skipped as u64)
    }
}

fn ordinality_overflow() -> rtdb_value::error::Anomaly {
    invalid("ordinality-overflow", "Row ordinality exceeds the signed 64-bit range")
}

pub(crate) struct BatchOrdinality {
    input: rtdb_columnar::BoxBatchCursor,
    context: Arc<QueryContext>,
    name: String,
    relation_rows: Option<i64>,
}

impl BatchOrdinality {
    pub fn new(
        input: rtdb_columnar::BoxBatchCursor,
        name: String,
        scope: OrdinalityScope,
        context: Arc<QueryContext>,
    ) -> Self {
        Self {
            input,
            context,
            name,
            relation_rows: (scope == OrdinalityScope::Relation).then_some(0),
        }
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for BatchOrdinality {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        self.context.check_cancelled()?;
        let Some(mut batch) = rtdb_columnar::poll_nested_batch(self.input.as_mut()).await?
        else {
            return Ok(None);
        };
        let length = i64::try_from(batch.len).map_err(|_| ordinality_overflow())?;
        let previous = self.relation_rows.unwrap_or(0);
        let end = previous.checked_add(length).ok_or_else(ordinality_overflow)?;
        let start = if length == 0 { end } else { previous + 1 };
        let (column, reservation) =
            rtdb_columnar::ordinal_column(batch.len, start, &self.name, &self.context)?;
        batch.append_column(column, reservation, &self.context.memory)?;
        if let Some(rows) = &mut self.relation_rows {
            *rows = end;
        }
        Ok(Some(batch))
    }

    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        let skipped = self.input.skip_complete_pages(rows)?;
        if let Some(rows) = &mut self.relation_rows {
            let skipped = i64::try_from(skipped).map_err(|_| ordinality_overflow())?;
            *rows = rows.checked_add(skipped).ok_or_else(ordinality_overflow)?;
        }
        Ok(skipped)
    }
}
