//! A projection of the columns of a stream or a file.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use rtdb_value::error::Result;

use super::{invalid, read_step};

/// The columns that a reader was asked for: each is decoded once, and stands in the answer as often as it was asked for.
pub struct ColumnProjection {
    /// The columns to decode.
    pub input_columns: Vec<usize>,
    /// The places of the answer among them, where a column was asked for more than once.
    pub output_columns: Option<Vec<usize>>,
}

impl ColumnProjection {
    pub fn prepare(source: &SchemaRef, requested: Option<Vec<usize>>) -> Result<(SchemaRef, Option<Self>)> {
        let Some(requested) = requested else { return Ok((Arc::clone(source), None)); };
        let schema = Arc::new(source.project(&requested).map_err(invalid)?);
        let mut positions = BTreeMap::new();
        let mut input_columns = Vec::new();
        let output_columns = requested.iter().map(|&index| {
            *positions.entry(index).or_insert_with(|| {
                let position = input_columns.len();
                input_columns.push(index);
                position
            })
        }).collect::<Vec<_>>();
        let output_columns = (input_columns.len() != requested.len()).then_some(output_columns);
        Ok((schema, Some(Self { input_columns, output_columns })))
    }

    pub fn is_identity(&self, width: usize) -> bool {
        read_step::projection_is_identity(self.output_columns.is_some(), self.input_columns.iter().copied().eq(0..width))
    }

    /// `batch` of the decoded columns with each asked for column in its place. A column that was asked for twice is shared.
    pub fn restore(projection: Option<&Self>, batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
        let Some(columns) = projection.and_then(|projection| projection.output_columns.as_deref()) else { return Ok(batch); };
        let columns = columns.iter().map(|&index| Arc::clone(batch.column(index))).collect();
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options).map_err(invalid)
    }
}
