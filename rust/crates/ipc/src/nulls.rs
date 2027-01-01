use std::{borrow::Cow, ops::Range};
use rtdb_arrow_ipc::{CompressionType, MetadataVersion, RecordBatch, compression::{CompressionCodec, DecompressionContext}};
use arrow_schema::{DataType, Schema};
use rtdb_value::error::Result;
use super::{
    admission_step::checked_allocation_add, column_shape::ColumnShape, compressed_buffer_length, decoded_buffer_span,
    decoded_schema::{MAX_DEPTH, decoded_schema_step::next_depth}, invalid, type_children::child_fields, validity, within,
};

#[cfg(test)]
mod tests;

/// Normalizes unknown (`-1`) field null counts in `metadata` without modifying `body`.
pub fn normalize(metadata: &mut [u8], body: &[u8], schema: &Schema) -> Result<()> {
    let patches = {
        let message = rtdb_arrow_ipc::root_as_message(metadata).map_err(invalid)?;
        let batch = message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|dictionary| dictionary.data()));
        let Some(batch) = batch else { return Ok(()); };
        let nodes = batch.nodes().ok_or_else(|| invalid("Arrow batch has no field nodes"))?;
        let unknown = nodes.iter().try_fold(false, |seen, node| validity::observe(seen, node.null_count()))
            .ok_or_else(|| invalid("Arrow null count is below the unknown-count sentinel"))?;
        if !unknown { return Ok(()); }
        let counts = NullCounts { batch, body, version: message.version(), metadata_base: metadata.as_ptr() as usize,
            node: 0, buffer: 0, variadic: 0, patches: Vec::with_capacity(nodes.len()) };
        counts.collect_patches(schema, message.header_as_dictionary_batch().map(|dictionary| dictionary.id()), nodes.len())?
    };
    write_patches(metadata, patches)
}

/// Writes each count into its slot of the metadata.
fn write_patches(metadata: &mut [u8], patches: Vec<(usize, i64)>) -> Result<()> {
    for (offset, count) in patches {
        let end = validity::patch_end(offset, metadata.len()).map_err(|why| match why {
            validity::PatchError::Overflow => invalid("Arrow null-count offset overflow"),
            validity::PatchError::Outside => invalid("Arrow null-count slot exceeds metadata"),
        })?;
        #[allow(clippy::indexing_slicing, reason = "patch_end proves this eight-byte slot lies wholly inside metadata.")]
        metadata[offset..end].copy_from_slice(&count.to_le_bytes());
    }
    Ok(())
}

struct NullCounts<'a> {
    batch: RecordBatch<'a>,
    body: &'a [u8],
    version: MetadataVersion,
    metadata_base: usize,
    node: usize,
    buffer: usize,
    variadic: usize,
    patches: Vec<(usize, i64)>,
}

impl NullCounts<'_> {
    #[allow(deprecated)]
    fn collect_patches(mut self, schema: &Schema, dictionary_id: Option<i64>, nodes: usize) -> Result<Vec<(usize, i64)>> {
        self.roots(schema, dictionary_id)?;
        let stated = (nodes, self.batch.buffers().map_or(0, |buffers| buffers.len()),
            self.batch.variadicBufferCounts().map_or(0, |counts| counts.len()));
        if !validity::exhausted((self.node, self.buffer, self.variadic), stated) {
            return Err(invalid("Arrow schema and field-node inventory disagree"));
        }
        Ok(self.patches)
    }

    /// Walks the columns of a record, or the values of the dictionary that the message states.
    fn roots(&mut self, schema: &Schema, dictionary_id: Option<i64>) -> Result<()> {
        let Some(id) = dictionary_id else {
            for field in schema.fields() { self.field(field.data_type(), 0)?; }
            return Ok(());
        };
        let fields = schema.fields_with_dict_id(id);
        let field = fields.first().ok_or_else(|| invalid("Arrow dictionary has no schema field"))?;
        let DataType::Dictionary(_, value) = field.data_type() else { return Err(invalid("Arrow dictionary field has no dictionary type")); };
        self.field(value, 0)
    }

    fn field(&mut self, data_type: &DataType, depth: usize) -> Result<()> {
        let next = next_depth(depth, MAX_DEPTH).ok_or_else(|| invalid("Arrow null-count schema exceeds 128 levels"))?;
        let nodes = self.batch.nodes().ok_or_else(|| invalid("Arrow batch has no field nodes"))?;
        if !validity::in_inventory(self.node, nodes.len()) { return Err(invalid("Arrow schema exceeds its field-node inventory")); }
        let node = nodes.get(self.node);
        self.node += 1;
        let length = usize::try_from(node.length()).map_err(invalid)?;
        let physical = match data_type { DataType::Dictionary(key, _) => key.as_ref(), value => value };
        let shape = ColumnShape::of(physical)?;
        if validity::needs_patch(node.null_count()) { self.patch(node, shape, length)?; }
        self.advance_buffers(shape)?;
        self.children(physical, next)
    }

    fn advance_buffers(&mut self, shape: ColumnShape) -> Result<()> {
        let further = match shape {
            ColumnShape::Views => {
                let counts = self.batch.variadicBufferCounts().ok_or_else(|| invalid("Arrow view has no variadic buffer counts"))?;
                if !validity::in_inventory(self.variadic, counts.len()) { return Err(invalid("Arrow view exceeds its variadic inventory")); }
                let count = usize::try_from(counts.get(self.variadic)).map_err(invalid)?;
                self.variadic += 1;
                count
            }
            _ => 0,
        };
        let buffers = shape.buffers(self.version < MetadataVersion::V5, further).ok_or_else(|| invalid("Arrow view buffer-count overflow"))?;
        self.buffer = checked_allocation_add(self.buffer, buffers).ok_or_else(|| invalid("Arrow buffer-count overflow"))?;
        Ok(())
    }

    /// Records the null count that a node leaves unknown, with the place of its slot.
    fn patch(&mut self, node: &rtdb_arrow_ipc::FieldNode, shape: ColumnShape, length: usize) -> Result<()> {
        let count = match shape.nulls_without_bitmap(length) {
            Some(nulls) => nulls,
            None => self.validity_count(length)?,
        };
        let offset = validity::patch_offset(node.0.as_ptr() as usize, self.metadata_base)
            .ok_or_else(|| invalid("Arrow null-count slot precedes metadata"))?;
        self.patches.push((offset, i64::try_from(count).map_err(invalid)?));
        Ok(())
    }

    fn children(&mut self, physical: &DataType, next: usize) -> Result<()> {
        for child in child_fields(physical) { self.field(child.data_type(), next)?; }
        Ok(())
    }

    fn validity_count(&self, length: usize) -> Result<usize> {
        let buffers = self.batch.buffers().ok_or_else(|| invalid("Arrow batch has no buffer inventory"))?;
        if !validity::in_inventory(self.buffer, buffers.len()) { return Err(invalid("Arrow validity exceeds its buffer inventory")); }
        let buffer = buffers.get(self.buffer);
        let compression = self.batch.compression();
        let (span, expected, decompresses) = decoded_buffer_span(buffer, self.body.len(), compression.is_some(), |start| compressed_buffer_length(self.body, start))?;
        if validity::omitted(expected) { return Ok(0); }
        let bits = validity_bits(self.body, span, expected, compression.filter(|_| decompresses).map(|compression| compression.codec()))?;
        validity::null_rows(&bits, length).ok_or_else(|| invalid("Arrow validity bitmap is shorter than its field"))
    }
}

/// The bitmap of `expected` bytes that lies at `span`, made by `codec` where the buffer is compressed.
fn validity_bits(body: &[u8], span: Range<usize>, expected: usize, codec: Option<CompressionType>) -> Result<Cow<'_, [u8]>> {
    match codec {
        Some(codec) => Ok(Cow::Owned(unpacked(within(body, span.start + 8..span.end)?, codec, expected)?)),
        None => Ok(Cow::Borrowed(within(body, span.end - expected..span.end)?)),
    }
}

/// The `expected` bytes that a codec makes of `packed`.
fn unpacked(packed: &[u8], codec: CompressionType, expected: usize) -> Result<Vec<u8>> {
    // The file states this length, so a length that no memory can hold must refuse the file.
    let mut decoded = Vec::new();
    decoded.try_reserve_exact(expected).map_err(invalid)?;
    let codec = CompressionCodec::try_from(codec).map_err(|_| invalid("Unknown Arrow validity compression codec"))?;
    let limit = validity::probe_limit(u64::try_from(expected).map_err(invalid)?)
        .ok_or_else(|| invalid("Arrow validity length overflow"))?;
    codec.decompress_into_room(packed, &mut decoded, limit, &mut DecompressionContext::default()).map_err(invalid)?;
    if !validity::decoded_exact(expected, decoded.len()) { return Err(invalid("Arrow validity differs from its declared buffer length")); }
    Ok(decoded)
}
