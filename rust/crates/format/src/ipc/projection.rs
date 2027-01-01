use std::{
    ops::Range,
    sync::{Arc, Mutex},
};

use arrow_array::RecordBatch;
use arrow_buffer::{Buffer, MutableBuffer, bit_util::round_upto_multiple_of_64};
use rtdb_arrow_ipc::{FieldNode, MetadataVersion};
use arrow_schema::{DataType, FieldRef, Fields, Schema, SchemaRef, UnionFields};
use flatbuffers::FlatBufferBuilder;
use rtdb_value::error::{Anomaly, Result};

use rtdb_ipc::{
    admission::{
        addressable, allocation_add, allocation_mul, codec_workspace, compressed_buffer_length, decoded_buffer_span,
        validate_lz4_frame,
    },
    align_ipc_body,
    allocation::{BLOCK_ALIGNMENT, arrow_descriptors, buffer_allocation, kept_buffer_bound},
    column_shape::ColumnShape,
    invalid, ipc_body_aligned, nulls, within,
};

use super::{PageProjection, projection_step::{Step, child_step, kept, root_step}};
use crate::batch::{column_named, page_rules::{LegKind, leg_of}};
use rtdb_columnar::ipc::{field_metadata_bound, schema_metadata_bound};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout_step;
use layout_step::{self as step, Position};

#[derive(Clone, Copy)]
pub(super) enum Selection<'a> {
    /// The names are the fields of a put that are read.
    Step(Step, &'a [String]),
    Children(&'a [ConfiguredField]),
}

pub(super) enum ConfiguredField {
    Whole(Step),
    Children(Vec<ConfiguredField>),
}

impl ConfiguredField {
    pub(super) fn selection(&self) -> Selection<'_> {
        match self {
            Self::Whole(step) => Selection::Step(*step, &[]),
            Self::Children(fields) => Selection::Children(fields),
        }
    }

    pub(super) fn skips(&self) -> bool { matches!(self, Self::Whole(Step::Skip)) }

    /// The steps of the columns of one level. A column that is read in part has a place as well.
    pub(super) fn steps(fields: &[Self]) -> Vec<Step> {
        fields.iter().map(|field| match field { Self::Whole(step) => *step, Self::Children(_) => Step::Operations }).collect()
    }
}

impl<'a> Selection<'a> {
    pub(super) const KEEP: Self = Self::Step(Step::Keep, &[]);

    fn keeps(self) -> bool {
        !matches!(self, Self::Step(Step::Skip, _))
    }

    fn child(self, index: usize, field: &FieldRef) -> Result<Self> {
        match self {
            Self::Step(step, names) => Ok(Self::Step(child_step(step, is_put_struct(field), names.contains(field.name())), names)),
            Self::Children(fields) => fields.get(index).map(ConfiguredField::selection)
                .ok_or_else(|| invalid("Arrow projection exceeds its configured field inventory")),
        }
    }
}

/// The fields that `steps` read, in their order.
pub(super) fn kept_fields(fields: &Fields, steps: &[Step]) -> Vec<FieldRef> {
    kept(steps).into_iter().filter_map(|place| fields.get(place).cloned()).collect()
}

impl<'a> PageProjection<'a> {
    fn names(self) -> &'a [String] {
        match self { Self::Iid => &[], Self::PutColumns(names) => names }
    }

    fn step(self, field: &FieldRef) -> Step {
        root_step(matches!(self, Self::Iid), column_named(field.name()), matches!(field.data_type(), DataType::Union(..)))
    }

    pub(super) fn field(self, field: &FieldRef) -> Selection<'a> { Selection::Step(self.step(field), self.names()) }

    /// The schema of the page that the walk over `schema` with [`Selection::child`] gives.
    pub(super) fn output_schema(self, schema: &SchemaRef, nested: bool) -> Result<SchemaRef> {
        if step::keeps_schema(matches!(self, Self::PutColumns(_)), nested) { return Ok(Arc::clone(schema)); }
        let steps: Vec<_> = schema.fields().iter().map(|field| self.step(field)).collect();
        let fields = kept_fields(schema.fields(), &steps).into_iter().map(|field| {
            let DataType::Union(legs, mode) = field.data_type() else { return Ok(field) };
            if self.step(&field) != Step::Operations { return Ok(field); }
            let children = legs.iter().map(|(_, leg)| self.output_leg(leg));
            let legs = UnionFields::try_new(legs.iter().map(|(id, _)| id), children).map_err(invalid)?;
            Ok(Arc::new(field.as_ref().clone().with_data_type(DataType::Union(legs, *mode))))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
    }

    fn output_leg(self, leg: &FieldRef) -> FieldRef {
        let step = child_step(Step::Operations, is_put_struct(leg), false);
        let DataType::Struct(fields) = leg.data_type() else { return Arc::clone(leg) };
        let steps: Vec<_> = fields.iter()
            .map(|field| child_step(step, is_put_struct(field), self.names().contains(field.name()))).collect();
        if !steps.contains(&Step::Skip) { return Arc::clone(leg); }
        Arc::new(leg.as_ref().clone().with_data_type(DataType::Struct(kept_fields(fields, &steps).into())))
    }
}

fn is_put_struct(field: &FieldRef) -> bool { matches!(leg_of(field), LegKind::Put) }

#[derive(Clone, Copy)]
pub(super) enum Preparation {
    Measure,
    MeasurePacked,
    ReadPage,
    ReadPacked,
    ReadPreparedFile,
}

impl Preparation {
    fn tracks_frames(self, batch: rtdb_arrow_ipc::RecordBatch<'_>) -> bool {
        step::tracks_lz4(
            matches!(self, Self::ReadPreparedFile),
            batch.compression().is_some_and(|compression| compression.codec() == rtdb_arrow_ipc::CompressionType::LZ4_FRAME),
        )
    }
}

/// Copies the descriptors of one span. A batch without a vector has none of its descriptors.
fn append<T, U>(
    out: &mut Vec<U>, source: Option<T>, span: Range<usize>, read: impl Fn(&T, usize) -> U,
) -> Result<()> {
    if span.is_empty() { return Ok(()); }
    let source = source.ok_or_else(|| invalid("Arrow batch lacks the descriptors of its layout"))?;
    out.extend(span.map(|index| read(&source, index)));
    Ok(())
}

fn check_nodes(batch: rtdb_arrow_ipc::RecordBatch<'_>) -> Result<bool> {
    let mut invalid_null_count = false;
    for node in batch.nodes().into_iter().flatten() {
        usize::try_from(node.length()).map_err(invalid)?;
        invalid_null_count |= step::null_count_is_invalid(node.null_count());
    }
    Ok(invalid_null_count)
}

fn scratch_bytes(batch: rtdb_arrow_ipc::RecordBatch<'_>, lz4: bool) -> Result<usize> {
    let nodes = batch.nodes().map_or(0, |nodes| nodes.len());
    let frames = if lz4 { batch.buffers().map_or(0, |buffers| buffers.len()) } else { 0 };
    // A growing Vec can briefly own both allocations during reallocation.
    let spans = allocation_mul(nodes, 3 * size_of::<DescriptorSpan>())?;
    allocation_add(spans, allocation_mul(frames, 3 * size_of::<Lz4Frame<'_>>())?)
}

#[derive(Clone, Copy)]
enum PlanBody<'a> {
    Buffer(&'a Buffer),
    Slice(&'a [u8]),
}

impl<'a> PlanBody<'a> {
    fn as_slice(self) -> &'a [u8] {
        match self {
            Self::Buffer(buffer) => buffer.as_slice(),
            Self::Slice(slice) => slice,
        }
    }
}

pub(super) fn prepare<'a, 'selection, G>(
    body: &'a Buffer,
    batch: rtdb_arrow_ipc::RecordBatch<'a>,
    schema: &Schema,
    version: MetadataVersion,
    project_field: impl FnMut(usize, &FieldRef) -> Selection<'selection>,
    preparation: Preparation,
    reserve_scratch: impl FnOnce(usize) -> Result<G>,
) -> Result<Option<Plan<'a, G>>> {
    prepare_body(PlanBody::Buffer(body), batch, schema, version, project_field, preparation, reserve_scratch)
}

pub(super) fn prepare_slice<'a, 'selection, G>(
    body: &'a [u8],
    batch: rtdb_arrow_ipc::RecordBatch<'a>,
    schema: &Schema,
    version: MetadataVersion,
    project_field: impl FnMut(usize, &FieldRef) -> Selection<'selection>,
    preparation: Preparation,
    reserve_scratch: impl FnOnce(usize) -> Result<G>,
) -> Result<Option<Plan<'a, G>>> {
    prepare_body(PlanBody::Slice(body), batch, schema, version, project_field, preparation, reserve_scratch)
}

fn prepare_body<'a, 'selection, G>(
    body: PlanBody<'a>,
    batch: rtdb_arrow_ipc::RecordBatch<'a>,
    schema: &Schema,
    version: MetadataVersion,
    mut project_field: impl FnMut(usize, &FieldRef) -> Selection<'selection>,
    preparation: Preparation,
    reserve_scratch: impl FnOnce(usize) -> Result<G>,
) -> Result<Option<Plan<'a, G>>> {
    let measure = matches!(preparation, Preparation::Measure | Preparation::MeasurePacked);
    let packed = matches!(preparation, Preparation::MeasurePacked | Preparation::ReadPacked);
    let workspace = codec_workspace(batch)?;
    let invalid_null_count = check_nodes(batch)?;
    let lz4 = preparation.tracks_frames(batch);
    let mut reserve_scratch = Some(reserve_scratch);
    let mut scratch = None;
    let mut allow_growth = || {
        if let Some(reserve) = reserve_scratch.take() {
            scratch = Some(scratch_bytes(batch, lz4).and_then(reserve));
        }
        scratch.as_ref().is_some_and(|grant| grant.is_ok())
    };
    let mut layout = Layout::new(body.as_slice(), batch, version, measure, packed, lz4, &mut allow_growth);
    let base = if measure {
        schema_metadata_bound(schema.metadata()).and_then(|bytes| allocation_add(8192, bytes))
    } else {
        Ok(0)
    };
    let projects = layout.walk(schema, &mut project_field, invalid_null_count)?;
    let Some(bound) = layout.bound(base?, projects) else { return Ok(None); };
    let packed_body = layout.retained.packed_body;
    let inventory = layout.retained;
    let workspace = step::codec_room(layout.decompresses, workspace);
    Ok(Some(Plan { body, batch, version, inventory, bound, packed_body, workspace, _scratch: scratch.transpose()? }))
}

const INLINE_SPANS: usize = 8;
const INLINE_FRAMES: usize = 16;

struct Entries<T, const N: usize> {
    inline: [T; N],
    len: usize,
    overflow: Vec<T>,
}

impl<T: Copy + Default, const N: usize> Default for Entries<T, N> {
    fn default() -> Self {
        Self { inline: [T::default(); N], len: 0, overflow: Vec::new() }
    }
}

impl<T, const N: usize> Entries<T, N> {
    fn push(&mut self, value: T, allow_growth: &mut dyn FnMut() -> bool) {
        if let Some(slot) = self.inline.get_mut(self.len) {
            *slot = value;
            self.len += 1;
        } else if allow_growth() {
            self.overflow.push(value);
        }
    }

    fn last_mut(&mut self) -> Option<&mut T> {
        if self.overflow.is_empty() { self.inline.get_mut(self.len.checked_sub(1)?) } else { self.overflow.last_mut() }
    }

    fn iter(&self) -> impl Iterator<Item = &T> {
        self.inline.iter().take(self.len).chain(&self.overflow)
    }
}

#[derive(Clone, Copy, Default)]
struct DescriptorSpan {
    start: Position,
    end: Position,
}

#[derive(Clone, Copy, Default)]
struct Lz4Frame<'a> {
    bytes: &'a [u8],
    expected: usize,
}

pub(super) struct Plan<'a, G> {
    body: PlanBody<'a>,
    batch: rtdb_arrow_ipc::RecordBatch<'a>,
    version: MetadataVersion,
    inventory: Inventory<'a>,
    pub(super) bound: usize,
    pub(super) packed_body: usize,
    pub(super) workspace: usize,
    _scratch: Option<G>,
}

#[derive(Default)]
struct Inventory<'a> {
    spans: Entries<DescriptorSpan, INLINE_SPANS>,
    frames: Entries<Lz4Frame<'a>, INLINE_FRAMES>,
    selected: Position,
    top_level: usize,
    nested: bool,
    unknown_null_counts: bool,
    native_incompatible: bool,
    dense_union: bool,
    /// A selected dictionary requires the full file decoder.
    requires_full_decoder: bool,
    bound: usize,
    packed_body: usize,
}

impl<G> Plan<'_, G> {
    /// Unknown null counts are normalized only in a page written under the footer's metadata version.
    pub(super) fn declines(&self, native_version: bool) -> bool {
        step::versions_differ(self.inventory.unknown_null_counts, native_version)
    }

    pub(super) fn decode(
        &self,
        native_version: bool,
        source: &SchemaRef,
        indices: Option<&[usize]>,
        output_schema: impl FnOnce(bool) -> Result<SchemaRef>,
        scratch: Option<&Mutex<Descriptors>>,
    ) -> Result<RecordBatch> {
        if self.declines(native_version) {
            return Err(invalid("Arrow page and footer metadata versions differ"));
        }
        for frame in self.inventory.frames.iter() {
            validate_lz4_frame(frame.bytes, frame.expected)?;
        }
        let PlanBody::Buffer(source_body) = self.body else {
            return Err(invalid("Borrowed projection requires a retained Arrow body"));
        };
        let aligned = self.inventory.dense_union.then(|| align_ipc_body(source_body.clone()));
        let body = aligned.as_ref().unwrap_or(source_body);
        if self.arrow_reads(native_version, indices.map_or(source.fields().len(), <[usize]>::len)) {
            return self.read(body, self.batch, Arc::clone(source), indices);
        }
        self.rewrite(body, output_schema(self.inventory.nested)?, scratch)
    }

    /// Packs only the kept buffers into one 64-byte-aligned owned allocation before decoding,
    /// so cached projected pages neither copy nor retain unprojected columns from the wire block.
    pub(super) fn decode_owned(
        &self,
        native_version: bool,
        output_schema: impl FnOnce(bool) -> Result<SchemaRef>,
    ) -> Result<RecordBatch> {
        if self.declines(native_version) {
            return Err(invalid("Arrow page and footer metadata versions differ"));
        }
        for frame in self.inventory.frames.iter() {
            validate_lz4_frame(frame.bytes, frame.expected)?;
        }
        let mut descriptors = Descriptors::with_capacity(self.inventory.selected);
        self.collect_descriptors(&mut descriptors)?;
        let packed = pack_buffers(self.body.as_slice(), &mut descriptors.buffers)?;
        self.decode_descriptors(&packed, output_schema(self.inventory.nested)?, &descriptors)
    }

    /// Whether Arrow's own reader takes the page as it is, for a projection to `columns` columns.
    fn arrow_reads(&self, native_version: bool, columns: usize) -> bool {
        let inventory = &self.inventory;
        step::arrow_projects(
            native_version && columns == inventory.top_level, inventory.nested, inventory.unknown_null_counts, inventory.native_incompatible,
        ) && matches!(self.version, MetadataVersion::V4 | MetadataVersion::V5)
            && self.batch.nodes().is_some()
            && self.batch.buffers().is_some()
            && usize::try_from(self.batch.length()).is_ok()
    }

    /// Decodes a message of the kept descriptors, which it writes into `scratch` where that is free and has room.
    fn rewrite(&self, body: &Buffer, schema: SchemaRef, scratch: Option<&Mutex<Descriptors>>) -> Result<RecordBatch> {
        if let Some(mut scratch) = scratch.and_then(|scratch| scratch.try_lock().ok())
            && scratch.fits(self.inventory.selected)
        {
            return self.decode_rewritten(body, schema, &mut scratch);
        }
        let mut descriptors = Descriptors::with_capacity(self.inventory.selected);
        self.decode_rewritten(body, schema, &mut descriptors)
    }

    fn collect_descriptors(&self, descriptors: &mut Descriptors) -> Result<()> {
        let batch = self.batch;
        descriptors.nodes.clear();
        descriptors.buffers.clear();
        descriptors.counts.clear();
        let nodes = batch.nodes();
        let buffers = batch.buffers();
        let counts = batch.variadicBufferCounts();
        for span in self.inventory.spans.iter() {
            let DescriptorSpan { start, end } = *span;
            append(&mut descriptors.nodes, nodes, start.node..end.node, |nodes, i| *nodes.get(i))?;
            append(&mut descriptors.buffers, buffers, start.buffer..end.buffer, |buffers, i| *buffers.get(i))?;
            append(&mut descriptors.counts, counts, start.variadic..end.variadic, |counts, i| counts.get(i))?;
        }
        Ok(())
    }

    fn decode_rewritten(&self, body: &Buffer, schema: SchemaRef, descriptors: &mut Descriptors) -> Result<RecordBatch> {
        self.collect_descriptors(descriptors)?;
        self.decode_descriptors(body, schema, descriptors)
    }

    fn decode_descriptors(&self, body: &Buffer, schema: SchemaRef, descriptors: &Descriptors) -> Result<RecordBatch> {
        let batch = self.batch;

        let mut builder = FlatBufferBuilder::new();
        let nodes = rtdb_arrow_ipc::create_struct_vector(&mut builder, &descriptors.nodes);
        let buffers = rtdb_arrow_ipc::create_struct_vector(&mut builder, &descriptors.buffers);
        let counts = (!descriptors.counts.is_empty()).then(|| builder.create_vector(&descriptors.counts));
        let compression = batch.compression().map(|compression| {
            rtdb_arrow_ipc::BodyCompression::create(
                &mut builder,
                &rtdb_arrow_ipc::BodyCompressionArgs { codec: compression.codec(), method: compression.method() },
            )
        });
        let batch = rtdb_arrow_ipc::RecordBatch::create(
            &mut builder,
            &rtdb_arrow_ipc::RecordBatchArgs {
                length: batch.length(),
                nodes: Some(nodes),
                buffers: Some(buffers),
                compression,
                variadicBufferCounts: counts,
            },
        );
        let batch = if self.inventory.unknown_null_counts {
            let message = rtdb_arrow_ipc::Message::create(&mut builder, &rtdb_arrow_ipc::MessageArgs {
                version: self.version,
                header_type: rtdb_arrow_ipc::MessageHeader::RecordBatch,
                header: Some(batch.as_union_value()),
                bodyLength: i64::try_from(body.len()).map_err(invalid)?,
                ..Default::default()
            });
            builder.finish(message, None);
            let (metadata, start) = builder.mut_finished_buffer();
            let metadata = metadata.get_mut(start..).ok_or_else(|| invalid("Projected Arrow message has no record batch"))?;
            nulls::normalize(metadata, body, &schema)?;
            rtdb_arrow_ipc::root_as_message(metadata).map_err(invalid)?.header_as_record_batch()
                .ok_or_else(|| invalid("Projected Arrow message has no record batch"))?
        } else {
            builder.finish(batch, None);
            rtdb_arrow_ipc::root_as_record_batch(builder.finished_data()).map_err(invalid)?
        };
        self.read(body, batch, schema, None)
    }

    fn read(
        &self, body: &Buffer, batch: rtdb_arrow_ipc::RecordBatch<'_>, schema: SchemaRef, indices: Option<&[usize]>,
    ) -> Result<RecordBatch> {
        rtdb_arrow_ipc::reader::read_record_batch(body, batch, schema, &Default::default(), indices, &self.version)
            .map_err(invalid)
    }
}

pub(super) struct Descriptors {
    nodes: Vec<FieldNode>,
    buffers: Vec<rtdb_arrow_ipc::Buffer>,
    counts: Vec<i64>,
}

impl Descriptors {
    pub(super) fn reusable() -> Self {
        Self::with_capacity(Position { node: 32, buffer: 64, variadic: 8 })
    }

    fn with_capacity(size: Position) -> Self {
        Self {
            nodes: Vec::with_capacity(size.node),
            buffers: Vec::with_capacity(size.buffer),
            counts: Vec::with_capacity(size.variadic),
        }
    }

    fn fits(&self, size: Position) -> bool {
        step::fits(size, Position { node: self.nodes.capacity(), buffer: self.buffers.capacity(), variadic: self.counts.capacity() })
    }
}

fn pack_buffers(body: &[u8], buffers: &mut [rtdb_arrow_ipc::Buffer]) -> Result<Buffer> {
    let mut total = 0usize;
    for buf in buffers.iter() {
        let len = usize::try_from(buf.length()).map_err(invalid)?;
        if len != 0 {
            let padded = buffer_allocation(len).ok_or_else(|| invalid("Arrow buffer exceeds addressable memory"))?;
            total = allocation_add(total, padded)?;
        }
    }
    let mut out = MutableBuffer::with_capacity(total);
    for buf in buffers.iter_mut() {
        let start = usize::try_from(buf.offset()).map_err(invalid)?;
        let len = usize::try_from(buf.length()).map_err(invalid)?;
        if len == 0 {
            *buf = rtdb_arrow_ipc::Buffer::new(0, 0);
            continue;
        }
        let offset = out.len();
        let end = start.checked_add(len).ok_or_else(|| invalid("Arrow buffer exceeds its page"))?;
        out.extend_from_slice(within(body, start..end)?);
        let padded = buffer_allocation(len).ok_or_else(|| invalid("Arrow buffer exceeds addressable memory"))?;
        if padded > len {
            out.extend_zeros(padded - len);
        }
        *buf = rtdb_arrow_ipc::Buffer::new(i64::try_from(offset).map_err(invalid)?, i64::try_from(len).map_err(invalid)?);
    }
    Ok(out.into())
}

struct Layout<'a, 'b> {
    body: &'a [u8],
    batch: rtdb_arrow_ipc::RecordBatch<'a>,
    version: MetadataVersion,
    measure: bool,
    packed: bool,
    compressed: bool,
    lz4: bool,
    allow_growth: &'b mut dyn FnMut() -> bool,
    position: Position,
    checked_buffers: usize,
    wire_error: Option<Anomaly>,
    decompresses: bool,
    retained: Inventory<'a>,
}

fn view_overflow() -> Anomaly { invalid("Arrow view buffer-count overflow") }

/// What the decoder allocates for the descriptors of a column of `rows` rows.
fn column_bound(field: &FieldRef, rows: usize) -> Result<usize> {
    let mut descriptor = field_metadata_bound(field)?;
    if let DataType::Timestamp(_, Some(zone)) = field.data_type() {
        descriptor = allocation_add(descriptor, allocation_mul(zone.len(), 16)?)?;
    }
    allocation_add(addressable(arrow_descriptors(rows))?, descriptor)
}

impl<'a, 'b> Layout<'a, 'b> {
    fn new(
        body: &'a [u8],
        batch: rtdb_arrow_ipc::RecordBatch<'a>,
        version: MetadataVersion,
        measure: bool,
        packed: bool,
        lz4: bool,
        allow_growth: &'b mut dyn FnMut() -> bool,
    ) -> Self {
        Self {
            body,
            batch,
            version,
            measure,
            packed,
            compressed: batch.compression().is_some(),
            lz4,
            allow_growth,
            position: Position::default(),
            checked_buffers: 0,
            wire_error: None,
            decompresses: false,
            retained: Inventory::default(),
        }
    }

    fn walk<'selection>(
        &mut self, schema: &Schema, mut project_field: impl FnMut(usize, &FieldRef) -> Selection<'selection>,
        invalid_null_count: bool,
    ) -> Result<bool> {
        let selection = schema.fields().iter().enumerate().try_for_each(|(index, field)| {
            let selection = project_field(index, field);
            self.retained.top_level += usize::from(selection.keeps());
            self.field(field, selection)
        });
        let inventory = self.inventory();
        // Descriptor errors precede layout fallback, including buffers beyond a failed layout walk.
        self.check_buffers(inventory.buffer, false)?;
        if let Some(error) = self.wire_error.take() { return Err(error); }
        Ok(step::projects(
            selection.is_ok(), self.position, inventory, self.retained.unknown_null_counts, invalid_null_count,
            self.retained.requires_full_decoder,
        ))
    }

    fn bound(&self, base: usize, projects: bool) -> Option<usize> {
        if !projects { return None; }
        let alignment_copy = if step::copies_body(
            self.measure, self.retained.dense_union, self.packed || ipc_body_aligned(self.body),
        ) {
            round_upto_multiple_of_64(self.body.len()) + BLOCK_ALIGNMENT
        } else {
            0
        };
        step::projection_bound(base, self.retained.bound, alignment_copy)
    }

    fn inventory(&self) -> Position {
        Position {
            node: self.batch.nodes().map_or(0, |nodes| nodes.len()),
            buffer: self.batch.buffers().map_or(0, |buffers| buffers.len()),
            variadic: self.batch.variadicBufferCounts().map_or(0, |counts| counts.len()),
        }
    }

    fn check_buffers(&mut self, end: usize, keep: bool) -> Result<()> {
        if self.wire_error.is_some() {
            return Ok(());
        }
        let Some(buffers) = self.batch.buffers() else {
            return Ok(());
        };
        for index in self.checked_buffers..end {
            self.checked_buffers = index + 1;
            let checked = decoded_buffer_span(buffers.get(index), self.body.len(), self.compressed, |start| {
                compressed_buffer_length(self.body, start)
            });
            match checked {
                Ok((span, decoded, decompresses)) => if keep { self.keep_buffer(span, decoded, decompresses)?; },
                Err(error) => {
                    self.wire_error = Some(error);
                    break;
                }
            }
        }
        Ok(())
    }

    fn keep_buffer(&mut self, span: Range<usize>, decoded: usize, decompresses: bool) -> Result<()> {
        self.decompresses |= decompresses;
        if !span.is_empty() {
            let padded = buffer_allocation(span.len()).ok_or_else(|| invalid("Arrow buffer exceeds addressable memory"))?;
            self.retained.packed_body = allocation_add(self.retained.packed_body, padded)?;
        }
        if self.measure {
            self.retained.bound = allocation_add(self.retained.bound, addressable(kept_buffer_bound(decoded, decompresses))?)?;
        }
        if self.lz4 && decompresses {
            self.retained.frames.push(
                Lz4Frame { bytes: within(self.body, span.start + 8..span.end)?, expected: decoded },
                self.allow_growth,
            );
        }
        Ok(())
    }

    fn field(&mut self, field: &FieldRef, selection: Selection<'_>) -> Result<()> {
        if self.wire_error.is_some() {
            return Ok(());
        }
        let keep = selection.keeps();
        let start = self.position;
        let node = self.take_node(keep)?;
        let shape = ColumnShape::of(field.data_type())?;
        self.take_buffers(shape, start, keep)?;
        if self.wire_error.is_some() {
            return Ok(());
        }
        if keep {
            self.keep_column(field, shape, node.length() as usize, start)?;
        }
        let physical = match field.data_type() {
            DataType::Dictionary(key, _) => key.as_ref(),
            data_type => data_type,
        };
        self.children(physical, selection, keep)
    }

    fn take_node(&mut self, keep: bool) -> Result<FieldNode> {
        let at = self.position.node;
        let nodes = self
            .batch
            .nodes()
            .filter(|nodes| step::has_descriptor(at, nodes.len()))
            .ok_or_else(|| invalid("Arrow schema exceeds its field-node inventory"))?;
        let node = *nodes.get(at);
        if keep {
            if step::null_count_is_invalid(node.null_count()) {
                return Err(invalid("Arrow null count is below the unknown-count sentinel"));
            }
            self.retained.unknown_null_counts |= step::null_count_is_unknown(node.null_count());
        }
        self.position.node += 1;
        Ok(node)
    }

    /// Passes the own buffers of a column that begins at `start`.
    fn take_buffers(&mut self, shape: ColumnShape, start: Position, keep: bool) -> Result<()> {
        let further = if matches!(shape, ColumnShape::Views) { self.take_variadic(start.variadic, keep)? } else { 0 };
        let buffers = shape.buffers(self.version < MetadataVersion::V5, further).ok_or_else(view_overflow)?;
        let end = step::buffer_end(start.buffer, buffers).ok_or_else(|| invalid("Arrow buffer-count overflow"))?;
        if !step::has_buffers(end, self.batch.buffers().map(|buffers| buffers.len())) {
            return Err(invalid("Arrow schema exceeds its buffer inventory"));
        }
        self.position.buffer = end;
        self.check_buffers(end, keep)
    }

    /// How many further buffers a column of views has.
    fn take_variadic(&mut self, at: usize, keep: bool) -> Result<usize> {
        let counts = self
            .batch
            .variadicBufferCounts()
            .filter(|counts| step::has_descriptor(at, counts.len()))
            .ok_or_else(|| invalid("Arrow view exceeds its variadic inventory"))?;
        self.position.variadic += 1;
        // Arrow queues the original counts even for a top-level field it skips.
        self.retained.native_incompatible |= !keep;
        usize::try_from(counts.get(at)).map_err(|_| view_overflow())
    }

    /// Keeps the own descriptors of a column, from `start` to where the walk stands.
    fn keep_column(&mut self, field: &FieldRef, shape: ColumnShape, rows: usize, start: Position) -> Result<()> {
        self.retained.dense_union |= matches!(shape, ColumnShape::DenseUnion);
        self.retained.requires_full_decoder |= matches!(field.data_type(), DataType::Dictionary(..));
        if self.measure {
            self.retained.bound = allocation_add(self.retained.bound, column_bound(field, rows)?)?;
        }
        let end = self.position;
        if let Some(last) = self.retained.spans.last_mut().filter(|last| step::continues(last.end, start)) {
            last.end = end;
        } else {
            self.retained.spans.push(DescriptorSpan { start, end }, self.allow_growth);
        }
        self.retained.selected = step::kept_with(self.retained.selected, start, end);
        Ok(())
    }

    fn children(&mut self, physical: &DataType, selection: Selection<'_>, keep: bool) -> Result<()> {
        match physical {
            DataType::Struct(fields) => {
                for (index, field) in fields.iter().enumerate() {
                    self.child(selection, keep, index, field)?;
                }
            }
            DataType::Union(fields, _) => {
                for (index, (_, field)) in fields.iter().enumerate() {
                    self.child(selection, keep, index, field)?;
                }
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::Map(field, _)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field) => self.child(selection, keep, 0, field)?,
            DataType::RunEndEncoded(ends, values) => {
                self.child(selection, keep, 0, ends)?;
                self.child(selection, keep, 1, values)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn child(&mut self, selection: Selection<'_>, keep: bool, index: usize, field: &FieldRef) -> Result<()> {
        let child = selection.child(index, field)?;
        self.retained.nested = step::narrows(self.retained.nested, keep, child.keeps());
        self.field(field, child)
    }
}

#[cfg(test)]
#[test]
fn fts_arrow_projection_keeps_event_headers_and_only_selected_put_fields() {
    use crate::{event::{PutText, StoredEvent, StoredOperation}, batch::{EventBatch, build_event_batch}, ipc::PageDecoder};
    use rtdb_ipc::write_file;
    use {rtdb_value::{time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{logical::{LogicalType, RunEndWidth, ScalarType}, ordered::StructFields, value::Value}};

    let event = |id, operation| StoredEvent {
        position: None, origin: None, entity_key: None, iid: doc_iid(id),
        system_from: Timestamp(id), commit_position: 0, valid_time: Interval::ALL, operation, recency: None,
    };
    let events = [
        event(8, StoredOperation::Put(StructFields::from([
            ("payload".into(), Value::Utf8("large value".repeat(8192))),
            ("body".into(), Value::Utf8("search text".into())),
        ]))),
        event(9, StoredOperation::DELETE),
    ];
    let utf8 = LogicalType::Scalar(ScalarType::Utf8);
    let put_fields = StructFields::from([("body".into(), utf8.clone()), ("payload".into(), utf8)]);
    let batch = build_event_batch(&events, Some(put_fields), Some(RunEndWidth::I32)).unwrap();
    let file = write_file(&batch.schema(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let tail = file.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(file[tail..].try_into().unwrap()).unwrap();
    let decoder = PageDecoder::from_footer(&file[footer..tail], footer as u64, None).unwrap();
    let range = decoder.page_range(0).unwrap();
    let bytes = Buffer::from(file[range.start as usize..range.end as usize].to_vec());
    let full = EventBatch::new(decoder.decode_page(0, bytes.clone()).unwrap()).unwrap();
    let projected = EventBatch::new(decoder.decode_event_page(0, bytes.clone(), &["body".into()]).unwrap()).unwrap();
    let headers = EventBatch::new(decoder.decode_event_page(0, bytes, &[]).unwrap()).unwrap();
    for row in 0..events.len() {
        assert_eq!(full.header(row).unwrap(), projected.header(row).unwrap());
        assert_eq!(full.header(row).unwrap(), headers.header(row).unwrap());
    }
    let row = projected.borrow_event(0).unwrap();
    assert!(matches!(row.put_text("body").unwrap(), PutText::Utf8("search text")));
    assert!(matches!(row.put_text("payload").unwrap(), PutText::Missing));
    assert!(matches!(headers.borrow_event(0).unwrap().put_text("body").unwrap(), PutText::Missing));
}

#[cfg(test)]
mod tests {
    use rtdb_arrow_ipc::{compression::CompressionCodec, writer::CompressionContext};

    use arrow_array::Int64Array;
    use arrow_schema::Field;

    use super::*;

    #[test]
    fn the_first_column_keeps_all_its_descriptors() {
        let start = Position { node: 0, buffer: 0, variadic: 0 };
        let end = Position { node: 1, buffer: 3, variadic: 1 };
        assert_eq!(step::kept_with(Position::default(), start, end), end);
    }

    fn metadata(nodes: &[FieldNode], buffers: &[rtdb_arrow_ipc::Buffer], compressed: bool) -> Vec<u8> {
        let mut builder = FlatBufferBuilder::new();
        let nodes = rtdb_arrow_ipc::create_struct_vector(&mut builder, nodes);
        let buffers = rtdb_arrow_ipc::create_struct_vector(&mut builder, buffers);
        let compression = compressed.then(|| {
            rtdb_arrow_ipc::BodyCompression::create(
                &mut builder,
                &rtdb_arrow_ipc::BodyCompressionArgs {
                    codec: rtdb_arrow_ipc::CompressionType::LZ4_FRAME,
                    method: rtdb_arrow_ipc::BodyCompressionMethod::BUFFER,
                },
            )
        });
        let batch = rtdb_arrow_ipc::RecordBatch::create(
            &mut builder,
            &rtdb_arrow_ipc::RecordBatchArgs {
                length: 1,
                nodes: Some(nodes),
                buffers: Some(buffers),
                compression,
                variadicBufferCounts: None,
            },
        );
        builder.finish(batch, None);
        builder.finished_data().to_vec()
    }

    #[test]
    fn native_iid_projection_skips_a_nested_column_and_keeps_the_body_allocation() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("omitted", DataType::Struct(vec![Field::new("value", DataType::Int64, false)].into()), false),
            Field::new("_iid", DataType::Int64, false),
        ]));
        let descriptors = metadata(
            &[FieldNode::new(1, 0); 3],
            &[
                rtdb_arrow_ipc::Buffer::new(0, 0),
                rtdb_arrow_ipc::Buffer::new(0, 0),
                rtdb_arrow_ipc::Buffer::new(0, 0),
                rtdb_arrow_ipc::Buffer::new(0, 0),
                rtdb_arrow_ipc::Buffer::new(0, 8),
            ],
            false,
        );
        let batch = rtdb_arrow_ipc::root_as_record_batch(&descriptors).unwrap();
        let body = Buffer::from_vec(vec![19_i64]);
        let source = body.as_ptr();
        let plan = prepare(
            &body,
            batch,
            &schema,
            MetadataVersion::V5,
            |_, field| PageProjection::Iid.field(field),
            Preparation::Measure,
            |_| Ok(()),
        )
        .unwrap()
        .unwrap();
        let page = plan.decode(true, &schema, Some(&[1]), |_| panic!("native projection"), None).unwrap();
        drop(plan);
        drop(body);
        assert_eq!(page.schema(), Arc::new(schema.project(&[1]).unwrap()));
        let selected = page.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(selected.value(0), 19);
        assert_eq!(selected.values().as_ptr().cast::<u8>(), source);
    }

    #[test]
    fn invalid_skipped_descriptors_precede_projected_layout_fallback() {
        let schema = Schema::new(vec![
            Field::new("_iid", DataType::Int64, false),
            Field::new("omitted", DataType::Int64, false),
        ]);
        let body = Buffer::from(Vec::from((-2_i64).to_le_bytes()));
        let cases = [
            (-1, 8, 8, false, invalid(usize::try_from(-1_i64).unwrap_err())),
            (1, -1, 1, false, invalid(rtdb_ipc::admission::NOT_A_COUNT)),
            (1, 8, 1, false, invalid("Arrow buffer exceeds its message body")),
            (1, 0, 7, true, invalid("Compressed Arrow buffer has no length")),
            (1, 0, 8, true, invalid(rtdb_ipc::admission::NOT_A_COUNT)),
        ];
        for (skipped_rows, offset, length, compressed, expected) in cases {
            let descriptors = metadata(
                &[FieldNode::new(1, -1), FieldNode::new(skipped_rows, 0)],
                &[
                    rtdb_arrow_ipc::Buffer::new(0, 0),
                    rtdb_arrow_ipc::Buffer::new(0, 0),
                    rtdb_arrow_ipc::Buffer::new(0, 0),
                    rtdb_arrow_ipc::Buffer::new(offset, length),
                ],
                compressed,
            );
            let batch = rtdb_arrow_ipc::root_as_record_batch(&descriptors).unwrap();
            let result = prepare::<()>(
                &body,
                batch,
                &schema,
                MetadataVersion::V5,
                |_, field| PageProjection::Iid.field(field),
                Preparation::Measure,
                |_| panic!("invalid descriptors must fail before admission"),
            );
            assert_eq!(result.err(), Some(expected));
        }
    }

    #[test]
    fn projection_charges_alignment_and_tracks_frames_only_until_prepared() {
        let descriptors = metadata(&[], &[], true);
        let batch = rtdb_arrow_ipc::root_as_record_batch(&descriptors).unwrap();
        assert!(Preparation::Measure.tracks_frames(batch));
        assert!(Preparation::ReadPage.tracks_frames(batch));
        assert!(!Preparation::ReadPreparedFile.tracks_frames(batch));
        assert_eq!(step::projection_bound(7, 9, usize::MAX - 16), Some(usize::MAX));
        assert_eq!(step::projection_bound(7, 9, usize::MAX - 15), None);
        assert_eq!(step::projection_bound(usize::MAX, 1, 0), None);
    }

    #[test]
    fn only_selected_compressed_frames_use_lz4_workspace_and_length_validation() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("omitted", DataType::Int64, false),
            Field::new("_iid", DataType::Int64, false),
        ]));
        let mut frame = Vec::new();
        CompressionCodec::Lz4Frame.compress(&19_i64.to_le_bytes(), &mut frame, &mut CompressionContext::default()).unwrap();
        for declared in [-1_i64, 8, 7] {
            let mut bytes = Vec::from(1_i64.to_le_bytes());
            bytes.extend(declared.to_le_bytes());
            if declared == -1 {
                bytes.extend(19_i64.to_le_bytes());
            } else {
                bytes.extend(&frame);
            }
            let body = Buffer::from(bytes);
            let descriptors = metadata(
                &[FieldNode::new(1, 0); 2],
                &[
                    rtdb_arrow_ipc::Buffer::new(0, 0),
                    rtdb_arrow_ipc::Buffer::new(0, 8),
                    rtdb_arrow_ipc::Buffer::new(8, 0),
                    rtdb_arrow_ipc::Buffer::new(8, (body.len() - 8) as i64),
                ],
                true,
            );
            let batch = rtdb_arrow_ipc::root_as_record_batch(&descriptors).unwrap();
            let plan = prepare(
                &body,
                batch,
                &schema,
                MetadataVersion::V5,
                |_, field| PageProjection::Iid.field(field),
                Preparation::Measure,
                |_| Ok(()),
            )
            .unwrap()
            .unwrap();
            assert_eq!(plan.workspace, if declared == -1 { 0 } else { 64 << 20 });
            let page = plan.decode(true, &schema, Some(&[1]), |_| panic!("native projection"), None);
            if declared == 7 {
                assert_eq!(page.unwrap_err(), invalid("LZ4 data exceeds its declared Arrow buffer length"));
            } else {
                assert_eq!(page.unwrap().column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 19);
            }
        }
    }
}

/// A test row's iid: a fixed digest of its integer id, spread as keyed iids are.
#[cfg(test)]
fn doc_iid(id: i64) -> rtdb_storage_encoding::id::Iid {
    use sha2::Digest;
    rtdb_storage_encoding::id::Iid(sha2::Sha256::digest(id.to_be_bytes())[..16].try_into().expect("sixteen bytes"))
}
