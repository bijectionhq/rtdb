use std::{borrow::Borrow, collections::{HashMap, HashSet}, ops::Range, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeListArray, ListArray, NullArray, StringArray, StructArray, UnionArray,
    builder::{Int32Builder, StringBuilder},
};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_columnar::{CellReadCheck, MemoryBudget, MemoryReservation, copy_selected_cells, read_execution_value, read_execution_value_as};
use rtdb_query_cursor::{OwnedPage, OwnedRow, PageBuilder};
use rtdb_types::{ListKind, LogicalType, Result, ScalarType, Timestamp, Value};

use crate::{
    BatchWork, PackedFloatColumn, PredicateSelection, ProbeRuns, ProbeRunSpans, apply,
    can_interleave_layout, compact_arrow_rows, flat, float_vector_kind, invalid, nested_layout,
    pack_float_vectors, readable_numeric_union, scalar_layout, size_error, window,
};

/// One output field of a page.
pub enum Column {
    /// Cells read through the source field and the put child's logical type, exactly as a row read takes them.
    Arrow { array: ArrayRef, field: Arc<ArrowField>, logical: Option<LogicalType> },
    Selected(SelectedColumn),
    /// Cells materialised by an operator.
    Values(Vec<Value>),
}

pub type ArrowVector = (ArrayRef, Arc<ArrowField>, Option<LogicalType>);
pub type StoredVector = (ArrayRef, Arc<ArrowField>, Option<LogicalType>, Option<Arc<MemoryReservation>>);
type FragmentVector<'a> = (&'a ArrayRef, &'a Arc<ArrowField>, &'a Option<LogicalType>, &'a Arc<MemoryReservation>);

#[derive(Clone, Copy)]
pub struct FundedArrowCell<'a> {
    pub array: &'a ArrayRef,
    pub field: &'a Arc<ArrowField>,
    pub logical: Option<&'a LogicalType>,
    pub owner: &'a Arc<MemoryReservation>,
    pub row: usize,
}

#[derive(Clone)]
pub struct SelectedColumn {
    pub sources: Arc<Vec<Option<StoredVector>>>,
    pub cells: SelectedRows,
}

#[derive(Clone)]
pub enum SelectedRows {
    Picks(Arc<Vec<(usize, usize)>>),
    Span(Range<usize>),
    Apply(apply::ApplySelection),
    Expanded {
        expansion: RowExpansion,
        rows: Range<usize>,
        input: Option<Arc<ExpansionInput>>,
    },
}

pub struct ExpansionInput {
    rows: SelectedRows,
    owner: Arc<MemoryReservation>,
}

#[derive(Clone)]
struct JoinProbeRows<'a> {
    spans: ProbeRunSpans<'a>,
    input: Option<&'a ExpansionInput>,
    current: std::iter::RepeatN<Option<(usize, usize)>>,
}

impl Iterator for JoinProbeRows<'_> {
    type Item = Option<(usize, usize)>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(cell) = self.current.next() { return Some(cell); }
        let (row, count) = self.spans.next()?;
        let cell = self.input.map_or(Some((0, row)), |input| input.rows.get(row));
        self.current = std::iter::repeat_n(cell, count - 1);
        Some(cell)
    }
}

#[derive(Clone)]
pub enum RowExpansion {
    ApplyOuter(Arc<apply::ApplySpans>),
    RepeatEach(usize),
    RepeatPage(usize),
    JoinProbe(Arc<ProbeRuns>),
    PageSpans(Arc<PageSpans>),
    WindowSpans(Arc<window::WindowSpans>),
    UnnestParents(Arc<UnnestRows>),
    UnnestGroups(Arc<UnnestRows>),
    UnnestChildren(Arc<UnnestRows>),
}

impl RowExpansion {
    pub fn get(&self, row: usize) -> (usize, usize) {
        match self {
            Self::ApplyOuter(spans) => (0, spans.outer(row)),
            Self::RepeatEach(width) => (0, row / width),
            Self::RepeatPage(width) => (0, row % width),
            Self::JoinProbe(runs) => (0, runs.input_row(row)),
            Self::PageSpans(spans) => spans.position(row),
            Self::WindowSpans(spans) => spans.position(row),
            Self::UnnestParents(runs) => (0, runs.groups[runs.group_at(row)].parent),
            Self::UnnestGroups(runs) => (0, runs.group_at(row)),
            Self::UnnestChildren(runs) => {
                let group = runs.group_at(row);
                runs.groups[group].child.map_or((0, 0), |(source, start)| {
                    (source, start + (row - runs.group_start(group)))
                })
            }
        }
    }

    pub fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        let (source, start) = self.get(rows.start);
        match self {
            Self::ApplyOuter(spans) => return spans.outer_range(rows).map(|rows| (0, rows)),
            Self::RepeatEach(1) => {}
            Self::RepeatPage(width) if rows.len() <= width - start => {}
            Self::JoinProbe(runs) if runs.contiguous(&rows) => {}
            Self::PageSpans(spans) if rows.end <= spans.ends[source] => {}
            Self::WindowSpans(spans) if spans.contains(source, rows.end) => {}
            Self::UnnestChildren(runs) if source != 0 => {
                let first = runs.group_at(rows.start);
                let last = runs.group_at(rows.end - 1);
                for group in first + 1..=last {
                    let offset = runs.group_start(group) - rows.start;
                    if runs.groups[group].child != Some((source, start.checked_add(offset)?)) { return None; }
                }
            }
            _ if rows.len() == 1 => {}
            _ => return None,
        }
        Some((source, start..start.checked_add(rows.len())?))
    }

    fn owner(&self) -> Option<&Arc<MemoryReservation>> {
        match self {
            Self::ApplyOuter(spans) => Some(spans.reservation()),
            Self::PageSpans(spans) => Some(&spans.reservation),
            Self::WindowSpans(spans) => Some(spans.reservation()),
            Self::UnnestParents(runs) | Self::UnnestGroups(runs) | Self::UnnestChildren(runs) => Some(&runs.reservation),
            Self::JoinProbe(runs) => runs.owner(),
            Self::RepeatEach(_) | Self::RepeatPage(_) => None,
        }
    }
}

pub struct PageSpans {
    ends: Vec<usize>,
    reservation: Arc<MemoryReservation>,
}

impl PageSpans {
    fn position(&self, row: usize) -> (usize, usize) {
        let page = self.ends.partition_point(|&end| end <= row);
        let start = page.checked_sub(1).map_or(0, |previous| self.ends[previous]);
        (page, row - start)
    }
}

struct UnnestGroup {
    end: usize,
    parent: usize,
    child: Option<(usize, usize)>,
    ordinal_start: usize,
}

pub struct UnnestRows {
    groups: Vec<UnnestGroup>,
    reservation: Arc<MemoryReservation>,
}

impl UnnestRows {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { groups: Vec::new(), reservation: memory.reserve(256)? })
    }

    pub fn push(&mut self, parent: usize, child: Option<(usize, Range<usize>)>, ordinality: bool,
        memory: &Arc<MemoryBudget>) -> Result<()> {
        if ordinality && child.as_ref().is_some_and(|(_, rows)| i32::try_from(rows.len()).is_err()) {
            return Err(invalid("ordinality-overflow", "List ordinal exceeds signed32 bits"));
        }
        self.push_run(parent, child, 0, memory)
    }

    fn push_run(&mut self, parent: usize, child: Option<(usize, Range<usize>)>, ordinal_start: usize,
        memory: &Arc<MemoryBudget>) -> Result<()> {
        let count = child.as_ref().map_or(1, |(_, rows)| rows.len());
        let end = self.len().checked_add(count).ok_or_else(size_error)?;
        if self.groups.len() == self.groups.capacity() {
            let capacity = self.groups.capacity().checked_mul(2).ok_or_else(size_error)?.max(1);
            let bytes = capacity.checked_mul(size_of::<UnnestGroup>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            let reservation = memory.reserve(bytes)?;
            self.groups.reserve_exact(capacity - self.groups.len());
            self.reservation = reservation;
        }
        self.groups.push(UnnestGroup { end, parent, child: child.map(|(source, rows)| (source, rows.start)), ordinal_start });
        Ok(())
    }

    pub fn len(&self) -> usize { self.groups.last().map_or(0, |group| group.end) }

    pub fn group_count(&self) -> usize { self.groups.len() }

    fn group_at(&self, row: usize) -> usize { self.groups.partition_point(|group| group.end <= row) }

    fn group_start(&self, group: usize) -> usize {
        group.checked_sub(1).map_or(0, |prev| self.groups[prev].end)
    }

    pub fn candidate_window(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let first_group = self.group_at(rows.start);
        let mut window = Self::new(memory)?;
        let mut group_start = self.group_start(first_group);
        for group in &self.groups[first_group..] {
            let start = rows.start.max(group_start) - group_start;
            let end = rows.end.min(group.end) - group_start;
            let (source, child_start) = group.child.expect("Candidate runs contain real list elements");
            window.push_run(group.parent, Some((source, child_start + start..child_start + end)),
                group.ordinal_start + start, memory)?;
            if group.end >= rows.end { break; }
            group_start = group.end;
        }
        Ok(Arc::new(window))
    }

    pub fn fill_unmatched_until(&mut self, end: usize, context: &dyn BatchWork) -> Result<()> {
        let start = self.groups.last().map_or(0, |last| last.parent + 1);
        for parent in start..end {
            context.check_cancelled_at(parent)?;
            self.push_run(parent, None, 0, context.memory())?;
        }
        Ok(())
    }

    pub fn append_survivors(&mut self, candidates: &Self, selection: &PredicateSelection,
        context: &dyn BatchWork) -> Result<()> {
        let mut selected = selection.mask().values().set_slices().peekable();
        for (index, group) in candidates.groups.iter().enumerate() {
            let group_start = candidates.group_start(index);
            loop {
                let Some(&(start, end)) = selected.peek() else { return Ok(()); };
                if start >= group.end { break; }
                let start = start.max(group_start) - group_start;
                let stop = end.min(group.end) - group_start;
                let (source, child_start) = group.child.expect("Candidate runs contain real list elements");
                self.fill_unmatched_until(group.parent, context)?;
                self.push_surviving_run(group.parent, source, child_start + start..child_start + stop,
                    group.ordinal_start + start, context.memory())?;
                if end > group.end { break; }
                let _ = selected.next();
            }
        }
        Ok(())
    }

    fn push_surviving_run(&mut self, parent: usize, source: usize, child: Range<usize>, ordinal_start: usize,
        memory: &Arc<MemoryBudget>) -> Result<()> {
        let previous_len = self.len() - self.group_start(self.groups.len().saturating_sub(1));
        if let Some(previous) = self.groups.last_mut()
            && previous.parent == parent
            && previous.child.is_some_and(|(previous_source, start)| previous_source == source && start + previous_len == child.start)
            && previous.ordinal_start + previous_len == ordinal_start
        {
            previous.end = previous.end.checked_add(child.len()).ok_or_else(size_error)?;
            return Ok(());
        }
        self.push_run(parent, Some((source, child)), ordinal_start, memory)
    }
}


#[derive(Default)]
pub struct FilteredUnnestCounts {
    pub candidates: u64,
    pub survivors: u64,
}

pub struct UnnestExpansion {
    pub runs: Arc<UnnestRows>,
    sources: Arc<Vec<Option<StoredVector>>>,
    custody: Arc<MemoryReservation>,
}

impl UnnestExpansion {
    fn elements(&self, runs: &Arc<UnnestRows>) -> Column {
        let cells = SelectedRows::Expanded {
            expansion: RowExpansion::UnnestChildren(Arc::clone(runs)), rows: 0..runs.len(), input: None,
        };
        Column::Selected(SelectedColumn { sources: Arc::clone(&self.sources), cells })
    }
}

impl SelectedRows {
    pub fn len(&self) -> usize {
        match self {
            Self::Picks(cells) => cells.len(),
            Self::Span(rows) | Self::Expanded { rows, .. } => rows.len(),
            Self::Apply(selection) => selection.len(),
        }
    }

    pub fn get(&self, row: usize) -> Option<(usize, usize)> {
        match self {
            Self::Picks(cells) => cells.get(row).copied(),
            Self::Span(rows) => (row < rows.len()).then(|| (0, rows.start + row)),
            Self::Apply(selection) => selection.get(row),
            Self::Expanded { expansion, rows, input } => {
                if row >= rows.len() { return None; }
                let cell = expansion.get(rows.start + row);
                input.as_ref().map_or(Some(cell), |input| input.rows.get(cell.1))
            }
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let probe = self.join_probe_rows(0..self.len());
        let (picks, span, expanded, apply, window) = match self {
            Self::Picks(cells) => (cells.as_slice(), 0..0, 0..0, None, None),
            Self::Span(rows) => (&[][..], rows.clone(), 0..0, None, None),
            Self::Expanded { expansion: RowExpansion::WindowSpans(spans), rows, input: None } => {
                (&[][..], 0..0, 0..0, None, Some((spans, rows)))
            }
            Self::Expanded { expansion: RowExpansion::JoinProbe(_), .. } => (&[][..], 0..0, 0..0, None, None),
            Self::Expanded { rows, .. } => (&[][..], 0..0, 0..rows.len(), None, None),
            Self::Apply(selection) => (&[][..], 0..0, 0..0, Some(selection), None),
        };
        probe.into_iter().flatten().map(|cell| cell.expect("The expansion covers the selection"))
            .chain(picks.iter().copied())
            .chain(span.map(|row| (0, row)))
            .chain(expanded.map(|row| self.get(row).expect("The expansion covers the selection")))
            .chain(apply.into_iter().flat_map(|selection| selection.iter()))
            .chain(window.into_iter().flat_map(|(spans, rows)| spans.iter(rows.clone())))
    }

    fn join_probe_rows(&self, rows: Range<usize>) -> Option<JoinProbeRows<'_>> {
        let Self::Expanded { expansion: RowExpansion::JoinProbe(runs), rows: span, input } = self else {
            return None;
        };
        Some(JoinProbeRows {
            spans: runs.spans(span.start + rows.start..span.start + rows.end),
            input: input.as_deref(),
            current: std::iter::repeat_n(None, 0),
        })
    }

    pub fn slice(&self, rows: Range<usize>) -> Self {
        match self {
            Self::Picks(cells) => Self::Picks(Arc::new(cells[rows].to_vec())),
            Self::Span(span) => Self::Span(span.start + rows.start..span.start + rows.end),
            Self::Apply(selection) => Self::Apply(selection.slice(rows)),
            Self::Expanded { expansion, rows: span, input } => Self::Expanded {
                expansion: expansion.clone(), rows: span.start + rows.start..span.start + rows.end, input: input.clone(),
            },
        }
    }

    pub fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        if rows.is_empty() || rows.end > self.len() { return None; }
        match self {
            Self::Span(span) => Some((0, span.start + rows.start..span.start + rows.end)),
            Self::Picks(cells) => {
                let (source, start) = cells[rows.start];
                let end = start.checked_add(rows.len())?;
                cells[rows].iter().copied().eq((start..end).map(|row| (source, row))).then_some((source, start..end))
            }
            Self::Apply(selection) => selection.contiguous(rows),
            Self::Expanded { expansion, rows: span, input } => {
                let (source, rows) = expansion.contiguous(span.start + rows.start..span.start + rows.end)?;
                match input { Some(input) => input.rows.contiguous(rows), None => Some((source, rows)) }
            }
        }
    }

    pub(crate) fn expansion_owners(&self) -> impl Iterator<Item = &Arc<MemoryReservation>> {
        std::iter::successors(Some(self), |rows| match *rows {
            Self::Expanded { input: Some(input), .. } => Some(&input.rows),
            _ => None,
        }).flat_map(|rows| match rows {
            Self::Expanded { expansion, input, .. } => [expansion.owner(), input.as_ref().map(|input| &input.owner)],
            _ => [None, None],
        }.into_iter().flatten().chain(match rows {
            Self::Apply(selection) => Some(selection),
            _ => None,
        }.into_iter().flat_map(|selection| selection.owners())))
    }
}

impl SelectedColumn {
    pub fn new(sources: Vec<Option<StoredVector>>, cells: Arc<Vec<(usize, usize)>>) -> Self {
        Self { sources: Arc::new(sources), cells: SelectedRows::Picks(cells) }
    }

    pub fn source(&self, row: usize) -> Result<Option<(&StoredVector, usize)>> {
        let (source, offset) = self.cells.get(row).ok_or_else(|| invalid("column-row", "Column row is outside its page"))?;
        Ok(self.sources[source].as_ref().map(|source| (source, offset)))
    }

    pub fn source_layouts(&self) -> impl Iterator<Item = (&dyn Array, &ArrowField, Option<&LogicalType>)> {
        self.sources.iter().flatten().map(|(array, field, logical, _)| (array.as_ref(), field.as_ref(), logical.as_ref()))
    }

    pub fn arrow_cells(&self) -> impl Iterator<Item = Option<(&dyn Array, &ArrowField, Option<&LogicalType>, usize)>> {
        self.cells.iter().map(|(source, row)| {
            self.sources[source].as_ref().map(|(array, field, logical, _)| {
                (array.as_ref(), field.as_ref(), logical.as_ref(), row)
            })
        })
    }

    fn select(self, selection: &PredicateSelection, span: Option<&Range<usize>>) -> Self {
        let cells = if let Some(rows) = span {
            self.cells.slice(rows.clone())
        } else {
            let mut cells = Vec::with_capacity(selection.count());
            cells.extend(selection.mask().values().set_indices().map(|row| {
                self.cells.get(row).expect("The column covers the selection")
            }));
            SelectedRows::Picks(Arc::new(cells))
        };
        Self { sources: self.sources, cells }
    }

    pub fn fragment_boundaries(&self, boundaries: &mut [bool]) {
        if self.sources.len() <= 1 || matches!(&self.cells, SelectedRows::Span(_)) { return; }
        let layout = |source: usize| self.sources[source].as_ref().map(|(_, field, logical, _)| (field, logical));
        let mut cells = self.cells.iter().map(|(source, _)| source);
        let Some(mut left) = cells.next() else { return; };
        for (boundary, right) in boundaries.iter_mut().skip(1).zip(cells) {
            if !*boundary && left != right && layout(left) != layout(right) {
                *boundary = true;
            }
            left = right;
        }
    }

    pub(crate) fn list_values(&self, name: &str, memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<ArrowField>, Arc<MemoryReservation>)> {
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::UnionFields;

        type Leg = (ArrayRef, Arc<ArrowField>, Arc<MemoryReservation>);

        fn union(name: &str, mut legs: Vec<Leg>, memory: &Arc<MemoryBudget>) -> Result<Leg> {
            if legs.len() == 1 { return Ok(legs.into_iter().next().unwrap()); }
            let rows = legs.iter().try_fold(0usize, |rows, (array, _, _)| rows.checked_add(array.len()).ok_or_else(size_error))?;
            let metadata = legs.iter().try_fold(rows.checked_mul(16).ok_or_else(size_error)?, |bytes, (_, field, _)| {
                bytes.checked_add(field.size().checked_mul(4).ok_or_else(size_error)?).ok_or_else(size_error)
            })?;
            let mut reservation = memory.reserve(metadata.checked_add(4096).ok_or_else(size_error)?)?;
            let mut tags = Vec::with_capacity(rows);
            let mut offsets = Vec::with_capacity(rows);
            let mut fields = Vec::with_capacity(legs.len());
            let mut children = Vec::with_capacity(legs.len());
            for (tag, (array, field, _)) in legs.iter().enumerate() {
                tags.extend(std::iter::repeat_n(tag as i8, array.len()));
                offsets.extend(0..i32::try_from(array.len()).map_err(|_| size_error())?);
                fields.push(Arc::new(field.as_ref().clone().with_name(format!("layout-{tag}"))));
                children.push(Arc::clone(array));
            }
            let fields = UnionFields::try_new((0..fields.len()).map(|tag| tag as i8), fields)
                .map_err(|error| invalid("column-list", error))?;
            let array: ArrayRef = Arc::new(UnionArray::try_new(fields, ScalarBuffer::from(tags), Some(ScalarBuffer::from(offsets)), children)
                .map_err(|error| invalid("column-list", error))?);
            let field = Arc::new(ArrowField::new(name, array.data_type().clone(), array.is_nullable()));
            let retained = array.get_array_memory_size().checked_add(field.size()).ok_or_else(size_error)?;
            let lease = Arc::get_mut(&mut reservation).expect("A list union owns its reservation");
            for (_, _, charge) in &mut legs {
                lease.absorb(Arc::get_mut(charge).expect("A list union owns each fragment reservation"))?;
            }
            if retained > lease.bytes() { lease.grow_to(retained)?; } else { lease.shrink_to(retained)?; }
            Ok((array, field, reservation))
        }

        let _inventory = memory.reserve(self.cells.len().checked_mul(96).ok_or_else(size_error)?)?;
        let mut boundaries = vec![false; self.cells.len()];
        self.fragment_boundaries(&mut boundaries);
        let ends = boundaries.into_iter().enumerate().filter_map(|(index, boundary)| boundary.then_some(index))
            .chain(std::iter::once(self.cells.len()));
        let mut legs = Vec::new();
        let mut start = 0;
        for end in ends {
            let ((array, field, _), charge) = self.fragment_vector(start..end, memory)?;
            let logical = rtdb_columnar::from_field(&field)?;
            let unencoded = logical.unencoded();
            let leg = if logical != unencoded {
                let target = rtdb_columnar::to_field(field.name(), &unencoded)?;
                let bound = rtdb_columnar::arrow_relayout_bound(array.as_ref(), &field, &target)?;
                let _relayout = memory.reserve(bound)?;
                let (field, array) = rtdb_columnar::relayout_arrow_column(array, &field, &target)?;
                let retained = memory.reserve(array.get_array_memory_size().checked_add(field.size()).ok_or_else(size_error)?)?;
                (array, Arc::new(field), retained)
            } else {
                (array, field, charge)
            };
            legs.push(leg);
            start = end;
        }
        const FAN_OUT: usize = 128;
        while legs.len() > FAN_OUT {
            let mut children = legs.into_iter();
            legs = Vec::new();
            while children.len() != 0 {
                legs.push(union(name, children.by_ref().take(FAN_OUT).collect(), memory)?);
            }
        }
        union(name, legs, memory)
    }

    pub fn fragment_source(&self, rows: Range<usize>) -> Option<(ArrowVector, Range<usize>)> {
        let ((array, field, logical, _), rows) = self.contiguous_source(rows)?;
        Some(((Arc::clone(array), Arc::clone(field), logical.clone()), rows))
    }

    pub fn contiguous_source(&self, rows: Range<usize>) -> Option<(&StoredVector, Range<usize>)> {
        let (source, span) = self.cells.contiguous(rows)?;
        let vector = self.sources.get(source)?.as_ref()?;
        (span.end <= vector.0.len()).then_some((vector, span))
    }

    pub fn fragment_vector(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>)
        -> Result<(ArrowVector, Arc<MemoryReservation>)> {
        self.uniform_fragment_vector(rows, memory)?.ok_or_else(|| invalid("fragment-layout", "Fragment rows differ in layout"))
    }

    /// As `fragment_vector`, `Ok(None)` where the rows' sources differ in layout.
    pub fn uniform_fragment_vector(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrowVector, Arc<MemoryReservation>)>> {
        let layout = |source: usize| self.sources[source].as_ref().map(|(_, field, logical, _)| (field, logical));
        let mut probe = self.cells.join_probe_rows(rows.clone());
        let cells = rows.clone().map(move |row| {
            match &mut probe {
                Some(probe) => probe.next().flatten(),
                None => self.cells.get(row),
            }.expect("A fragment has this row")
        });
        if let Some((first, _)) = cells.clone().next()
            && cells.clone().any(|(source, _)| layout(source) != layout(first)) {
            return Ok(None);
        }
        let first = cells.clone().next().and_then(|(source, _)| self.sources[source].as_ref());
        let Some((_, field, logical, _)) = first else {
            let name = self.sources.iter().flatten().next().map_or("", |(_, field, ..)| field.name());
            let array = Arc::new(arrow_array::NullArray::new(rows.len())) as ArrayRef;
            let field = Arc::new(ArrowField::new(name, DataType::Null, true));
            let reservation = memory.reserve(array.get_array_memory_size())?;
            return Ok(Some(((array, field, Some(LogicalType::Null)), reservation)));
        };

        let sources = self.sources.len().min(cells.len());
        let base = sources.checked_mul(64)
            .and_then(|bytes| field.size().checked_mul(8).and_then(|schema| bytes.checked_add(schema)))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let bound = cells.clone().try_fold(base, |bytes, (source, row)| {
            let (array, field, ..) = self.sources[source].as_ref().ok_or_else(|| invalid("fragment-layout", "Fragment rows differ in layout"))?;
            rtdb_columnar::estimate_copy_cell_bytes(field, array.as_ref(), row)?.checked_mul(4)
                .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
        })?;
        let mut reservation = memory.reserve(bound)?;
        let mut inputs = Vec::with_capacity(sources);
        let mut positions = HashMap::with_capacity(sources);
        let mut picks = Vec::with_capacity(cells.len());
        for (source, row) in cells {
            let position = *positions.entry(source).or_insert_with(|| {
                let (array, ..) = self.sources[source].as_ref().expect("The selection was checked");
                let position = inputs.len();
                inputs.push(array.as_ref());
                position
            });
            picks.push((position, row));
        }
        let output = copy_selected_cells(&inputs, &picks)?;
        let lease = Arc::get_mut(&mut reservation).expect("A fragment vector owns its reservation");
        lease.shrink_to(output.get_array_memory_size())?;
        Ok(Some(((output, Arc::clone(field), logical.clone()), reservation)))
    }

    pub fn null_test(&self, is_null: bool) -> Option<Vec<Option<bool>>> {
        if !self.sources.iter().flatten().all(|(_, field, logical, _)| logical.as_ref().is_some_and(|ty| stable_read_layout(ty, field))) {
            return None;
        }
        self.arrow_cells().map(|cell| {
            let null = match cell {
                Some((array, field, _, row)) => arrow_cell_is_null(field, array, row)?,
                None => true,
            };
            Some(Some(null == is_null))
        }).collect()
    }
}

pub fn arrow_cell_is_null(field: &ArrowField, array: &dyn Array, row: usize) -> Option<bool> {
    match field.data_type() {
        DataType::Null => field.is_nullable().then_some(true),
        DataType::Union(fields, arrow_schema::UnionMode::Dense) => {
            let union = array.as_any().downcast_ref::<UnionArray>()?;
            let id = union.type_id(row);
            let child = fields.iter().find_map(|(tag, field)| (tag == id).then_some(field))?;
            arrow_cell_is_null(child, union.child(id).as_ref(), union.value_offset(row))
        }
        _ => Some(array.is_null(row)),
    }
}

fn arrow_value(array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>, row: usize) -> Result<Value> {
    let value = match logical {
        Some(logical) => read_execution_value_as(logical, field, array, row)?,
        None => read_execution_value(field, array, row)?,
    };
    Ok(if matches!(value, Value::Undefined) { Value::Null } else { value })
}

fn arrow_value_bound(array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>, row: usize) -> Result<usize> {
    if logical.is_some() { rtdb_columnar::estimate_read_cell_bytes(field, array, row) }
    else { rtdb_columnar::estimate_read_value_bytes(field, array, row) }
}

impl Column {
    pub fn borrow_plain_arrow(array: &ArrayRef, field: &Arc<ArrowField>) -> Self {
        let logical = match field.data_type() {
            DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary
            | DataType::Date32 | DataType::Timestamp(_, _) | DataType::Null if field.metadata().is_empty() => {
                rtdb_columnar::from_field(field).ok().filter(|ty| *ty != LogicalType::Nothing)
            }
            _ => None,
        };
        Self::Arrow { array: Arc::clone(array), field: Arc::clone(field), logical }
    }

    pub fn funded_arrow_cell<'a>(&'a self, row: usize, owner: &'a Arc<MemoryReservation>)
        -> Option<Option<FundedArrowCell<'a>>> {
        match self {
            Self::Arrow { array, field, logical } => Some(Some(FundedArrowCell { array, field, logical: logical.as_ref(), owner, row })),
            Self::Selected(column) => Some(column.source(row).ok()?.map(|((array, field, logical, custody), row)| {
                FundedArrowCell { array, field, logical: logical.as_ref(), owner: custody.as_ref().unwrap_or(owner), row }
            })),
            Self::Values(_) => None,
        }
    }

    pub fn arrow_cell(&self, row: usize) -> Option<Option<(&dyn Array, &ArrowField, Option<&LogicalType>, usize)>> {
        match self {
            Self::Arrow { array, field, logical } => Some(Some((array.as_ref(), field, logical.as_ref(), row))),
            Self::Selected(column) => Some(column.source(row).ok()?.map(|((array, field, logical, _), offset)| {
                (array.as_ref(), field.as_ref(), logical.as_ref(), offset)
            })),
            Self::Values(_) => None,
        }
    }

    pub fn validate_readable_cell(&self, row: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        if let Some(Some((array, field, logical, offset))) = self.arrow_cell(row) {
            admit_cell_read(field, array, logical, offset, memory)?;
        }
        Ok(())
    }

    pub fn null_at(&self, row: usize) -> Option<bool> {
        match self {
            Self::Values(values) => values.get(row).map(|value| matches!(value, Value::Null | Value::Undefined)),
            column => match column.arrow_cell(row)? {
                Some((array, field, Some(logical), offset)) if stable_read_layout(logical, field) => arrow_cell_is_null(field, array, offset),
                None => Some(true),
                _ => None,
            },
        }
    }

    pub fn execution_value(&self, row: usize, admit_dates: bool) -> Result<Value> {
        let mut value = self.value(row)?;
        if admit_dates { value.admit_expression_dates()?; }
        Ok(value)
    }

    pub fn value(&self, row: usize) -> Result<Value> {
        match self {
            Self::Arrow { array, field, logical } => arrow_value(array.as_ref(), field, logical.as_ref(), row),
            Self::Selected(column) => column.source(row)?.map_or(Ok(Value::Null), |((array, field, logical, _), offset)| {
                arrow_value(array.as_ref(), field, logical.as_ref(), offset)
            }),
            Self::Values(values) => values.get(row).cloned().ok_or_else(|| invalid("column-row", "Column row is outside its page")),
        }
    }
    pub fn bound(&self, row: usize) -> Result<usize> {
        match self {
            Self::Arrow { array, field, logical } => arrow_value_bound(array.as_ref(), field, logical.as_ref(), row),
            Self::Selected(column) => column.source(row)?.map_or(Ok(std::mem::size_of::<Value>()), |((array, field, logical, _), offset)| {
                arrow_value_bound(array.as_ref(), field, logical.as_ref(), offset)
            }),
            Self::Values(values) => values.get(row).map_or(Ok(0), |value| value.retained_bytes().map(|bytes| bytes.saturating_add(std::mem::size_of::<Value>()))),
        }
    }
    pub fn retained_bytes(&self) -> Result<usize> {
        match self {
            Self::Arrow { array, .. } => Ok(array.get_array_memory_size()),
            Self::Selected(column) => {
                let cells = match &column.cells {
                    SelectedRows::Picks(cells) => cells.capacity().checked_mul(std::mem::size_of::<(usize, usize)>()).ok_or_else(size_error)?,
                    SelectedRows::Span(_) | SelectedRows::Expanded { .. } => 0,
                    SelectedRows::Apply(selection) => selection.retained_bytes()?,
                };
                let sources = column.sources.capacity().checked_mul(std::mem::size_of::<Option<StoredVector>>()).ok_or_else(size_error)?;
                let base = cells.checked_add(sources).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
                column.sources.iter().flatten().try_fold(base, |bytes, (array, _, logical, owner)| {
                    let owned = if owner.is_none() { array.get_array_memory_size() } else { 0 };
                    let metadata = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
                    bytes.checked_add(owned).and_then(|bytes| bytes.checked_add(metadata)).ok_or_else(size_error)
                })
            }
            Self::Values(values) => values.iter().try_fold(values.capacity().saturating_mul(std::mem::size_of::<Value>()), |bytes, value| bytes.checked_add(value.retained_bytes()?).ok_or_else(size_error)),
        }
    }
}

/// A page of columns sharing one row count, charged for every column it retains.
pub struct ColumnBatch {
    pub columns: Vec<Column>,
    pub len: usize,
    reservation: Arc<MemoryReservation>,
    appended: Vec<Arc<MemoryReservation>>,
}

impl ColumnBatch {
    pub fn supports_literal_rows(rows: &[Vec<rtdb_plan::Expr>]) -> bool {
        let Some(first) = rows.first() else { return true; };
        rows.iter().all(|row| row.len() == first.len() && row.iter().all(|expression| literal_cell(expression).is_some()))
            && (0..first.len()).all(|position| scalar_result_type(rows.iter().map(|row| {
                literal_cell(&row[position]).expect("The row contains only literal cells")
            })).is_some())
    }

    pub fn from_literal_rows(rows: &[Vec<rtdb_plan::Expr>], context: &dyn BatchWork) -> Result<Option<Self>> {
        let Some(first) = rows.first() else { return Ok(None); };
        let memory = context.memory();
        let mut batch = Self::settled(vec![], rows.len(), memory.reserve(256)?)?;
        for position in 0..first.len() {
            context.check_cancelled()?;
            let cells = rows.iter().map(|row| literal_cell(&row[position]).expect("The row contains only literal cells"));
            let bytes = rows.len().checked_mul(std::mem::size_of::<Value>()).ok_or_else(size_error)?;
            let bytes = cells.clone().try_fold(bytes, |bytes, value| {
                bytes.checked_add(value.retained_bytes()?).ok_or_else(size_error)
            })?;
            let scratch = memory.reserve(bytes)?;
            let values = cells.cloned().collect::<Vec<_>>();
            let ty = scalar_result_type(values.iter()).ok_or_else(|| invalid("column-literal", "An admitted literal column has mixed types"))?;
            let (column, charge) = pack_scalar_values(&values, ty, memory)?;
            drop((values, scratch));
            batch.append_column(column, charge, memory)?;
        }
        Ok(Some(batch))
    }

    pub fn cross(left: &Self, right: &Self, rows: usize, context: &dyn BatchWork) -> Result<Self> {
        let memory = context.memory();
        let width = left.columns.len().checked_add(right.columns.len()).ok_or_else(size_error)?;
        if rows == 0 { return Self::empty_with_width(width, memory); }
        let mut output = Self::expansion_batch(rows, width, memory)?;
        for (batch, expansion) in [(left, RowExpansion::RepeatEach(right.len)), (right, RowExpansion::RepeatPage(right.len))] {
            for position in 0..batch.columns.len() {
                context.check_cancelled()?;
                let (column, custody) = match &batch.columns[position] {
                    Column::Values(values) => {
                        let (packed, owner) = pack_evaluated_column(values, memory)?;
                        expanded_column(&packed, &owner, &expansion, rows, memory)?
                    }
                    column => expanded_column(column, batch.column_reservation(position), &expansion, rows, memory)?,
                };
                output.append_column(column, custody, memory)?;
            }
        }
        context.check_cancelled()?;
        Ok(output)
    }

    pub fn expansion_batch(len: usize, width: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = width.checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        Ok(Self { columns: Vec::with_capacity(width), len, reservation, appended: Vec::with_capacity(width) })
    }

    pub fn expand_list(&self, position: usize, ordinality: Option<&str>, outer: bool, context: &dyn BatchWork)
        -> Result<Option<Self>> {
        self.expand_list_column((&self.columns[position], self.column_reservation(position)), ordinality, outer, context)
    }

    pub fn expand_list_column(&self, list: (&Column, &Arc<MemoryReservation>), ordinality: Option<&str>, outer: bool,
        context: &dyn BatchWork) -> Result<Option<Self>> {
        let Some(expansion) = self.list_column_expansion(list, None, ordinality.is_some(), outer, context)? else {
            return Ok(None);
        };
        let runs = Arc::clone(&expansion.runs);
        if runs.len() == 0 {
            let width = self.columns.len().checked_add(1 + usize::from(ordinality.is_some())).ok_or_else(size_error)?;
            return Self::empty_with_width(width, context.memory()).map(Some);
        }
        let elements = expansion.elements(&runs);
        self.finish_unnest(runs, (elements, expansion.custody), ordinality, outer, context).map(Some)
    }

    pub fn list_expansion(&self, position: usize, expected: Option<&LogicalType>, narrow_ordinality: bool, outer: bool,
        context: &dyn BatchWork) -> Result<Option<UnnestExpansion>> {
        self.list_column_expansion((&self.columns[position], self.column_reservation(position)), expected, narrow_ordinality, outer, context)
    }

    fn list_column_expansion(&self, (list, list_owner): (&Column, &Arc<MemoryReservation>), expected: Option<&LogicalType>,
        narrow_ordinality: bool, outer: bool,
        context: &dyn BatchWork) -> Result<Option<UnnestExpansion>> {
        let skip_empty_variable_lists = expected.is_some_and(|ty| {
            let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
            !matches!(ty, LogicalType::List { kind: ListKind::FixedSizeList(_), .. })
        });
        let memory = context.memory();
        let mut selection = memory.reserve(4096)?;
        let mut inputs = HashMap::new();
        let mut layouts = HashSet::new();
        let mut sources = vec![None];
        let mut runs = UnnestRows::new(memory)?;
        for row in 0..self.len {
            context.check_cancelled_at(row)?;
            let vector = match list {
                Column::Arrow { array, field, logical } => Some((array, field, logical.as_ref(), row, list_owner)),
                Column::Selected(selected) => selected.source(row)?.map(|((array, field, logical, custody), offset)| {
                    (array, field, logical.as_ref(), offset, custody.as_ref().unwrap_or(list_owner))
                }),
                Column::Values(_) => return Ok(None),
            };
            let (source, start, count) = match vector {
                None => (0, 0, 0),
                Some((array, field, logical, offset, custody)) => {
                    if skip_empty_variable_lists && array.as_any().downcast_ref::<ListArray>().is_some_and(|list| {
                        let offsets = list.value_offsets();
                        offsets[offset] == offsets[offset + 1]
                    }) {
                        continue;
                    }
                    let layout = (Arc::as_ptr(field), logical.map(std::ptr::from_ref));
                    if !layouts.contains(&layout) {
                        let lease = Arc::get_mut(&mut selection).expect("Unnest owns the selection reservation");
                        let bytes = field.size().checked_mul(8).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
                        lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
                        let inferred = if logical.is_none() && expected.is_some() { rtdb_columnar::from_field(field).ok() } else { None };
                        let Some(logical) = logical.or(inferred.as_ref()) else { return Ok(None); };
                        let readable = readable_list_type(logical, field, expected.is_none())
                            || (expected.is_some() && readable_mixed_unnest_layout(logical, field, true));
                        if expected.is_some_and(|expected| expected.join(logical) != *expected)
                            || !stable_read_layout(logical, field) || !readable
                        {
                            return Ok(None);
                        }
                        layouts.insert(layout);
                    }
                    let (array, offset) = if matches!(array.data_type(), DataType::Union(_, arrow_schema::UnionMode::Dense)) {
                        let cell = rtdb_columnar::ArrowCell { array: array.as_ref(), field, row: offset }.physical()?;
                        if !matches!(cell.array.data_type(), DataType::List(_)) { continue; }
                        (cell.array, cell.row)
                    } else {
                        (array.as_ref(), offset)
                    };
                    if array.is_null(offset) || array.data_type() == &DataType::Null {
                        (0, 0, 0)
                    } else {
                        let (field, values, start, count) = match array.data_type() {
                            DataType::List(field) => {
                                use arrow_array::cast::AsArray;
                                let list = array.as_list::<i32>();
                                let offsets = list.value_offsets();
                                let start = offsets[offset] as usize;
                                (field, list.values(), start, offsets[offset + 1] as usize - start)
                            }
                            DataType::FixedSizeList(field, width) => {
                                let list = array.as_any().downcast_ref::<FixedSizeListArray>().ok_or_else(|| {
                                    rtdb_types::Anomaly::fault("rtdb.query/fixed-list-layout", "Fixed-size list field has an incompatible Arrow array")
                                })?;
                                let width = usize::try_from(*width).map_err(|_| {
                                    rtdb_types::Anomaly::fault("rtdb.query/fixed-list-width", "Fixed-size list width is negative")
                                })?;
                                // Arrow slices rebase the child array, and value_offset narrows its index to i32.
                                let start = offset.checked_mul(width)
                                    .filter(|&start| start.checked_add(width).is_some_and(|end| end <= list.values().len()))
                                    .ok_or_else(|| rtdb_types::Anomaly::fault(
                                        "rtdb.query/fixed-list-span", "Fixed-size list child span exceeds its Arrow array",
                                    ))?;
                                (field, list.values(), start, width)
                            }
                            _ => return Ok(None),
                        };
                        if count == 0 {
                            if outer { runs.push(row, None, narrow_ordinality, memory)?; }
                            continue;
                        }
                        let key = (Arc::as_ptr(values).cast::<()>(), Arc::as_ptr(field));
                        let source = if let Some(&source) = inputs.get(&key) {
                            source
                        } else {
                            let lease = Arc::get_mut(&mut selection).expect("Unnest owns the selection reservation");
                            let bytes = field.size().checked_mul(8).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
                            lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
                            let source = sources.len();
                            let logical = rtdb_columnar::from_field(field)?;
                            sources.push(Some((Arc::clone(values), Arc::clone(field), Some(logical), Some(Arc::clone(custody)))));
                            inputs.insert(key, source);
                            source
                        };
                        (source, start, count)
                    }
                }
            };
            if count != 0 {
                let end = start.checked_add(count).ok_or_else(size_error)?;
                runs.push(row, Some((source, start..end)), narrow_ordinality, memory)?;
            } else if outer {
                runs.push(row, None, narrow_ordinality, memory)?;
            }
        }
        Ok(Some(UnnestExpansion { runs: Arc::new(runs), sources: Arc::new(sources), custody: selection }))
    }

    pub fn compatible_unnest_argument(&self, position: usize, expected: &LogicalType) -> bool {
        let admits = |field: &ArrowField, logical: Option<&LogicalType>| {
            let inferred = if logical.is_none() { rtdb_columnar::from_field(field).ok() } else { None };
            logical.or(inferred.as_ref()).is_some_and(|actual| {
                expected.join(actual) == *expected && stable_read_layout(actual, field)
            })
        };
        match &self.columns[position] {
            Column::Arrow { field, logical, .. } => admits(field, logical.as_ref()),
            Column::Selected(column) => column.sources.iter().flatten().all(|(_, field, logical, _)| admits(field, logical.as_ref())),
            Column::Values(_) => false,
        }
    }

    pub fn finish_filtered_unnest(&self, expansion: &UnnestExpansion, runs: &Arc<UnnestRows>, ordinality: Option<&str>,
        context: &dyn BatchWork) -> Result<Self> {
        let memory = context.memory();
        let mut output = self.expand_unnest_parents(runs, 1 + usize::from(ordinality.is_some()), context)?;
        output.append_funded_column(expansion.elements(runs), Arc::clone(&expansion.custody), memory)?;
        if let Some(name) = ordinality {
            let bytes = runs.len().checked_mul(size_of::<i64>() + 1)
                .and_then(|bytes| bytes.checked_add(name.len())).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
            let custody = memory.reserve(bytes)?;
            let mut values = arrow_array::builder::Int64Builder::with_capacity(runs.len());
            for (index, group) in runs.groups.iter().enumerate() {
                context.check_cancelled_at(index)?;
                if group.child.is_none() {
                    values.append_null();
                    continue;
                }
                for ordinal in 0..group.end - runs.group_start(index) {
                    context.check_cancelled_at(ordinal)?;
                    let original = i64::try_from(group.ordinal_start + ordinal + 1)
                        .map_err(|_| invalid("ordinality-overflow", "List ordinal exceeds signed64 bits"))?;
                    values.append_value(original);
                }
            }
            let field = Arc::new(ArrowField::new(name, DataType::Int64, true));
            let logical = Some(LogicalType::Scalar(ScalarType::I64).maybe());
            output.append_column(Column::Arrow { array: Arc::new(values.finish()), field, logical }, custody, memory)?;
        }
        Ok(output)
    }

    fn expand_unnest_parents(&self, runs: &Arc<UnnestRows>, dependent_width: usize, context: &dyn BatchWork) -> Result<Self> {
        let memory = context.memory();
        let rows = runs.len();
        let width = self.columns.len().checked_add(dependent_width).ok_or_else(size_error)?;
        let mut output = Self::expansion_batch(rows, width, memory)?;
        let parents = RowExpansion::UnnestParents(Arc::clone(runs));
        for (position, column) in self.columns.iter().enumerate() {
            context.check_cancelled()?;
            let (column, charge) = match column {
                Column::Values(values) => {
                    let base = runs.groups.len().checked_mul(size_of::<Value>()).ok_or_else(size_error)?;
                    let bytes = runs.groups.iter().try_fold(base, |bytes, group| {
                        bytes.checked_add(values[group.parent].retained_bytes()?).ok_or_else(size_error)
                    })?;
                    let scratch = memory.reserve(bytes)?;
                    let values = runs.groups.iter().map(|group| values[group.parent].clone()).collect::<Vec<_>>();
                    let (packed, owner) = pack_evaluated_column(&values, memory)?;
                    drop((values, scratch));
                    expanded_column(&packed, &owner, &RowExpansion::UnnestGroups(Arc::clone(runs)), rows, memory)?
                }
                column => expanded_column(column, self.column_reservation(position), &parents, rows, memory)?,
            };
            output.append_column(column, charge, memory)?;
        }
        Ok(output)
    }

    fn finish_unnest(&self, runs: Arc<UnnestRows>, (elements, custody): (Column, Arc<MemoryReservation>),
        ordinality: Option<&str>, outer: bool, context: &dyn BatchWork) -> Result<Self> {
        let memory = context.memory();
        let rows = runs.len();
        let mut output = self.expand_unnest_parents(&runs, 1 + usize::from(ordinality.is_some()), context)?;
        output.append_column(elements, custody, memory)?;
        if let Some(name) = ordinality {
            let bytes = rows.checked_mul(size_of::<i32>() + 1)
                .and_then(|bytes| bytes.checked_add(name.len())).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
            let charge = memory.reserve(bytes)?;
            let mut builder = Int32Builder::with_capacity(rows);
            for (index, group) in runs.groups.iter().enumerate() {
                context.check_cancelled_at(index)?;
                if group.child.is_none() {
                    builder.append_null();
                    continue;
                }
                let count = group.end - runs.group_start(index);
                for ordinal in 0..count {
                    context.check_cancelled_at(ordinal)?;
                    builder.append_value((ordinal + 1) as i32);
                }
            }
            let array = Arc::new(builder.finish());
            let field = Arc::new(ArrowField::new(name, DataType::Int32, outer));
            let logical = LogicalType::Scalar(ScalarType::I32);
            let column = Column::Arrow { array, field, logical: Some(if outer { logical.maybe() } else { logical }) };
            output.append_column(column, charge, memory)?;
        }
        context.check_cancelled()?;
        Ok(output)
    }

    pub fn expand_evaluated_lists(&self, runs: UnnestRows, children: &[Self], ordinality: Option<&str>, outer: bool,
        context: &dyn BatchWork) -> Result<Option<Self>> {
        if runs.len() == 0 { return Ok(None); }
        let memory = context.memory();
        let runs = Arc::new(runs);
        let (elements, custody) = if children.iter().all(|child| matches!(&child.columns[0], Column::Arrow { .. })) {
            let bytes = (children.len() + 1).checked_mul(size_of::<Option<StoredVector>>())
                .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
            let bytes = children.iter().try_fold(bytes, |bytes, child| {
                let Column::Arrow { logical, .. } = &child.columns[0] else { unreachable!() };
                bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)
            })?;
            let custody = memory.reserve(bytes)?;
            let mut sources = Vec::with_capacity(children.len() + 1);
            sources.push(None);
            for (index, child) in children.iter().enumerate() {
                context.check_cancelled_at(index)?;
                let Column::Arrow { array, field, logical } = &child.columns[0] else { unreachable!() };
                sources.push(expansion_source(array, field, logical, child.column_reservation(0)));
            }
            let cells = SelectedRows::Expanded { expansion: RowExpansion::UnnestChildren(Arc::clone(&runs)), rows: 0..runs.len(), input: None };
            (Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), custody)
        } else {
            let cells = runs.groups.iter().enumerate().flat_map(|(index, group)| {
                let child = group.child.map(|(source, start)| {
                    let child = &children[source - 1];
                    (&child.columns[0], child.column_reservation(0), start)
                });
                (0..group.end - runs.group_start(index))
                    .map(move |offset| child.map(|(column, owner, start)| (column, owner, start + offset)))
            });
            take_arrow_rows(cells, runs.len(), true, memory, Some(context))?
        };
        self.finish_unnest(runs, (elements, custody), ordinality, outer, context).map(Some)
    }

    pub fn append_column(&mut self, column: Column, mut reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<()> {
        use std::mem::size_of;
        let metadata = match &column {
            Column::Arrow { field, logical, .. } => field.size().checked_add(
                logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?,
            ).ok_or_else(size_error)?,
            _ => 0,
        };
        let bytes = column.retained_bytes()?
            .checked_add(metadata)
            .and_then(|bytes| bytes.checked_add(size_of::<Column>() + size_of::<Arc<MemoryReservation>>() + 256))
            .ok_or_else(size_error)?;
        let lease = Arc::get_mut(&mut reservation).expect("An appended column owns its reservation");
        if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
        self.append_funded_column(column, reservation, memory)
    }

    pub fn append_funded_column(&mut self, column: Column, reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let old_columns = self.columns.len().checked_mul(size_of::<Column>()).ok_or_else(size_error)?;
        let old_leases = self.appended.len().checked_mul(size_of::<Arc<MemoryReservation>>()).ok_or_else(size_error)?;
        let _scratch = memory.reserve(old_columns.checked_add(old_leases).ok_or_else(size_error)?)?;
        self.columns.reserve_exact(1);
        self.appended.reserve_exact(1);
        self.columns.push(column);
        self.appended.push(reservation);
        Ok(())
    }

    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.reservation }

    pub fn from_funded_parts(
        columns: Vec<Column>, len: usize, reservation: Arc<MemoryReservation>, appended: Vec<Arc<MemoryReservation>>,
    ) -> Self {
        debug_assert!(appended.len() <= columns.len());
        Self { columns, len, reservation, appended }
    }

    pub fn column_reservation(&self, position: usize) -> &Arc<MemoryReservation> {
        let offset = self.columns.len() - self.appended.len();
        position.checked_sub(offset).map_or(&self.reservation, |position| &self.appended[position])
    }

    pub fn remove_window_partition(&mut self, position: usize) -> (Column, Option<Arc<MemoryReservation>>) {
        let appended = position.checked_sub(self.columns.len() - self.appended.len());
        (self.columns.remove(position), appended.map(|index| self.appended.remove(index)))
    }

    pub fn lend_window_span(&self, position: usize, rows: Range<usize>, memory: &Arc<MemoryBudget>)
        -> Result<Option<(Column, Arc<MemoryReservation>)>> {
        let Some(((array, field, logical, owner), rows)) = self.window_span_source(position, rows) else {
            return Ok(None);
        };
        let bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?
            .checked_add(512).ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        let sources = Arc::new(vec![Some((Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner))))]);
        Ok(Some((Column::Selected(SelectedColumn { sources, cells: SelectedRows::Span(rows) }), reservation)))
    }

    pub fn sharing(columns: Vec<Column>, len: usize, reservation: Arc<MemoryReservation>) -> Self {
        Self { columns, len, reservation, appended: Vec::new() }
    }

    /// A page of columns allocated under `reservation`, whose charge becomes exactly what they retain.
    pub fn settled(columns: Vec<Column>, len: usize, mut reservation: Arc<MemoryReservation>) -> Result<Self> {
        let base = columns.capacity().checked_mul(std::mem::size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let bytes = columns.iter().try_fold(base, |bytes, column| bytes.checked_add(column.retained_bytes()?).ok_or_else(size_error))?;
        let lease = Arc::get_mut(&mut reservation).ok_or_else(|| invalid("column-size", "A column page's charge is shared"))?;
        if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
        Ok(Self { columns, len, reservation, appended: Vec::new() })
    }
    pub fn duplicate_for_replay(&self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = self.columns.len();
        let base = width.checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let bytes = self.columns.iter().try_fold(base, |bytes, column| {
            let copied = match column {
                Column::Arrow { logical, .. } => logical.as_ref().map_or(Ok(0), |logical| {
                    logical.retained_bytes()?.checked_sub(size_of::<LogicalType>()).ok_or_else(size_error)
                })?,
                Column::Selected(_) => 0,
                Column::Values(values) => values.iter().try_fold(0usize, |bytes, value| {
                    let shared = Self::replay_value_backing(value)?;
                    let owned = value.retained_bytes()?.checked_sub(shared).ok_or_else(size_error)?;
                    bytes.checked_add(owned).ok_or_else(size_error)
                })?,
            };
            bytes.checked_add(copied).ok_or_else(size_error)
        })?;
        let reservation = memory.reserve(bytes)?;
        let mut columns = Vec::with_capacity(width);
        let mut appended = Vec::with_capacity(width);
        for (position, column) in self.columns.iter().enumerate() {
            let shares_storage = match column {
                Column::Arrow { .. } | Column::Selected(_) => true,
                Column::Values(values) => values.iter().try_fold(false, |shared, value| {
                    Ok::<_, rtdb_types::Anomaly>(shared || Self::replay_value_backing(value)? != 0)
                })?,
            };
            let owner = if shares_storage { self.column_reservation(position) } else { &reservation };
            columns.push(column.duplicate());
            appended.push(Arc::clone(owner));
        }
        Ok(Self { columns, len: self.len, reservation, appended })
    }

    fn replay_value_backing(value: &Value) -> Result<usize> {
        fn sum<'a>(mut values: impl Iterator<Item = &'a Value>) -> Result<usize> {
            values.try_fold(0usize, |bytes, value| {
                bytes.checked_add(ColumnBatch::replay_value_backing(value)?).ok_or_else(size_error)
            })
        }

        match value {
            Value::List(list) | Value::FixedSizeList(list) => match list.view() {
                rtdb_types::ListView::Values(values) => sum(values.iter()),
                _ => list.retained_payload_bytes(),
            },
            Value::Set(values) => sum(values.iter()),
            Value::Map { entries, .. } => sum(entries.iter().flat_map(|(key, value)| [key, value])),
            Value::Struct(fields) => sum(fields.values()),
            _ => Ok(0),
        }
    }

    pub fn page_charges(&self) -> impl Iterator<Item = &Arc<MemoryReservation>> {
        std::iter::once(&self.reservation).chain(&self.appended)
    }

    pub fn validate_readable(&self, context: &dyn BatchWork) -> Result<()> {
        if self.len == 0 { return Ok(()); }
        context.check_cancelled_at(0)?;
        let mut checks = Vec::<BatchReadCheck<'_>>::new();
        let mut scratch = None;
        for column in &self.columns {
            let check = match column {
                Column::Arrow { array, field, logical } => {
                    let check = admit_cell_read(field, array.as_ref(), logical.as_ref(), 0, context.memory())?;
                    if array.len() >= self.len && !check.requires_cell_validation() { continue; }
                    BatchReadCheck::Arrow { array: array.as_ref(), check }
                }
                Column::Selected(column) => {
                    let bytes = column.sources.len().checked_mul(size_of::<Option<CellReadCheck<'_>>>()).ok_or_else(size_error)?;
                    let reservation = context.memory().reserve(bytes)?;
                    let mut check = BatchReadCheck::Selected {
                        column, probe: column.cells.join_probe_rows(0..column.cells.len()),
                        checks: std::iter::repeat_with(|| None).take(column.sources.len()).collect(), _reservation: reservation,
                    };
                    check.validate(0, context.memory())?;
                    check
                }
                Column::Values(_) => continue,
            };
            if scratch.is_none() {
                let bytes = self.columns.len().checked_mul(size_of::<BatchReadCheck<'_>>()).ok_or_else(size_error)?;
                scratch = Some(context.memory().reserve(bytes)?);
                checks.reserve_exact(self.columns.len());
            }
            checks.push(check);
        }
        if checks.is_empty() { return Ok(()); }
        for row in 1..self.len {
            context.check_cancelled_at(row)?;
            for check in &mut checks { check.validate(row, context.memory())?; }
        }
        Ok(())
    }

    pub fn working_set_bytes(&self, memory: &Arc<MemoryBudget>) -> Result<usize> {
        let selections = self.columns.iter().filter_map(|column| match column {
            Column::Selected(selected) => Some(selected),
            _ => None,
        });
        let sources = selections.flat_map(|selected| {
            let vector_owners = selected.sources.iter().flatten().filter_map(|(_, _, _, owner)| owner.as_ref());
            vector_owners.chain(selected.cells.expansion_owners())
        });
        distinct_charges(self.page_charges().chain(sources), memory)
    }
    pub fn from_owned(batch: rtdb_columnar::OwnedBatch) -> Result<Self> {
        let schema = batch.batch().schema();
        let columns = schema.fields().iter().zip(batch.batch().columns()).map(|(field, array)| {
            Ok(Column::Arrow {
                array: Arc::clone(array),
                field: Arc::clone(field),
                logical: Some(rtdb_columnar::from_field(field)?),
            })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Self { columns, len: batch.batch().num_rows(), reservation: Arc::clone(batch.reservation()), appended: Vec::new() })
    }

    pub fn retain_ordered_list_span(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let owner = self.column_reservation(0);
        let (array, field, logical, owner, rows) = match &self.columns[0] {
            Column::Arrow { array, field, logical } => (array, field, logical, owner, rows),
            Column::Selected(selected) => {
                let Some(((array, field, logical, custody), span)) = selected.contiguous_source(rows) else { return Ok(None); };
                (array, field, logical, custody.as_ref().unwrap_or(owner), span)
            }
            Column::Values(_) => return Ok(None),
        };
        if rows.end > array.len() || array.data_type() != field.data_type() || !can_interleave_layout(array.as_ref(), true)
            || array.data_type() == &DataType::Null
        {
            return Ok(None);
        }
        let bytes = field.size().checked_mul(8)
            .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
        let bytes = bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)?;
        let reservation = memory.reserve_with_backing(bytes, std::iter::once(Arc::clone(owner)))?;
        let view = if rows.len() == array.len() { Arc::clone(array) } else { array.slice(rows.start, rows.len()) };
        // A slice preserves the payload of null slots that list compaction clears.
        if scalar_layout(view.data_type()) && view.null_count() != 0 { return Ok(None); }
        let visible = rtdb_columnar::visible_buffer_bytes(std::slice::from_ref(&view)).unwrap_or(0);
        let backing = distinct_charges(std::iter::once(owner), memory)?.max(view.get_buffer_memory_size());
        if backing > visible.saturating_mul(2).saturating_add(4096) { return Ok(None); }
        let column = Column::Arrow { array: view, field: Arc::clone(field), logical: logical.clone() };
        Ok(Some(Self::sharing(vec![column], rows.len(), reservation)))
    }

    pub fn collect_lists_from_rows(
        sources: &[Self], rows: impl Iterator<Item = (usize, usize)> + Clone, len: usize,
        offsets: Vec<i32>, valid: Vec<bool>, output: &rtdb_plan::Field, memory: &Arc<MemoryBudget>,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        if len == 0 {
            return Self::sharing(vec![], 0, memory.reserve(256)?).collect_lists(offsets, valid, output, memory);
        }
        if let [source] = sources && source.len == len
            && !source.column_reservation(0).backing().is_empty()
            && rows.clone().eq((0..len).map(|row| (0, row)))
            && let [Column::Arrow { array, field, logical }] = source.columns.as_slice()
            && scalar_layout(array.data_type()) && array.data_type() != &DataType::Null && array.null_count() == 0
        {
            let physical = rtdb_columnar::to_field(&output.name, &output.data_type)?;
            let DataType::List(item) = physical.data_type() else { return Err(invalid("column-list", "Expected a list result field")); };
            let bytes = valid.len().checked_mul(32)
                .and_then(|bytes| field.size().checked_mul(8).and_then(|size| bytes.checked_add(size)))
                .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
            let owner = Arc::clone(source.column_reservation(0));
            let reservation = memory.reserve_with_backing(bytes, std::iter::once(owner))?;
            let item = if logical.as_ref().is_some_and(|ty| stable_read_layout(ty, field)) {
                Arc::new(field.as_ref().clone().with_name(item.name()))
            } else {
                Arc::clone(field)
            };
            let column = Self::finish_list(&physical, offsets, valid, Arc::clone(array), item)?;
            return Ok((column, reservation));
        }
        let (column, charge) = gather_column_cells(|page| &sources[page], rows.map(Some), len, 0, false, memory)?;
        Self::settled(vec![column], len, charge)?.collect_lists(offsets, valid, output, memory)
    }

    pub fn collect_lists(
        &self, offsets: Vec<i32>, valid: Vec<bool>, field: &rtdb_plan::Field, memory: &Arc<MemoryBudget>,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        let physical = rtdb_columnar::to_field(&field.name, &field.data_type)?;
        let DataType::List(item) = physical.data_type() else { return Err(invalid("column-list", "Expected a list result field")); };
        let mut child_field = field.clone();
        child_field.name = item.name().clone();
        child_field.data_type = rtdb_columnar::from_field(item)?;
        let schema = rtdb_plan::Schema::new(vec![child_field])?;
        let record = if self.len == 0 { None } else { match self.physical_record(&schema, memory) {
            Ok(record) => record,
            Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => None,
            Err(error) => return Err(error),
        } };
        let (child, item, mut reservation) = match record {
            Some((record, reservation)) => (Arc::clone(record.column(0)), Arc::clone(&record.schema_ref().fields()[0]), reservation),
            None if self.len == 0 => (arrow_array::new_empty_array(item.data_type()), Arc::clone(item), memory.reserve(item.size())?),
            None => match &self.columns[0] {
                Column::Selected(selected) => selected.list_values(item.name(), memory)?,
                Column::Arrow { array, field, .. } => {
                    let bytes = array.get_array_memory_size().checked_add(field.size()).ok_or_else(size_error)?;
                    (Arc::clone(array), Arc::clone(field), memory.reserve(bytes)?)
                }
                Column::Values(values) => {
                    let (column, charge) = pack_evaluated_column(values, memory)?;
                    match column {
                        Column::Arrow { array, field, .. } => (array, field, charge),
                        Column::Selected(selected) => selected.list_values(item.name(), memory)?,
                        Column::Values(_) => unreachable!("Evaluated cells are in Arrow"),
                    }
                }
            },
        };
        let lease = Arc::get_mut(&mut reservation).expect("The list owns its child reservation");
        let bytes = valid.len().checked_mul(32).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
        let column = Self::finish_list(&physical, offsets, valid, child, item)?;
        Ok((column, reservation))
    }

    fn finish_list(physical: &ArrowField, offsets: Vec<i32>, valid: Vec<bool>, child: ArrayRef, item: Arc<ArrowField>) -> Result<Column> {
        use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
        let array = ListArray::try_new(item, OffsetBuffer::new(ScalarBuffer::from(offsets)), child, Some(NullBuffer::from(valid)))
            .map_err(|error| invalid("column-list", error))?;
        let field = Arc::new(ArrowField::new(physical.name(), array.data_type().clone(), physical.is_nullable() || array.null_count() != 0));
        let logical = rtdb_columnar::from_field(&field)?;
        Ok(Column::Arrow { array: Arc::new(array), field, logical: Some(logical) })
    }

    pub fn pack_evaluated(&self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = self.columns.len().checked_mul(std::mem::size_of::<Column>() + std::mem::size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        let mut columns = Vec::with_capacity(self.columns.len());
        let mut appended = Vec::with_capacity(self.columns.len());
        for (index, column) in self.columns.iter().enumerate() {
            let (column, charge) = match column {
                Column::Arrow { array, field, logical } => {
                    (Column::Arrow { array: Arc::clone(array), field: Arc::clone(field), logical: logical.clone() },
                     Arc::clone(self.column_reservation(index)))
                }
                Column::Selected(selected) => (Column::Selected(selected.clone()), Arc::clone(self.column_reservation(index))),
                Column::Values(values) => pack_evaluated_column(values, memory)?,
            };
            columns.push(column);
            appended.push(charge);
        }
        Ok(Self { columns, len: self.len, reservation, appended })
    }

    pub fn with_spill_record(&self, schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>,
        write: impl FnOnce(&arrow_array::RecordBatch) -> Result<()>) -> Result<bool> {
        let Some((record, _scratch)) = self.prepare_physical_record(schema, memory, true)? else { return Ok(false); };
        write(&record)?;
        Ok(true)
    }

    pub fn physical_record(&self, schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>)
        -> Result<Option<(arrow_array::RecordBatch, Arc<MemoryReservation>)>> {
        self.prepare_physical_record(schema, memory, false)
    }

    fn prepare_physical_record(&self, schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>, for_spill: bool)
        -> Result<Option<(arrow_array::RecordBatch, Arc<MemoryReservation>)>> {
        if self.columns.len() != schema.len() { return Ok(None); }
        let mut reservation = memory.reserve(rtdb_plan::schema_allocation_bound(schema)?.checked_add(8192).ok_or_else(size_error)?)?;
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut arrays = Vec::with_capacity(self.columns.len());
        for (column, output) in self.columns.iter().zip(schema.fields()) {
            let (vector, scratch) = match column {
                Column::Arrow { array, field, logical } => ((Arc::clone(array), Arc::clone(field), logical.clone()), None),
                Column::Selected(selected) => match selected.uniform_fragment_vector(0..self.len, memory)? {
                    Some((vector, scratch)) => (vector, Some(scratch)),
                    None => return Ok(None),
                },
                Column::Values(values) => {
                    let (column, scratch) = pack_evaluated_column(values, memory)?;
                    let Column::Arrow { array, field, logical } = column else { return Ok(None); };
                    ((array, field, logical), Some(scratch))
                }
            };
            let (array, field, logical) = vector;
            if !logical.as_ref().is_some_and(|logical| *logical != LogicalType::Nothing && stable_read_layout(logical, &field)) {
                return Ok(None);
            }
            let lease = Arc::get_mut(&mut reservation).expect("The spill page owns its reservation");
            let bytes = if for_spill {
                // The writer borrows this page, so only its new arrays and field descriptors need a charge here.
                if let Some(mut scratch) = scratch {
                    lease.absorb(Arc::get_mut(&mut scratch).expect("A newly packed vector owns its reservation"))?;
                }
                field.size()
            } else {
                array.get_array_memory_size().checked_add(field.size()).ok_or_else(size_error)?
            };
            lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
            fields.push(field.as_ref().clone().with_name(output.name.clone()));
            arrays.push(array);
        }
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(self.len));
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        let batch = arrow_array::RecordBatch::try_new_with_options(schema, arrays, &options).map_err(|error| invalid("spill-layout", error))?;
        Ok(Some((batch, reservation)))
    }

    pub fn from_packed_list(
        array: ArrayRef, field: Arc<ArrowField>, mut reservation: Arc<MemoryReservation>,
        backing: Option<Arc<MemoryReservation>>,
    ) -> Result<Self> {
        let shared_bytes = if backing.is_some() { array.get_buffer_memory_size() } else { 0 };
        let base = array.get_array_memory_size().checked_sub(shared_bytes)
            .and_then(|bytes| bytes.checked_add(size_of::<Column>() + 256)).ok_or_else(size_error)?;
        let occupied = |field: &ArrowField| base.checked_add(field.size()).ok_or_else(size_error);
        let lease = Arc::get_mut(&mut reservation).expect("A packed list page owns its reservation");
        let field = if field.name() == "value" {
            field
        } else {
            let bound = occupied(&field)?
                .checked_add(field.size()).and_then(|bytes| bytes.checked_add(64)).ok_or_else(size_error)?;
            if bound > lease.bytes() { lease.grow_to(bound)?; }
            Arc::new(Arc::unwrap_or_clone(field).with_name("value"))
        };
        let metadata_bound = occupied(&field)?.checked_add(field.size().checked_mul(8).ok_or_else(size_error)?)
            .ok_or_else(size_error)?;
        let logical = if metadata_bound <= lease.bytes() || lease.grow_to(metadata_bound).is_ok() {
            rtdb_columnar::from_field(&field).ok().filter(|ty| {
                *ty != LogicalType::Nothing && rtdb_columnar::execution_type(ty) == *ty
            })
        } else {
            None
        };
        let retained = occupied(&field)?
            .checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)?;
        if retained > lease.bytes() { lease.grow_to(retained)?; } else { lease.shrink_to(retained)?; }
        let reservation = match backing {
            Some(backing) => reservation.budget().reserve_with_backing(0, [Arc::clone(&reservation), backing].into_iter())?,
            None => reservation,
        };
        let len = array.len();
        Ok(Self::sharing(vec![Column::Arrow { array, field, logical }], len, reservation))
    }

    pub fn from_list_parameter(
        cell: FundedArrowCell<'_>,
        parameter_type: &LogicalType, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        let FundedArrowCell { array, field, owner, row, .. } = cell;
        let mut reservation = memory.reserve(field.size().checked_mul(8).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?)?;
        if !stable_read_layout(parameter_type, field) || !readable_list_type(parameter_type, field, true) {
            return Ok(None);
        }
        if array.is_null(row) || *parameter_type == LogicalType::Null {
            return Self::settled(vec![Column::Values(Vec::new())], 0, memory.reserve(256)?).map(Some);
        }
        let (DataType::List(child) | DataType::FixedSizeList(child, _)) = field.data_type() else { return Ok(None); };
        let cell = rtdb_columnar::ArrowCell { field, array: array.as_ref(), row };
        let Some((_, values, rows)) = cell.sequence_range() else { return Ok(None); };
        let array = values.slice(rows.start, rows.len());
        let len = array.len();
        if len == 0 {
            return Self::settled(vec![Column::Values(Vec::new())], 0, reservation).map(Some);
        }
        let logical = rtdb_columnar::from_field(child)?;
        let metadata = logical.retained_bytes()?.checked_add(512).ok_or_else(size_error)?;
        Arc::get_mut(&mut reservation).expect("The list slice owns its metadata").shrink_to(metadata)?;
        let bound = array.get_array_memory_size().checked_add(4096).ok_or_else(size_error)?;
        let holds_unused_buffers = array.to_data().get_slice_memory_size().is_ok_and(|visible| {
            array.get_buffer_memory_size() > visible.saturating_mul(2).saturating_add(4096)
        });
        let (array, custody) = if holds_unused_buffers || bound > memory.available_bytes() {
            let Ok(compacted) = compact_arrow_rows(array.as_ref(), child, 0..len, memory) else { return Ok(None); };
            compacted
        } else {
            (array, Arc::clone(owner))
        };
        let columns = vec![Column::Arrow { field: Arc::clone(child), array, logical: Some(logical) }];
        Ok(Some(Self { columns, len, reservation, appended: vec![custody] }))
    }

    /// Gathers nonempty positions in already resolved batches without building row objects.
    pub fn take_rows(
        sources: &[impl std::borrow::Borrow<Self>], rows: &[(usize, usize)], positions: &[usize], memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Self::take_rows_with_custody(sources, rows, positions, false, memory)
    }

    pub fn take_sorted_span(&self, rows: Range<usize>, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        use std::mem::size_of;

        if rows.is_empty() || rows.end > self.len { return Ok(None); }
        let mut metadata = positions.len().checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        for &position in positions {
            let Some(Column::Arrow { array, field, logical }) = self.columns.get(position) else { return Ok(None); };
            if rows.end > array.len() || array.data_type() != field.data_type()
                || !scalar_layout(array.data_type()) || array.data_type() == &DataType::Null
            {
                return Ok(None);
            }
            if array.null_count() != 0 && matches!(array.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary) {
                for row in rows.clone() {
                    if array.is_null(row) && flat_copy_bytes(field, array.as_ref(), row)? != 0 { return Ok(None); }
                }
            }
            let descriptor = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
            let logical = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
            metadata = metadata.checked_add(descriptor).and_then(|bytes| bytes.checked_add(logical)).ok_or_else(size_error)?;
        }
        let reservation = memory.reserve(metadata)?;
        let scratch = positions.len().checked_mul(256).ok_or_else(size_error)?;
        let _scratch = memory.reserve(scratch)?;
        let mut columns = Vec::with_capacity(positions.len());
        let mut appended = Vec::with_capacity(positions.len());
        let mut views = Vec::with_capacity(positions.len());
        for &position in positions {
            let Column::Arrow { array, .. } = &self.columns[position] else { unreachable!("The sort projection was admitted") };
            let view = if rows.len() == array.len() { Arc::clone(array) } else { array.slice(rows.start, rows.len()) };
            views.push(view);
            appended.push(Arc::clone(self.column_reservation(position)));
        }
        let visible = rtdb_columnar::visible_buffer_bytes(&views).unwrap_or(0);
        // A row can be small even when its view pins a large variable-width or shared page allocation.
        let backing = distinct_charges(&appended, memory)?
            .max(views.iter().map(|array| array.get_buffer_memory_size()).max().unwrap_or(0));
        let compact = backing > visible.saturating_mul(2).saturating_add(4096);
        for (index, (&position, view)) in positions.iter().zip(views).enumerate() {
            let Column::Arrow { array, field, logical } = &self.columns[position] else { unreachable!("The sort projection was admitted") };
            let array = if compact {
                let (array, owner) = compact_arrow_rows(array.as_ref(), field, rows.clone(), memory)?;
                appended[index] = owner;
                array
            } else {
                view
            };
            columns.push(Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() });
        }
        Ok(Some(Self { columns, len: rows.len(), reservation, appended }))
    }

    pub fn select_keys(&self, rows: &[(usize, usize)], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if let Some(&(0, start)) = rows.first()
            && let Some(end) = start.checked_add(rows.len()).filter(|&end| end <= self.len)
            && rows.iter().copied().eq((start..end).map(|row| (0, row)))
        {
            match self.select_key_span(start..end, memory) {
                Ok(Some(keys)) => return Ok(keys),
                Ok(None) => {}
                Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => {}
                Err(error) => return Err(error),
            }
        }
        let positions: Vec<_> = (0..self.columns.len()).collect();
        if rows.len() < self.len {
            match Self::take_rows_with_custody(&[self], rows, &positions, false, memory) {
                Ok(output) => return Ok(output),
                Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => {}
                Err(error) => return Err(error),
            }
        }
        Self::take_rows_with_custody(&[self], rows, &positions, true, memory)
    }

    fn select_key_span(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let width = self.columns.len();
        let base = width.checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let scratch = width.checked_mul(256).and_then(|bytes| bytes.checked_add(base)).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(scratch)?;
        let lease = Arc::get_mut(&mut reservation).expect("The key span owns its metadata");
        let mut metadata = base;
        let mut descriptors = 0usize;
        let mut columns = Vec::with_capacity(width);
        let mut appended = Vec::with_capacity(width);
        let mut views = Vec::with_capacity(width);
        for (position, column) in self.columns.iter().enumerate() {
            let owner = self.column_reservation(position);
            let (array, field, logical, owner, span) = match column {
                Column::Arrow { array, field, logical } => (array, field, logical, owner, rows.clone()),
                Column::Selected(selection) => {
                    let Some(((array, field, logical, custody), span)) = selection.contiguous_source(rows.clone()) else {
                        return Ok(None);
                    };
                    (array, field, logical, custody.as_ref().unwrap_or(owner), span)
                }
                Column::Values(_) => return Ok(None),
            };
            if span.end > array.len() || array.data_type() != field.data_type() {
                return Ok(None);
            }
            let descriptor = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
            let whole = span.len() == array.len();
            let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
            metadata = metadata.checked_add(logical_bytes).ok_or_else(size_error)?;
            descriptors = descriptors.checked_add(if whole { 0 } else { descriptor }).ok_or_else(size_error)?;
            let scratch = descriptor.checked_mul(4).and_then(|bytes| bytes.checked_add(logical_bytes)).ok_or_else(size_error)?;
            lease.grow_to(lease.bytes().checked_add(scratch).ok_or_else(size_error)?)?;
            let view = if whole { Arc::clone(array) } else { array.slice(span.start, span.len()) };
            views.push(Arc::clone(&view));
            appended.push(Arc::clone(owner));
            columns.push(Column::Arrow { array: view, field: Arc::clone(field), logical: logical.clone() });
        }
        let visible = rtdb_columnar::visible_buffer_bytes(&views).unwrap_or(0);
        let backing = distinct_charges(&appended, memory)?
            .max(views.iter().map(|array| array.get_buffer_memory_size()).max().unwrap_or(0));
        drop(views);
        if backing > visible.saturating_mul(2).saturating_add(4096) {
            for (column, owner) in columns.iter_mut().zip(&mut appended) {
                let Column::Arrow { array, field, .. } = column else { unreachable!("Key span columns have Arrow layouts") };
                if !can_interleave_layout(array.as_ref(), true) { return Ok(None); }
                let Ok((compact, custody)) = compact_arrow_rows(array.as_ref(), field, 0..rows.len(), memory) else {
                    return Ok(None);
                };
                *array = compact;
                *owner = custody;
            }
            descriptors = 0;
        }
        lease.shrink_to(metadata.checked_add(descriptors).ok_or_else(size_error)?)?;
        Ok(Some(Self { columns, len: rows.len(), reservation, appended }))
    }

    pub fn key_projection(&self, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Self> {
        self.project_keys(positions, false, memory)
    }

    pub fn membership_build_key(
        &self, position: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let owner = self.column_reservation(position);
        let (array, field, logical, owner, rows) = match &self.columns[position] {
            Column::Arrow { array, field, logical } => (array, field, logical, owner, 0..self.len),
            Column::Selected(selection) => {
                let Some(((array, field, logical, custody), rows)) =
                    selection.contiguous_source(0..self.len)
                else {
                    return self.project_keys(&[position], true, memory);
                };
                (array, field, logical, custody.as_ref().unwrap_or(owner), rows)
            }
            Column::Values(values) => {
                let (column, reservation) = pack_evaluated_column(values, memory)?;
                return Self::settled(vec![column], self.len, reservation);
            }
        };
        let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
        let metadata = field.size().checked_mul(8)
            .and_then(|bytes| bytes.checked_add(logical_bytes))
            .and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(size_error)?;
        let reservation = memory.reserve(metadata)?;
        let view = if rows == (0..array.len()) {
            Arc::clone(array)
        } else {
            array.slice(rows.start, rows.len())
        };
        let visible = rtdb_columnar::visible_buffer_bytes(std::slice::from_ref(&view)).unwrap_or(0);
        let backing = distinct_charges(std::iter::once(owner), memory)?.max(array.get_buffer_memory_size());
        let (array, custody) = if backing <= visible.saturating_mul(2).saturating_add(4096) {
            (view, Arc::clone(owner))
        } else {
            compact_arrow_rows(array.as_ref(), field, rows, memory)?
        };
        let column = Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() };
        Ok(Self { columns: vec![column], len: self.len, reservation, appended: vec![custody] })
    }

    pub fn compact_ranked_projection(&self, row: usize, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        const MAX_ROW_BYTES: usize = 64 * 1024;
        let base = positions.len().saturating_mul(std::mem::size_of::<Column>()).saturating_add(256);
        if base > MAX_ROW_BYTES { return Ok(None); }
        let mut reservation = memory.reserve(base)?;
        let lease = Arc::get_mut(&mut reservation).expect("A ranked projection owns its reservation");
        let mut columns = Vec::with_capacity(positions.len());
        for &position in positions {
            let Some(Some((array, field, logical, offset))) = self.columns[position].arrow_cell(row) else { return Ok(None); };
            if !flat(array.data_type()) { return Ok(None); }
            let retained = lease.bytes();
            let schema = field.size().saturating_add(logical.map_or(Ok(0), LogicalType::retained_bytes)?);
            let bound = rtdb_columnar::estimate_copy_cell_bytes(field, array, offset)?.saturating_mul(4)
                .saturating_add(schema.saturating_mul(8)).saturating_add(4096);
            if retained.saturating_add(bound) > MAX_ROW_BYTES { return Ok(None); }
            lease.grow_to(retained + bound)?;
            // A contiguous slice could keep the IPC allocation for the entire primary page alive.
            let array = copy_selected_cells(&[array], &[(0, offset)])?;
            let bytes = retained.saturating_add(schema).saturating_add(array.get_array_memory_size());
            lease.shrink_to(bytes)?;
            columns.push(Column::Arrow { array, field: Arc::new(field.clone()), logical: logical.cloned() });
        }
        Ok(Some(Self::sharing(columns, 1, reservation)))
    }

    #[cfg(test)]
    pub fn compact_group_keys(&self, rows: &[(usize, usize)], memory: &Arc<MemoryBudget>) -> Result<Self> {
        self.compact_group_key_columns(rows, None, memory)
    }

    pub fn compact_group_key_columns(&self, rows: &[(usize, usize)], positions: Option<&[usize]>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = positions.map_or(self.columns.len(), <[usize]>::len);
        let _positions = memory.reserve(width.checked_mul(std::mem::size_of::<usize>()).ok_or_else(size_error)?)?;
        let output_positions: Vec<_> = (0..width).collect();
        let picked = Self::take_rows_with_custody(&[self], rows, positions.unwrap_or(&output_positions), true, memory)?;
        picked.project_keys(&output_positions, true, memory)
    }

    fn project_keys(&self, positions: &[usize], detach: bool, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let base = positions.len().checked_mul(std::mem::size_of::<Column>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(base)?;
        let mut columns = Vec::with_capacity(positions.len());
        for &position in positions {
            let column = &self.columns[position];
            let lease = Arc::get_mut(&mut reservation).expect("The key projection owns its reservation");
            if detach && let Column::Selected(selection) = column {
                let layout = |source: usize| selection.sources[source].as_ref().map(|(_, field, logical, _)| (field, logical));
                let first = selection.cells.get(0).and_then(|(source, _)| layout(source));
                if selection.cells.iter().all(|(source, _)| layout(source) == first) {
                    let ((array, field, logical), _scratch) = selection.fragment_vector(0..self.len, memory)?;
                    let detached = Column::Arrow { array, field, logical };
                    lease.grow_to(lease.bytes().checked_add(detached.retained_bytes()?).ok_or_else(size_error)?)?;
                    columns.push(detached);
                    continue;
                }
                let _boundaries = memory.reserve(self.len)?;
                let mut boundaries = vec![false; self.len];
                selection.fragment_boundaries(&mut boundaries);
                let ends = boundaries.into_iter().enumerate().filter_map(|(index, boundary)| boundary.then_some(index))
                    .chain(std::iter::once(self.len));
                let mut sources = Vec::new();
                let mut cells = Vec::with_capacity(self.len);
                let mut start = 0;
                for end in ends {
                    let ((array, field, logical), charge) = selection.fragment_vector(start..end, memory)?;
                    cells.extend((0..end - start).map(|row| (sources.len(), row)));
                    sources.push(Some((array, field, logical, Some(charge))));
                    start = end;
                }
                let detached = Column::Selected(SelectedColumn::new(sources, Arc::new(cells)));
                lease.grow_to(lease.bytes().checked_add(detached.retained_bytes()?).ok_or_else(size_error)?)?;
                columns.push(detached);
            } else {
                lease.grow_to(lease.bytes().checked_add(column.retained_bytes()?).ok_or_else(size_error)?)?;
                columns.push(column.duplicate());
            }
        }
        Self::settled(columns, self.len, reservation)
    }

    pub fn take_ranges(mut sources: Vec<Arc<Self>>, spans: &[Range<usize>], rows: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        if sources.is_empty() { return Ok(None); }
        if sources.len() == 1 && spans[0] == (0..sources[0].len) {
            let batch = sources.pop().expect("The output holds one batch");
            return Arc::try_unwrap(batch).map(Some).map_err(|_| invalid("batch-state", "A complete output batch remains shared"));
        }
        let width = sources[0].columns.len();
        let bytes = rows.checked_mul(std::mem::size_of::<(usize, usize)>())
            .and_then(|bytes| bytes.checked_add(width.checked_mul(std::mem::size_of::<usize>())?)).ok_or_else(size_error)?;
        let _selection = memory.reserve(bytes)?;
        let picks = spans.iter().cloned().enumerate().flat_map(|(index, span)| span.map(move |row| (index, row))).collect::<Vec<_>>();
        let positions = (0..width).collect::<Vec<_>>();
        Self::take_rows(&sources, &picks, &positions, memory).map(Some)
    }

    pub fn from_spill_fragments(mut sources: Vec<Self>, width: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let outside_source = || invalid("column-gather", "Row position is outside its source batch");
        if sources.is_empty() { return Err(invalid("invalid-spill", "Spilled page has no Arrow fragments")); }
        if sources.iter().any(|source| source.columns.len() < width) { return Err(outside_source()); }
        if sources.len() == 1 { return Ok(sources.pop().expect("One spill fragment remains")); }

        let rows = sources.iter().try_fold(0usize, |rows, source| {
            rows.checked_add(source.len).ok_or_else(|| invalid("invalid-spill", "Spilled page row count overflow"))
        })?;
        if rows == 0 { return Err(outside_source()); }
        let nonempty = sources.iter().filter(|source| source.len != 0);
        let count = nonempty.clone().count();
        let mut expansion = None;
        let bytes = width.checked_mul(size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(bytes)?;
        let lease = Arc::get_mut(&mut reservation).expect("The spill page owns its metadata");
        let mut columns = Vec::with_capacity(width);
        for position in 0..width {
            let vectors = nonempty.clone().map(|source| source.spill_fragment_vector(position));
            let mut first_layout = None;
            let mut keep_spans = false;
            let mut compatible = true;
            let mut bytes = count.checked_mul(size_of::<Option<StoredVector>>())
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            for (source, vector) in nonempty.clone().zip(vectors.clone()) {
                let Some(vector) = vector else {
                    compatible = false;
                    break;
                };
                let layout = vector.map(|(_, field, logical, _)| (field, logical));
                keep_spans |= *first_layout.get_or_insert(layout) != layout
                    || matches!(&source.columns[position], Column::Selected(_));
                if let Some((array, _, logical, _)) = vector {
                    keep_spans |= nested_layout(array.data_type()) || array.data_type() == &DataType::Null;
                    bytes = bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?)
                        .ok_or_else(size_error)?;
                }
            }
            if compatible && keep_spans {
                if expansion.is_none() {
                    let span_bytes = count.checked_mul(size_of::<usize>())
                        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
                    let reservation = memory.reserve(span_bytes)?;
                    let mut end = 0;
                    let ends = nonempty.clone().map(|source| { end += source.len; end }).collect();
                    expansion = Some(RowExpansion::PageSpans(Arc::new(PageSpans { ends, reservation })));
                }
                lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
                let mut vectors_out = Vec::with_capacity(count);
                vectors_out.extend(vectors.map(|vector| {
                    vector.expect("The spill fragment has a full vector").map(|(array, field, logical, owner)| {
                        (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner)))
                    })
                }));
                let cells = SelectedRows::Expanded {
                    expansion: expansion.as_ref().expect("The spill page owns its spans").clone(),
                    rows: 0..rows,
                    input: None,
                };
                columns.push(Column::Selected(SelectedColumn { sources: Arc::new(vectors_out), cells }));
            } else {
                let cells = sources.iter().enumerate().flat_map(|(index, source)| {
                    (0..source.len).map(move |row| Some((index, row)))
                });
                let (column, _scratch) = gather_column_cells(|index| &sources[index], cells, rows, position, false, memory)?;
                lease.grow_to(lease.bytes().checked_add(column.retained_bytes()?).ok_or_else(size_error)?)?;
                columns.push(column);
            }
        }
        Self::settled(columns, rows, reservation)
    }

    fn spill_fragment_vector(&self, position: usize) -> Option<Option<FragmentVector<'_>>> {
        let owner = self.column_reservation(position);
        match &self.columns[position] {
            Column::Arrow { array, field, logical } if array.len() == self.len => {
                let absent = array.data_type() == &DataType::Null && field.is_nullable() && logical.as_ref() != Some(&LogicalType::Nothing);
                Some((!absent).then_some((array, field, logical, owner)))
            }
            Column::Selected(selected) if selected.cells.len() == self.len => {
                let (source, rows) = selected.cells.contiguous(0..self.len)?;
                if rows.start != 0 { return None; }
                match selected.sources.get(source)?.as_ref() {
                    Some((array, field, logical, custody)) if array.len() == self.len => {
                        Some(Some((array, field, logical, custody.as_ref().unwrap_or(owner))))
                    }
                    Some(_) => None,
                    None => Some(None),
                }
            }
            _ => None,
        }
    }

    pub fn take_rows_with_custody(
        sources: &[impl std::borrow::Borrow<Self>], rows: &[(usize, usize)], positions: &[usize],
        retain_sources: bool, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let source = |batch: usize| sources[batch].borrow();
        if rows.is_empty() || sources.iter().map(|source| source.borrow()).any(|source| positions.iter().any(|&position| position >= source.columns.len()))
            || rows.iter().any(|&(batch, row)| sources.get(batch).is_none_or(|source| row >= source.borrow().len))
        {
            return Err(invalid("column-gather", "Row position is outside its source batch"));
        }
        let mut reservation = memory.reserve(positions.len().saturating_mul(256).saturating_add(256))?;
        let mut columns = Vec::with_capacity(positions.len());
        for &position in positions {
            let (column, _scratch) = gather_column_cells(source, rows.iter().copied().map(Some), rows.len(), position, retain_sources, memory)?;
            let retained = column.retained_bytes()?;
            let lease = Arc::get_mut(&mut reservation).expect("ordered gather owns its reservation");
            lease.grow_to(lease.bytes().checked_add(retained).ok_or_else(size_error)?)?;
            columns.push(column);
        }
        Self::settled(columns, rows.len(), reservation)
    }

    /// A page of rows as columns of values, charged as each column is built.
    pub fn from_page(page: &OwnedPage, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = page.rows().first().map_or(0, |row| row.values.len());
        let bound = width.checked_mul(std::mem::size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(bound)?;
        let mut columns = Vec::with_capacity(width);
        for position in 0..width {
            let cells = page.len().checked_mul(std::mem::size_of::<Value>()).ok_or_else(size_error)?;
            let bytes = page.rows().iter().try_fold(cells, |bytes, row| {
                let value = row.values.get(position).ok_or_else(|| invalid("column-row", "A row is narrower than its page"))?;
                bytes.checked_add(value.retained_bytes()?).ok_or_else(size_error)
            })?;
            let lease = Arc::get_mut(&mut reservation).ok_or_else(|| invalid("column-size", "A column page's charge is shared"))?;
            lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
            let mut values = Vec::with_capacity(page.len());
            values.extend(page.rows().iter().map(|row| row.values[position].clone()));
            columns.push(Column::Values(values));
        }
        let output = Self { columns, len: page.len(), reservation, appended: Vec::new() };
        output.pack_evaluated(memory)
    }

    pub fn empty_with_width(width: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = width.checked_mul(std::mem::size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        Self::settled((0..width).map(|_| Column::Values(Vec::new())).collect(), 0, reservation)
    }

    /// Materialises every row, admitting the page's rows together before any is built.
    /// Rows share the page's charge, which ends when the last of them drops.
    pub fn rows(&self, memory: &Arc<MemoryBudget>) -> Result<OwnedPage> {
        let mut page = PageBuilder::new(self.len, memory)?;
        let mut bound = 0usize;
        for row in 0..self.len {
            let row_bound = self.columns.iter().try_fold(256usize, |bound, column| bound.checked_add(column.bound(row)?).ok_or_else(size_error))?;
            bound = bound.checked_add(row_bound).ok_or_else(size_error)?;
        }
        let reservation = memory.reserve(bound)?;
        for row in 0..self.len {
            let mut values = Vec::with_capacity(self.columns.len());
            for column in &self.columns {
                values.push(column.value(row)?);
            }
            page.push(OwnedRow::with_reservation(values, Arc::clone(&reservation))?)?;
        }
        Ok(page.finish())
    }
}

enum BatchReadCheck<'a> {
    Arrow { array: &'a dyn Array, check: CellReadCheck<'a> },
    Selected {
        column: &'a SelectedColumn,
        probe: Option<JoinProbeRows<'a>>,
        checks: Vec<Option<CellReadCheck<'a>>>,
        _reservation: Arc<MemoryReservation>,
    },
}

impl BatchReadCheck<'_> {
    fn validate(&mut self, row: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Arrow { array, check } => check.validate(*array, row),
            Self::Selected { column, probe, checks, .. } => {
                let column = *column;
                let cell = match probe {
                    Some(probe) => probe.next().flatten(),
                    None => column.cells.get(row),
                };
                let Some((source, offset)) = cell else { return Ok(()); };
                let Some((array, field, logical, _)) = &column.sources[source] else { return Ok(()); };
                if let Some(check) = &checks[source] {
                    check.validate(array.as_ref(), offset)
                } else {
                    checks[source] = Some(admit_cell_read(field, array.as_ref(), logical.as_ref(), offset, memory)?);
                    Ok(())
                }
            }
        }
    }
}

fn admit_cell_read<'a>(field: &'a ArrowField, array: &dyn Array, logical: Option<&LogicalType>, row: usize,
    memory: &Arc<MemoryBudget>) -> Result<CellReadCheck<'a>> {
    let derived;
    let _schema;
    let logical = match logical {
        Some(logical) => logical,
        None => {
            _schema = memory.reserve(field.size().checked_mul(8).ok_or_else(size_error)?)?;
            derived = rtdb_columnar::from_field(field)?;
            &derived
        }
    };
    if logical == &LogicalType::Nothing {
        return Err(rtdb_types::Anomaly::fault("xtdb/zero-leg-read", "The bottom type has no values to read"));
    }
    CellReadCheck::admit(field, array, logical, row, memory)
}

pub fn distinct_charges<'a>(leases: impl IntoIterator<Item = &'a Arc<MemoryReservation>>, memory: &Arc<MemoryBudget>) -> Result<usize> {
    fn count(lease: &Arc<MemoryReservation>, seen: &mut HashSet<*const MemoryReservation>, scratch: &mut MemoryReservation) -> Result<usize> {
        let pointer = Arc::as_ptr(lease);
        if seen.contains(&pointer) { return Ok(0); }
        let bytes = seen.len().checked_add(1).and_then(|count| count.checked_mul(64)).ok_or_else(size_error)?;
        scratch.grow_to(bytes)?;
        seen.insert(pointer);
        lease.backing().iter().try_fold(lease.bytes(), |bytes, source| {
            bytes.checked_add(count(source, seen, scratch)?).ok_or_else(size_error)
        })
    }

    let mut leases = leases.into_iter().peekable();
    let Some(first) = leases.next() else { return Ok(0); };
    if first.backing().is_empty() && leases.peek().is_none() { return Ok(first.bytes()); }
    let mut seen = HashSet::new();
    let mut scratch = memory.reserve(0)?;
    let scratch = Arc::get_mut(&mut scratch).expect("Charge inventory owns its reservation");
    let first = count(first, &mut seen, scratch)?;
    leases.try_fold(first, |bytes, lease| bytes.checked_add(count(lease, &mut seen, scratch)?).ok_or_else(size_error))
}

pub(crate) fn expansion_source(array: &ArrayRef, field: &Arc<ArrowField>, logical: &Option<LogicalType>, owner: &Arc<MemoryReservation>) -> Option<StoredVector> {
    let absent = array.data_type() == &DataType::Null && field.is_nullable() && logical.as_ref() != Some(&LogicalType::Nothing);
    (!absent).then(|| (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner))))
}

pub(crate) fn expanded_column(column: &Column, owner: &Arc<MemoryReservation>, expansion: &RowExpansion, rows: usize, memory: &Arc<MemoryBudget>)
    -> Result<(Column, Arc<MemoryReservation>)> {
    let (sources, input, charge) = match column {
        Column::Arrow { array, field, logical } => {
            let bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?.checked_add(512).ok_or_else(size_error)?;
            let charge = memory.reserve(bytes)?;
            (Arc::new(vec![expansion_source(array, field, logical, owner)]), None, charge)
        }
        Column::Selected(selected) => {
            let unfunded = selected.sources.iter().flatten().any(|(_, _, _, owner)| owner.is_none());
            let bytes = if unfunded {
                let base = selected.sources.len().checked_mul(size_of::<Option<StoredVector>>())
                    .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
                selected.sources.iter().flatten().try_fold(base, |bytes, (_, _, logical, _)| {
                    bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)
                })?
            } else { 512 };
            let charge = memory.reserve(bytes)?;
            let sources = if unfunded {
                Arc::new(selected.sources.iter().map(|source| source.as_ref().map(|(array, field, logical, custody)| {
                    (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(custody.as_ref().unwrap_or(owner))))
                })).collect())
            } else {
                Arc::clone(&selected.sources)
            };
            let input = Arc::new(ExpansionInput { rows: selected.cells.clone(), owner: Arc::clone(owner) });
            (sources, Some(input), charge)
        }
        Column::Values(_) => unreachable!("Row expansion requires Arrow input"),
    };
    let cells = SelectedRows::Expanded { expansion: expansion.clone(), rows: 0..rows, input };
    Ok((Column::Selected(SelectedColumn { sources, cells }), charge))
}

pub fn ordinal_column(len: usize, start: i64, name: &str, context: &dyn BatchWork)
    -> Result<(Column, Arc<MemoryReservation>)> {
    ordinal_column_by(len, name, context, |index| start + index as i64)
}

pub fn ordinal_column_by(len: usize, name: &str, context: &dyn BatchWork, mut ordinal: impl FnMut(usize) -> i64)
    -> Result<(Column, Arc<MemoryReservation>)> {
    let bound = len.checked_mul(std::mem::size_of::<i64>())
        .and_then(|bytes| bytes.checked_add(name.len())).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
    let reservation = context.memory().reserve(bound)?;
    let mut values = Vec::with_capacity(len);
    for index in 0..len {
        context.check_cancelled_at(index)?;
        values.push(ordinal(index));
    }
    let array = Arc::new(arrow_array::Int64Array::from(values));
    let field = Arc::new(ArrowField::new(name, DataType::Int64, false));
    let logical = Some(LogicalType::Scalar(rtdb_types::ScalarType::I64));
    Ok((Column::Arrow { array, field, logical }, reservation))
}

pub fn gather_column_rows<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: &[(usize, usize)], position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    gather_column_rows_iter(source, rows.iter().copied(), position, memory)
}

pub fn gather_column_rows_iter<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: impl ExactSizeIterator<Item = (usize, usize)> + Clone,
    position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let count = rows.len();
    gather_column_cells(source, rows.map(Some), count, position, false, memory)
}

pub async fn retain_list_spans<F: std::future::Future<Output = Result<()>>>(
    pages: &[ColumnBatch], memory: &Arc<MemoryBudget>, pause: impl Fn() -> F,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let [Column::Arrow { field, logical, .. }] = pages[0].columns.as_slice() else { return Ok(None); };
    let span_bytes = pages.len().checked_mul(size_of::<usize>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let source_bytes = size_of::<Option<StoredVector>>().checked_add(logical_bytes)
        .and_then(|bytes| bytes.checked_mul(pages.len()))
        .and_then(|bytes| bytes.checked_add(1024)).ok_or_else(size_error)?;
    let bound = span_bytes.checked_add(source_bytes).ok_or_else(size_error)?;
    let Some(mut charge) = memory.try_reserve(bound) else { return Ok(None) };
    let reservation = Arc::get_mut(&mut charge).expect("List spans own their metadata").split_off(span_bytes)?;
    let mut ends = Vec::with_capacity(pages.len());
    let mut sources = Vec::with_capacity(pages.len());
    let mut end = 0usize;
    for (index, page) in pages.iter().enumerate() {
        if index % 1024 == 0 {
            pause().await?;
        }
        let [Column::Arrow { array, field: other, logical: other_type }] = page.columns.as_slice() else { return Ok(None); };
        if other != field || other_type != logical || array.data_type() != field.data_type() || array.len() != page.len {
            return Ok(None);
        }
        end = end.checked_add(page.len).ok_or_else(size_error)?;
        ends.push(end);
        sources.push(expansion_source(array, other, other_type, page.column_reservation(0)));
    }
    let expansion = RowExpansion::PageSpans(Arc::new(PageSpans { ends, reservation }));
    let cells = SelectedRows::Expanded { expansion, rows: 0..end, input: None };
    Ok(Some((Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), charge)))
}

pub fn gather_list_pages(
    pages: &[ColumnBatch], rows: usize, context: &dyn BatchWork,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let positions = pages.iter().flat_map(|page| {
        let column = &page.columns[0];
        let owner = page.column_reservation(0);
        (0..page.len).map(move |row| Some((column, owner, row)))
    });
    take_arrow_rows(positions, rows, false, context.memory(), Some(context))
}

pub fn gather_nullable_column<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: &[Option<(usize, usize)>], position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    gather_nullable_column_iter(source, rows.iter().copied(), position, memory)
}

pub fn gather_nullable_column_iter<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: impl ExactSizeIterator<Item = Option<(usize, usize)>> + Clone,
    position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let count = rows.len();
    let (column, mut reservation) = gather_column_cells(source, rows, count, position, true, memory)?;
    let bytes = column.retained_bytes()?;
    let lease = Arc::get_mut(&mut reservation).expect("A nullable gather owns its reservation");
    if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
    Ok((column, reservation))
}

pub fn gather_join_probe(
    probe: Option<(&ColumnBatch, ProbeRuns)>, count: usize, width: usize,
    columns: &mut Vec<Column>, lease: &mut MemoryReservation,
) -> Result<()> {
    if width == 0 { return Ok(()); }
    let memory = Arc::clone(lease.budget());
    let probe = probe.map(|(batch, runs)| (batch, Arc::new(runs)));
    let expansion = probe.as_ref().map(|(_, runs)| RowExpansion::JoinProbe(Arc::clone(runs)));
    for position in 0..width {
        let (column, mut charge) = match &probe {
            Some((batch, runs)) => match &batch.columns[position] {
                Column::Values(_) => gather_column_cells(|_| *batch, runs.picks(), count, position, true, &memory)?,
                column => {
                    let expansion = expansion.as_ref().expect("A present probe has an expansion");
                    expanded_column(column, batch.column_reservation(position), expansion, count, &memory)?
                }
            },
            None => {
                let charge = memory.reserve(512)?;
                let cells = SelectedRows::Span(0..count);
                let sources = Arc::new(vec![None]);
                (Column::Selected(SelectedColumn { sources, cells }), charge)
            },
        };
        let bytes = column.retained_bytes()?;
        let charge = Arc::get_mut(&mut charge).expect("The probe gather owns its output reservation");
        if bytes <= charge.bytes() { charge.shrink_to(bytes)?; } else { charge.grow_to(bytes)?; }
        lease.absorb(charge)?;
        columns.push(column);
    }
    Ok(())
}

pub fn gather_column_cells<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: impl Iterator<Item = Option<(usize, usize)>> + Clone, count: usize,
    position: usize, retain_sources: bool, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let source = |index| {
        let batch = source(index);
        (&batch.columns[position], batch.column_reservation(position))
    };
    let evaluated = rows.clone().flatten().filter(|&(index, _)| matches!(source(index).0, Column::Values(_)));
    let len = evaluated.clone().count();
    let converted = if len != 0 {
        let _scratch = memory.reserve(len.checked_mul(size_of::<&Value>()).ok_or_else(size_error)?)?;
        let mut values = Vec::with_capacity(len);
        for (index, row) in evaluated {
            let Column::Values(column) = source(index).0 else { unreachable!("Only evaluated cells were selected") };
            values.push(column.get(row).ok_or_else(|| invalid("column-row", "Column row is outside its page"))?);
        }
        Some(pack_evaluated_cells(&values, memory, rtdb_columnar::copy_array_refs)?)
    } else { None };
    let mut next_evaluated = 0;
    let picks = rows.map(|cell| cell.map(|(index, row)| {
        let (column, charge) = source(index);
        if matches!(column, Column::Values(_)) {
            let (column, charge) = converted.as_ref().expect("Evaluated gather cells were packed");
            let row = next_evaluated;
            next_evaluated += 1;
            (column, charge, row)
        } else {
            (column, charge, row)
        }
    }));
    take_arrow_rows(picks, count, retain_sources, memory, None)
}

pub fn take_arrow_rows<'a>(
    rows: impl Iterator<Item = Option<(&'a Column, &'a Arc<MemoryReservation>, usize)>>, count: usize,
    retain_sources: bool, memory: &Arc<MemoryBudget>, context: Option<&dyn BatchWork>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let base = count.checked_mul(std::mem::size_of::<(usize, usize)>())
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
    let mut scratch = memory.reserve(base)?;
    let lease = Arc::get_mut(&mut scratch).expect("An Arrow gather owns its reservation");
    let mut sources = Vec::new();
    let mut positions = HashMap::new();
    let mut cells = Vec::with_capacity(count);
    let mut keep_selection = retain_sources;
    let mut name = "";
    let mut missing = None;
    for (row, cell) in rows.enumerate() {
        if let Some(context) = context { context.check_cancelled_at(row)?; }
        let Some((column, reservation, row)) = cell else {
            let index = *missing.get_or_insert_with(|| {
                let index = sources.len();
                sources.push(None);
                index
            });
            cells.push((index, 0));
            continue;
        };
        let (source, offset, vector, custody) = match column {
            Column::Arrow { array, field, logical } => {
                name = field.name();
                let null = array.data_type() == &DataType::Null;
                let absent = null && field.is_nullable() && logical.as_ref() != Some(&LogicalType::Nothing);
                keep_selection |= nested_layout(array.data_type()) || (null && !absent);
                if array.is_null(row) && matches!(array.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary) {
                    keep_selection |= flat_copy_bytes(field, array.as_ref(), row)? != 0;
                }
                let vector = (!absent).then_some((array, field, logical));
                (0, row, vector, Some(reservation))
            }
            Column::Selected(column) => {
                keep_selection = true;
                let (source, offset) = column.cells.get(row).expect("A gather position is inside its source");
                let stored = column.sources[source].as_ref();
                let vector = stored.map(|(array, field, logical, _)| (array, field, logical));
                if let Some((_, field, _)) = vector { name = field.name(); }
                (source, offset, vector, stored.map(|(_, _, _, owner)| owner.as_ref().unwrap_or(reservation)))
            }
            Column::Values(_) => unreachable!("An Arrow gather reads only Arrow columns"),
        };
        let key = (std::ptr::from_ref(column), source);
        let input = if let Some(&input) = positions.get(&key) {
            input
        } else {
            let mut bytes = lease.bytes().checked_add(384).ok_or_else(size_error)?;
            if let Some((_, field, logical)) = vector {
                let schema = field.size().checked_mul(8).ok_or_else(size_error)?;
                let logical_size = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
                bytes = bytes.checked_add(schema).and_then(|bytes| bytes.checked_add(logical_size)).ok_or_else(size_error)?;
            }
            lease.grow_to(bytes)?;
            let input = sources.len();
            sources.push(vector.map(|(array, field, logical)| (Arc::clone(array), Arc::clone(field), logical.clone(), custody.cloned())));
            positions.insert(key, input);
            input
        };
        cells.push((input, offset));
    }
    let cells = Arc::new(cells);
    let has_missing_fixed_binary = sources.iter().any(Option::is_none) && sources.iter().flatten()
        .any(|(array, ..)| matches!(array.data_type(), DataType::FixedSizeBinary(_)));
    let column = if keep_selection || has_missing_fixed_binary {
        Column::Selected(SelectedColumn::new(sources, cells))
    } else {
        let base = cells.len().checked_mul(64).and_then(|bytes| lease.bytes().checked_add(bytes)).ok_or_else(size_error)?;
        let bound = cells.iter().try_fold(base, |bound, &(source, row)| {
            let Some((array, field, ..)) = &sources[source] else { return Ok(bound) };
            flat_copy_bytes(field, array.as_ref(), row)?.checked_mul(4)
                .and_then(|bytes| bound.checked_add(bytes)).ok_or_else(size_error)
        })?;
        lease.grow_to(bound)?;
        gather_cells(sources, &cells, name)?
    };
    Ok((column, scratch))
}

pub fn flat_copy_bytes(field: &ArrowField, array: &dyn Array, row: usize) -> Result<usize> {
    use arrow_array::cast::AsArray;
    Ok(match array.data_type() {
        DataType::Boolean => 1,
        DataType::Utf8 => array.as_string::<i32>().value(row).len(),
        DataType::Binary => array.as_binary::<i32>().value(row).len(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).len(),
        DataType::LargeBinary => array.as_binary::<i64>().value(row).len(),
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| size_error())?,
        ty => match ty.primitive_width() {
            Some(width) => width,
            None => rtdb_columnar::estimate_copy_cell_bytes(field, array, row)?,
        },
    })
}

/// A temporal column as microsecond UTC timestamps; an upper bound at the end of time reads as null.
pub fn times(name: &str, times: impl Iterator<Item = Timestamp>, upper: bool) -> Column {
    let array = arrow_array::TimestampMicrosecondArray::from_iter(times.map(|time| (!(upper && time == Timestamp::MAX)).then_some(time.0))).with_timezone("UTC");
    let logical = LogicalType::Scalar(rtdb_types::ScalarType::Timestamp { unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) });
    Column::Arrow { array: Arc::new(array), field: Arc::new(ArrowField::new(name, DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), upper)),
        logical: Some(if upper { logical.maybe() } else { logical }) }
}

pub fn gather_cells(children: Vec<Option<StoredVector>>, cells: &Arc<Vec<(usize, usize)>>, name: &str) -> Result<Column> {
    let Some((_, field, logical, _)) = children.iter().flatten().next().cloned() else {
        return Ok(Column::Arrow {
            array: Arc::new(arrow_array::NullArray::new(cells.len())),
            field: Arc::new(ArrowField::new(name, DataType::Null, true)),
            logical: Some(LogicalType::Null),
        });
    };
    let uniform = children.iter().all(|child| child.as_ref().is_some_and(|(_, other, other_logical, _)| other == &field && other_logical == &logical));
    if uniform {
        let arrays: Vec<&dyn Array> = children.iter().flatten().map(|(array, ..)| array.as_ref()).collect();
        let flat_layout = flat(field.data_type());
        if flat_layout || arrays.iter().all(|array| can_interleave_layout(*array, false)) {
            match interleave(&arrays, cells) {
                Ok(array) => return Ok(Column::Arrow { array, field, logical }),
                Err(error) if flat_layout => return Err(error),
                Err(_) => {}
            }
        }
    }
    if !uniform {
        if let Some(column) = joined_nullable(&children, cells, &field, &logical)? { return Ok(column); }
        if let Some(column) = joined_union(&children, cells, name)? { return Ok(column); }
    }
    Ok(Column::Selected(SelectedColumn::new(children, Arc::clone(cells))))
}

fn joined_nullable(children: &[Option<StoredVector>], cells: &[(usize, usize)],
    field: &ArrowField, logical: &Option<LogicalType>) -> Result<Option<Column>> {
    let Some(logical) = logical else { return Ok(None) };
    if matches!(field.data_type(), DataType::Union(..)) { return Ok(None); }
    let nullable = logical.clone().maybe();
    for (array, other_field, other_logical, _) in children.iter().flatten() {
        if other_field.data_type() != field.data_type() || other_field.metadata() != field.metadata()
            || other_logical.as_ref().is_none_or(|other| other.clone().maybe() != nullable)
            || !can_interleave_layout(array.as_ref(), false) {
            return Ok(None);
        }
    }
    let selected: Vec<_> = cells.iter().map(|&(source, row)| {
        if children[source].is_some() { (source, row) } else { (children.len(), 0) }
    }).collect();
    let nulls = arrow_array::new_null_array(field.data_type(), usize::from(children.iter().any(Option::is_none)));
    let arrays: Vec<_> = children.iter().map(|child| child.as_ref().map_or(nulls.as_ref(), |(array, ..)| array.as_ref()))
        .chain(std::iter::once(nulls.as_ref())).collect();
    match interleave(&arrays, &selected) {
        Ok(array) => Ok(Some(Column::Arrow { array, field: Arc::new(field.clone().with_nullable(true)), logical: Some(nullable) })),
        Err(error) if flat(field.data_type()) => Err(error),
        Err(_) => Ok(None),
    }
}

fn joined_union(children: &[Option<StoredVector>], cells: &[(usize, usize)], name: &str) -> Result<Option<Column>> {
    enum Layout<'a> { Missing, Scalar(i8, &'a dyn Array), Union(&'a UnionArray, Vec<Option<i8>>) }
    let mut logicals = Vec::with_capacity(children.len());
    for child in children {
        match child {
            None => logicals.push(&LogicalType::Null),
            Some((_, field, Some(logical), _)) if flat(field.data_type()) => logicals.push(logical),
            _ => return Ok(None),
        }
    }
    let logical = LogicalType::join_all(logicals.iter().copied());
    let target = rtdb_columnar::to_field(name, &logical)?;
    let DataType::Union(legs, arrow_schema::UnionMode::Dense) = target.data_type() else { return Ok(None) };
    let leg_of = |field: &ArrowField| {
        let mut found = legs.iter().filter(|(_, leg)| leg.data_type() == field.data_type() && leg.metadata() == field.metadata());
        let (id, _) = found.next()?;
        found.next().is_none().then_some(id)
    };
    let null_leg = legs.iter().find(|(_, leg)| leg.data_type() == &DataType::Null).map(|(id, _)| id);
    let mut layouts = Vec::with_capacity(children.len());
    for child in children {
        let Some((array, field, ..)) = child else { layouts.push(Layout::Missing); continue; };
        layouts.push(match field.data_type() {
            DataType::Union(source_legs, _) => {
                let union = array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("column-gather", "A union source is not a union"))?;
                let mut map = vec![None; source_legs.iter().map(|(id, _)| id as usize + 1).max().unwrap_or(0)];
                for (id, leg) in source_legs.iter() {
                    let Some(target) = leg_of(leg) else { return Ok(None) };
                    map[id as usize] = Some(target);
                }
                Layout::Union(union, map)
            }
            _ => match leg_of(field) { Some(leg) => Layout::Scalar(leg, array.as_ref()), None => return Ok(None) },
        });
    }
    let mut picks: Vec<Vec<(usize, usize)>> = vec![Vec::new(); legs.iter().map(|(id, _)| id as usize + 1).max().unwrap_or(0)];
    let mut ids = Vec::with_capacity(cells.len());
    let mut offsets = Vec::with_capacity(cells.len());
    for &(source, row) in cells {
        let (leg, offset) = match &layouts[source] {
            Layout::Scalar(leg, array) if !array.is_null(row) => (*leg, row),
            Layout::Missing | Layout::Scalar(..) => match null_leg { Some(leg) => (leg, row), None => return Ok(None) },
            Layout::Union(union, map) => match map.get(union.type_id(row) as usize).copied().flatten() {
                Some(leg) => (leg, union.value_offset(row)),
                None => return Err(invalid("column-gather", "A union cell names no leg")),
            },
        };
        let picked = &mut picks[leg as usize];
        offsets.push(i32::try_from(picked.len()).map_err(|_| invalid("column-gather", "A union leg exceeds i32 offsets"))?);
        picked.push((source, offset));
        ids.push(leg);
    }
    let children = legs.iter().map(|(id, leg)| -> Result<ArrayRef> {
        let picked = &picks[id as usize];
        if leg.data_type() == &DataType::Null { return Ok(Arc::new(arrow_array::NullArray::new(picked.len()))); }
        let empty = arrow_array::new_empty_array(leg.data_type());
        let arrays: Vec<&dyn Array> = layouts.iter().map(|layout| match layout {
            Layout::Scalar(source, array) if *source == id => *array,
            Layout::Missing | Layout::Scalar(..) => empty.as_ref(),
            Layout::Union(union, map) => map.iter().position(|target| *target == Some(id)).map_or(empty.as_ref(), |source| union.child(source as i8).as_ref()),
        }).collect();
        arrow_select::interleave::interleave(&arrays, picked).map_err(|error| invalid("column-gather", error))
    }).collect::<Result<Vec<_>>>()?;
    let array = UnionArray::try_new(legs.clone(), arrow_buffer::ScalarBuffer::from(ids), Some(arrow_buffer::ScalarBuffer::from(offsets)), children)
        .map_err(|error| invalid("column-gather", error))?;
    Ok(Some(Column::Arrow { array: Arc::new(array), field: Arc::new(target), logical: Some(logical) }))
}

pub fn interleave(arrays: &[&dyn Array], cells: &[(usize, usize)]) -> Result<ArrayRef> {
    rtdb_columnar::interleave(arrays, cells).map_err(|error| invalid("column-gather", error))
}

pub fn fragment_column(array: ArrayRef, field: Arc<ArrowField>, logical: Option<LogicalType>,
    owner: &Arc<MemoryReservation>) -> Column {
    if !nested_layout(array.data_type()) {
        return Column::Arrow { array, field, logical };
    }
    let cells = SelectedRows::Span(0..array.len());
    let sources = Arc::new(vec![Some((array, field, logical, Some(Arc::clone(owner))))]);
    Column::Selected(SelectedColumn { sources, cells })
}

/// The scalar a column's cells read as, where its logical type is one scalar, nullable or not: a nullable column's
/// cells read as its scalar's or as null, so the kernels treat the two alike.
pub fn plain_scalar(logical: &LogicalType) -> Option<&rtdb_types::ScalarType> {
    match logical {
        LogicalType::Scalar(scalar) => Some(scalar),
        LogicalType::Maybe(inner) => match inner.as_ref() { LogicalType::Scalar(scalar) => Some(scalar), _ => None },
        _ => None,
    }
}

/// Scalars whose cells survive a copy through their own Arrow layout unchanged, with no admission or validation on the way.
pub fn copyable(scalar: &rtdb_types::ScalarType) -> bool {
    use rtdb_types::ScalarType as S;
    matches!(scalar, S::Bool | S::I8 | S::I16 | S::I32 | S::I64 | S::F32 | S::F64 | S::Utf8 | S::Binary | S::Uuid | S::U8 | S::U16 | S::U32 | S::U64 | S::FixedSizeBinary(_) | S::Timestamp { .. })
}

/// The column's array where it already holds exactly what copying its cells into `field`, the layout of `target`,
/// would build; `None` where the cells must be copied.
pub fn conform(column: &Column, target: &LogicalType, field: &ArrowField) -> Option<ArrayRef> {
    let Column::Arrow { array, field: source, logical: Some(logical) } = column else { return None };
    if array.len() == 1
        && logical == target
        && array.data_type() == field.data_type()
        && source.metadata().is_empty()
        && field.metadata().is_empty()
        && let DataType::RunEndEncoded(_, child) = field.data_type()
        && child.metadata().is_empty()
        && matches!(child.data_type(), DataType::Utf8 | DataType::Binary)
        && (rtdb_columnar::ArrowCell { field: source, array: array.as_ref(), row: 0 })
            .is_null().is_ok_and(|is_null| !is_null)
    {
        return Some(Arc::clone(array));
    }
    conform_array(array, logical, target, field)
}

pub fn relayout_output(column: &Column, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
    -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    if let Column::Selected(column) = column {
        return column.relayout_result(target, field, memory, false);
    }
    let Column::Arrow { array, field: source, logical: Some(logical) } = column else { return Ok(None) };
    let stable = stable_read_layout(logical, source);
    if (!stable && (array.data_type() != source.data_type() || !stable_encoded_result_layout(logical, source)))
        || logical.unencoded().join(target) != *target
    {
        return Ok(None);
    }
    let bound = match rtdb_columnar::arrow_relayout_bound(array.as_ref(), source, field) {
        Ok(bound) => bound,
        Err(error) if stable => return Err(error),
        Err(_) => return Ok(None),
    };
    let Ok(scratch) = memory.reserve(bound) else { return Ok(None) };
    let Ok((physical, array)) = rtdb_columnar::relayout_arrow_column(Arc::clone(array), source, field) else { return Ok(None) };
    if physical.data_type() != field.data_type() || (!target.nullable() && array.logical_null_count() != 0) {
        return Ok(None);
    }
    Ok(Some((array, scratch)))
}

pub fn relayout_spatial_probe_output(
    column: &Column, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    match column {
        Column::Selected(column) => column.relayout_result(target, field, memory, true),
        _ => relayout_output(column, target, field, memory),
    }
}

impl SelectedColumn {
    pub fn copy_mixed_result(&self, column: &Column, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let base = self.cells.len().checked_mul(192).and_then(|bytes| bytes.checked_add(field.size().checked_mul(8)?))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let mut scratch = memory.reserve(base)?;
        let mut arrays = Vec::new();
        let mut inputs = HashMap::new();
        let mut picks = Vec::with_capacity(self.cells.len());
        let mut declined = Vec::new();
        let mut widen = Vec::new();
        let mut bytes = base;
        for (row, (source, offset)) in self.cells.iter().enumerate() {
            let vector = self.sources[source].as_ref();
            let direct = vector.and_then(|(array, source, logical, _)| {
                exact_result_cell(rtdb_columnar::ArrowCell { array: array.as_ref(), field: source, row: offset }, logical.as_ref(), target, field, memory)
            });
            if let Some(cell) = direct {
                let source = *inputs.entry(std::ptr::from_ref(cell.array).addr()).or_insert_with(|| {
                    arrays.push(cell.array);
                    arrays.len() + 1
                });
                let size = rtdb_columnar::estimate_copy_cell_bytes(field, cell.array, cell.row)?;
                bytes = size.checked_mul(4).and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)?;
                picks.push((source, cell.row));
            } else if matches!(target, LogicalType::Union(_)) && vector.is_some_and(|(_, source, logical, _)| {
                logical.as_ref().is_some_and(|logical| {
                    (plain_scalar(logical).is_some_and(copyable) && stable_read_layout(logical, source)
                        && logical.join(target) == *target)
                    || exact_nested_result_leg(logical, source, target, field)
                })
            }) {
                picks.push((1, widen.len()));
                widen.push((source, offset));
            } else {
                picks.push((0, declined.len()));
                declined.push(row);
            }
        }
        if (arrays.is_empty() && widen.is_empty()) || declined.is_empty() { return Ok(None); }

        let widened = if widen.is_empty() { None } else {
            let selected = Self { sources: Arc::clone(&self.sources), cells: SelectedRows::Picks(Arc::new(widen)) };
            let Some(output) = selected.relayout(target, field, memory, true, false)? else { return Ok(None); };
            Some(output)
        };
        let (adapted, _adapted_charge) = rtdb_columnar::copy_evaluated_cells(target, declined.len(), memory,
            |row| column.bound(declined[row]), |row| column.value(declined[row]))?;
        let widened_array = widened.as_ref().map_or(adapted.as_ref(), |(array, _)| array.as_ref());
        for array in std::iter::once(adapted.as_ref()).chain(widened.as_ref().map(|(array, _)| array.as_ref())) {
            for row in 0..array.len() {
                let size = rtdb_columnar::estimate_copy_cell_bytes(field, array, row)?;
                bytes = size.checked_mul(4).and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)?;
            }
        }
        let arrays = [adapted.as_ref(), widened_array].into_iter().chain(arrays).collect::<Vec<_>>();
        Arc::get_mut(&mut scratch).expect("Mixed selection owns its scratch").grow_to(bytes)?;
        let array = copy_selected_cells(&arrays, &picks)?;
        Ok(Some((array, scratch)))
    }

    fn relayout_result(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>, compact_sources: bool)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        if let Some(output) = self.relayout(target, field, memory, compact_sources, false)? {
            return Ok(Some(output));
        }
        if self.cells.iter().any(|(source, _)| self.sources[source].as_ref().is_some_and(|(_, field, _, _)| has_run_end_child(field)))
            && let Ok(Some(output)) = self.relayout(target, field, memory, compact_sources, true)
        {
            return Ok(Some(output));
        }
        self.gather_scalar_result(target, field, memory)
    }

    fn gather_scalar_result(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let Some(scalar) = plain_scalar(target).filter(|scalar| copyable(scalar)) else { return Ok(None); };
        let base = self.cells.len().checked_mul(192)
            .and_then(|bytes| bytes.checked_add(field.size().checked_mul(8)?))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let Ok(mut scratch) = memory.reserve(base) else { return Ok(None); };
        let mut layouts = HashMap::new();
        let mut arrays = Vec::new();
        let mut picks = Vec::with_capacity(self.cells.len());
        let null_bytes = rtdb_columnar::estimate_null_copy_cell_bytes(field)?;
        let mut bound = base;
        for (source, row) in self.cells.iter() {
            let mut pick = None;
            let mut bytes = null_bytes;
            if let Some((array, source_field, logical, _)) = &self.sources[source] {
                let Some(logical) = logical else { return Ok(None); };
                let cell = rtdb_columnar::ArrowCell { field: source_field, array: array.as_ref(), row };
                let Ok(active) = cell.physical() else { return Ok(None); };
                let key = (source, std::ptr::from_ref(active.field), std::ptr::from_ref(active.array).addr());
                let input = match layouts.entry(key) {
                    std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let Ok((_, actual)) = cell.logical_position(Some(logical)) else { return Ok(None); };
                        let index = if actual == LogicalType::Null && active.field.data_type() == &DataType::Null && active.field.is_nullable() {
                            None
                        } else if plain_scalar(&actual) == Some(scalar) && rtdb_columnar::execution_type(&actual) == actual
                            && active.field.data_type() == field.data_type() && active.field.metadata() == field.metadata()
                        {
                            let index = arrays.len();
                            arrays.push(active.array);
                            Some(index)
                        } else { return Ok(None); };
                        *entry.insert(index)
                    }
                };
                if let Some(input) = input && active.array.is_valid(active.row) {
                    pick = Some((input, active.row));
                    let Ok(size) = rtdb_columnar::estimate_copy_cell_bytes(field, active.array, active.row) else { return Ok(None); };
                    bytes = size;
                }
            }
            if pick.is_none() && !target.nullable() { return Ok(None); }
            bound = bytes.checked_mul(4).and_then(|bytes| bound.checked_add(bytes)).ok_or_else(size_error)?;
            picks.push(pick);
        }
        let lease = Arc::get_mut(&mut scratch).expect("A selected scalar result owns its scratch");
        if lease.grow_to(bound).is_err() { return Ok(None); }
        let empty;
        if arrays.is_empty() {
            empty = arrow_array::new_empty_array(field.data_type());
            arrays.push(empty.as_ref());
        }
        let Ok(array) = rtdb_columnar::copy_nullable_cells(&arrays, &picks) else { return Ok(None); };
        Ok(Some((array, scratch)))
    }

    pub fn relayout(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>, compact_sources: bool, allow_encoded: bool)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let base = self.cells.len().checked_mul(64).and_then(|bytes| self.sources.len().checked_mul(128).and_then(|extra| bytes.checked_add(extra)))
            .and_then(|bytes| field.size().checked_mul(8).and_then(|extra| bytes.checked_add(extra))).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let Ok(mut scratch) = memory.reserve(base) else { return Ok(None); };
        let mut counts = vec![0; self.sources.len()];
        for (source, _) in self.cells.iter() { counts[source] += 1; }
        let mut positions = vec![0; self.sources.len()];
        let mut arrays = Vec::new();
        let mut row_indices = None;
        let mut rows_by_source = None;
        let null = ArrowField::new(field.name(), DataType::Null, true);
        for (position, source) in self.sources.iter().enumerate().filter(|(position, _)| counts[*position] != 0) {
            let (source, mut array, logical) = match source {
                Some((array, source, Some(logical), _)) if *logical != LogicalType::Nothing
                    && (stable_read_layout(logical, source) || allow_encoded && array.data_type() == source.data_type()
                        && stable_encoded_result_layout(logical, source)) =>
                {
                    (source.as_ref(), Arc::clone(array), logical)
                }
                Some(_) => return Ok(None),
                None => (&null, Arc::new(arrow_array::NullArray::new(1)) as ArrayRef, &LogicalType::Null),
            };
            let array = if source.data_type() == field.data_type() && logical.clone().maybe() == target.clone().maybe() {
                array
            } else {
                if logical.unencoded().join(target) != *target { return Ok(None); }
                let reserve_relayout = |scratch: &mut Arc<MemoryReservation>, array: &dyn Array| -> Result<bool> {
                    let bound = rtdb_columnar::arrow_relayout_bound(array, source, field)?;
                    let lease = Arc::get_mut(scratch).expect("A selection owns its scratch");
                    Ok(lease.grow_to(lease.bytes().checked_add(bound).ok_or_else(size_error)?).is_ok())
                };
                let missing = self.sources[position].is_none();
                let compact = (compact_sources || allow_encoded && has_run_end_child(source)) && !missing;
                if compact || !reserve_relayout(&mut scratch, array.as_ref())? {
                    if missing || (!compact && counts[position] >= array.len()) { return Ok(None); }
                    let groups = rows_by_source.get_or_insert_with(|| {
                        let mut groups = counts.iter().map(|&count| Vec::with_capacity(count)).collect::<Vec<_>>();
                        for (index, (source, row)) in self.cells.iter().enumerate() {
                            groups[source].push((index, row));
                        }
                        groups
                    });
                    let row_indices = row_indices.get_or_insert_with(|| self.cells.iter().map(|(_, row)| row).collect::<Vec<_>>());
                    let picks = groups[position].iter().enumerate().map(|(offset, &(index, row))| {
                        row_indices[index] = offset;
                        (0, row)
                    }).collect::<Vec<_>>();
                    let lease = Arc::get_mut(&mut scratch).expect("a selection owns its scratch");
                    let bound = picks.iter().try_fold(lease.bytes(), |bytes, &(_, row)| {
                        rtdb_columnar::estimate_copy_cell_bytes(source, array.as_ref(), row)?.checked_mul(4)
                            .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
                    })?;
                    if lease.grow_to(bound).is_err() { return Ok(None); }
                    let Ok(compact) = copy_selected_cells(&[array.as_ref()], &picks) else { return Ok(None); };
                    array = compact;
                    if !reserve_relayout(&mut scratch, array.as_ref())? { return Ok(None); }
                }
                let Ok((physical, array)) = rtdb_columnar::relayout_arrow_column(array, source, field) else { return Ok(None); };
                if physical.data_type() != field.data_type() { return Ok(None); }
                array
            };
            if !can_interleave_layout(array.as_ref(), true) { return Ok(None); }
            positions[position] = arrays.len();
            arrays.push(array);
        }
        if arrays.is_empty() { return Ok(None); }
        let picks = self.cells.iter().enumerate().map(|(index, (source, row))| {
            let row = if self.sources[source].is_some() {
                row_indices.as_ref().map_or(row, |rows| rows[index])
            } else { 0 };
            (positions[source], row)
        }).collect::<Vec<_>>();
        let lease = Arc::get_mut(&mut scratch).expect("A selection owns its scratch");
        let bound = picks.iter().try_fold(lease.bytes(), |bytes, &(source, row)| {
            rtdb_columnar::estimate_copy_cell_bytes(field, arrays[source].as_ref(), row)?.checked_mul(4)
                .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
        })?;
        if lease.grow_to(bound).is_err() { return Ok(None); }
        let arrays = arrays.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
        let Ok(array) = copy_selected_cells(&arrays, &picks) else { return Ok(None); };
        if !target.nullable() && array.logical_null_count() != 0 { return Ok(None); }
        Ok(Some((array, scratch)))
    }
}

fn exact_result_cell<'a>(cell: rtdb_columnar::ArrowCell<'a>, logical: Option<&LogicalType>, target: &LogicalType,
    field: &ArrowField, memory: &Arc<MemoryBudget>) -> Option<rtdb_columnar::ArrowCell<'a>> {
    let scalar = plain_scalar(target).is_some_and(copyable);
    let (selected, actual) = if scalar {
        cell.logical_position(logical).ok()?
    } else {
        (cell, logical.cloned().or_else(|| rtdb_columnar::from_field(cell.field).ok())?)
    };
    let exact = selected.field.data_type() == field.data_type() && selected.field.metadata() == field.metadata()
        && selected.array.data_type() == field.data_type() && selected.row < selected.array.len()
        && actual != LogicalType::Nothing && stable_read_layout(&actual, selected.field)
        && (actual == *target || actual.clone().maybe() == *target
            || plain_scalar(&actual).is_some_and(|actual| plain_scalar(target) == Some(actual)));
    if !exact || (!target.nullable() && selected.array.is_null(selected.row)) {
        return None;
    }
    if !scalar { admit_cell_read(selected.field, selected.array, Some(&actual), selected.row, memory).ok()?; }
    Some(selected)
}

fn exact_nested_result_leg(logical: &LogicalType, source: &ArrowField, target: &LogicalType, field: &ArrowField) -> bool {
    let (LogicalType::Union(legs), DataType::Union(layouts, arrow_schema::UnionMode::Dense)) = (target, field.data_type())
        else { return false; };
    if !matches!(logical, LogicalType::Struct(_) | LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), .. })
        || !legs.contains(logical) || !plain_result_children(logical) || source.is_nullable()
    {
        return false;
    }
    rtdb_columnar::leg_name(logical).is_ok_and(|name| layouts.iter().any(|(_, leg)| {
        *leg.name() == name && leg.data_type() == source.data_type() && leg.metadata() == source.metadata()
    }))
}

fn plain_result_children(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Scalar(scalar) => copyable(scalar) && !matches!(scalar,
            rtdb_types::ScalarType::U8 | rtdb_types::ScalarType::U16 | rtdb_types::ScalarType::U32 | rtdb_types::ScalarType::U64),
        LogicalType::Null => true,
        LogicalType::Maybe(inner) => plain_result_children(inner),
        LogicalType::Struct(fields) => fields.values().all(plain_result_children),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => plain_result_children(element),
        _ => false,
    }
}

fn has_run_end_child(field: &ArrowField) -> bool {
    match field.data_type() {
        DataType::RunEndEncoded(..) => true,
        DataType::Struct(fields) => fields.iter().any(|field| has_run_end_child(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) => has_run_end_child(field),
        _ => false,
    }
}

pub fn stable_encoded_result_layout(logical: &LogicalType, field: &ArrowField) -> bool {
    if !has_run_end_child(field) { return false; }
    let plain = logical.unencoded();
    plain != *logical && plain_result_children(&plain)
        && rtdb_columnar::to_field(field.name(), logical).is_ok_and(|canonical| canonical == *field)
}

pub fn stable_read_layout(logical: &LogicalType, field: &ArrowField) -> bool {
    stable_values(logical) && rtdb_columnar::execution_type(logical) == *logical && rtdb_columnar::from_field(field).is_ok_and(|ty| ty == *logical)
}

fn readable_list_type(logical: &LogicalType, field: &ArrowField, numeric_unions: bool) -> bool {
    fn readable(field: &ArrowField) -> bool {
        match field.data_type() {
            DataType::Null => field.is_nullable(),
            DataType::Union(..) => false,
            DataType::Struct(fields) => fields.iter().all(|child| readable(child)),
            DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => readable(child),
            _ => true,
        }
    }
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    match (logical, field.data_type()) {
        (LogicalType::Null, DataType::Null) => true,
        (LogicalType::List { kind: kind @ (ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set), .. },
         DataType::List(child) | DataType::FixedSizeList(child, _)) => readable(child)
            || (numeric_unions && *kind != ListKind::Set && readable_numeric_union(child)),
        _ => false,
    }
}

fn readable_mixed_unnest_layout(logical: &LogicalType, field: &ArrowField, lists: bool) -> bool {
    if !field.metadata().is_empty() { return false; }
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    match field.data_type() {
        DataType::List(child) if lists => {
            let LogicalType::List { kind: ListKind::List, element } = logical else { return false; };
            readable_mixed_unnest_layout(element, child, false)
        }
        DataType::Union(fields, arrow_schema::UnionMode::Dense) => fields.iter().all(|(_, child)| {
            !matches!(child.data_type(), DataType::Union(..))
                && rtdb_columnar::from_field(child).is_ok_and(|actual| {
                    // A named leg can override the physical type in a logical read of the same cell.
                    let name_agrees = match logical {
                        LogicalType::Union(legs) => legs.iter().all(|leg| {
                            !rtdb_columnar::leg_name(leg).is_ok_and(|name| name == *child.name())
                                || *leg == actual || leg.clone().maybe() == actual
                        }),
                        _ => true,
                    };
                    name_agrees && readable_mixed_unnest_layout(&actual, child, lists)
                })
        }),
        DataType::Null => field.is_nullable(),
        DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => true,
        _ => false,
    }
}

fn stable_values(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Null | LogicalType::Nothing => true,
        LogicalType::Scalar(scalar) => copyable(scalar) || matches!(scalar,
            rtdb_types::ScalarType::F16 | rtdb_types::ScalarType::DateDay | rtdb_types::ScalarType::DateMilli
            | rtdb_types::ScalarType::Decimal { .. } | rtdb_types::ScalarType::Time { .. }
            | rtdb_types::ScalarType::Duration(_) | rtdb_types::ScalarType::Interval(_)
            | rtdb_types::ScalarType::IntervalMonthDayMicro | rtdb_types::ScalarType::Keyword
            | rtdb_types::ScalarType::Transit | rtdb_types::ScalarType::Oid
            | rtdb_types::ScalarType::RegClass | rtdb_types::ScalarType::RegProc),
        LogicalType::Maybe(ty) => stable_values(ty),
        LogicalType::Struct(fields) => fields.values().all(stable_values),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set | ListKind::Map { .. }, element } => {
            **element != LogicalType::Nothing && stable_values(element)
        }
        LogicalType::Union(legs) => legs.iter().all(stable_values),
        _ => false,
    }
}

fn conform_array(array: &ArrayRef, logical: &LogicalType, target: &LogicalType, field: &ArrowField) -> Option<ArrayRef> {
    if !field.is_nullable() && array.null_count() != 0 { return None; }
    let strip = |logical: &LogicalType| match logical { LogicalType::Maybe(inner) => inner.as_ref().clone(), other => other.clone() };
    match (strip(logical), strip(target)) {
        (LogicalType::Null | LogicalType::Nothing, LogicalType::Null | LogicalType::Nothing)
            if array.data_type() == &DataType::Null && field.data_type() == &DataType::Null => Some(Arc::clone(array)),
        (LogicalType::Scalar(scalar), LogicalType::Scalar(expected)) => {
            let kept = copyable(&scalar) || scalar == rtdb_types::ScalarType::DateDay;
            (scalar == expected && kept && array.data_type() == field.data_type()).then(|| Arc::clone(array))
        }
        (LogicalType::Union(legs), LogicalType::Union(expected)) => {
            let kept = legs.iter().all(|leg| match leg {
                LogicalType::Scalar(scalar) => copyable(scalar) || matches!(scalar,
            rtdb_types::ScalarType::F16 | rtdb_types::ScalarType::DateDay | rtdb_types::ScalarType::DateMilli
            | rtdb_types::ScalarType::Decimal { .. } | rtdb_types::ScalarType::Time { .. }
            | rtdb_types::ScalarType::Duration(_) | rtdb_types::ScalarType::Interval(_)
            | rtdb_types::ScalarType::IntervalMonthDayMicro | rtdb_types::ScalarType::Keyword
            | rtdb_types::ScalarType::Transit | rtdb_types::ScalarType::Oid
            | rtdb_types::ScalarType::RegClass | rtdb_types::ScalarType::RegProc),
                LogicalType::Null => true,
                _ => stable_values(leg) && rtdb_columnar::execution_type(leg) == *leg,
            });
            (kept && legs == expected && array.data_type() == field.data_type()).then(|| Arc::clone(array))
        }
        // A copied record's fields take the order of the result's, whatever order the cells came in.
        (LogicalType::Struct(children), LogicalType::Struct(expected)) => {
            let (DataType::Struct(fields), Some(structs)) = (field.data_type(), array.as_any().downcast_ref::<StructArray>()) else { return None };
            if structs.num_columns() != fields.len() || children.len() != fields.len() || expected.len() != fields.len() { return None; }
            let mut columns = Vec::with_capacity(fields.len());
            for target_field in fields.iter() {
                let index = structs.fields().iter().position(|source| source.name() == target_field.name())?;
                columns.push(conform_array(structs.column(index), children.get(target_field.name())?, expected.get(target_field.name())?, target_field)?);
            }
            StructArray::try_new_with_length(fields.clone(), columns, structs.nulls().cloned(), structs.len())
                .ok().map(|array| Arc::new(array) as ArrayRef)
        }
        (LogicalType::List { kind: ListKind::List, element }, LogicalType::List { kind: ListKind::List, element: expected }) => {
            let (DataType::List(target_item), Some(lists)) = (field.data_type(), array.as_any().downcast_ref::<ListArray>()) else { return None; };
            let values = conform_array(lists.values(), &element, &expected, target_item)?;
            ListArray::try_new(Arc::clone(target_item), lists.offsets().clone(), values, lists.nulls().cloned())
                .ok().map(|array| Arc::new(array) as ArrayRef)
        }
        (LogicalType::List { kind: ListKind::FixedSizeList(width), element }, LogicalType::List { kind: ListKind::FixedSizeList(expected_width), element: expected })
            if width == expected_width => {
            let (DataType::FixedSizeList(target_item, target_width), Some(lists)) = (field.data_type(), array.as_any().downcast_ref::<FixedSizeListArray>()) else { return None; };
            if width == 0 || *target_width != width || lists.value_length() != width { return None; }
            let values = conform_array(lists.values(), &element, &expected, target_item)?;
            FixedSizeListArray::try_new(Arc::clone(target_item), width, values, lists.nulls().cloned())
                .ok().map(|array| Arc::new(array) as ArrayRef)
        }
        _ => None,
    }
}

/// A batch source: a scan, or an operator that keeps its input's columns.
impl ColumnBatch {
    pub fn slice(mut self, start: usize, count: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if count == self.len { return Ok(self); }
        let end = start + count;
        let scratch = self.columns.iter().filter(|column| matches!(column, Column::Selected(SelectedColumn { cells: SelectedRows::Picks(_), .. }))).count()
            .checked_mul(count).and_then(|cells| cells.checked_mul(std::mem::size_of::<(usize, usize)>())).ok_or_else(size_error)?;
        let _selection = memory.reserve(scratch)?;
        for column in &mut self.columns {
            match column {
                Column::Arrow { array, .. } => *array = array.slice(start, count),
                Column::Selected(column) => column.cells = column.cells.slice(start..end),
                Column::Values(values) => { values.truncate(end); values.drain(..start); }
            }
        }
        self.len = count;
        Ok(self)
    }

    /// Keeps the rows `mask` selects, column by column.
    pub fn select(self, mask: &[bool], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if mask.len() == self.len && mask.iter().all(|&keep| keep) { return Ok(self); }
        let selection = PredicateSelection::from_bits(mask.iter().copied(), memory)?;
        self.select_predicate(&selection, memory)
    }

    fn filter_slice_fits(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> bool {
        if self.columns.iter().any(|column| match column {
            Column::Arrow { array, field, .. } => array.len() < self.len || array.data_type() != field.data_type()
                || !scalar_layout(array.data_type()) || array.data_type() == &DataType::Null || array.nulls().is_some(),
            Column::Selected(_) => false,
            Column::Values(_) => true,
        }) {
            return false;
        }
        let scratch = self.columns.len().saturating_mul(256);
        let Ok(_scratch) = memory.reserve(scratch) else { return false; };
        let views = self.columns.iter().filter_map(|column| match column {
            Column::Arrow { array, .. } => Some(array.slice(rows.start, rows.len())),
            _ => None,
        }).collect::<Vec<_>>();
        let Some(visible) = rtdb_columnar::visible_buffer_bytes(&views) else { return false; };
        let Ok(backing) = distinct_charges(self.page_charges(), memory) else { return false; };
        let backing = backing
            .max(views.iter().map(|array| array.get_buffer_memory_size()).max().unwrap_or(0));
        backing <= visible.saturating_mul(2).saturating_add(4096)
    }

    pub fn select_predicate(self, selection: &PredicateSelection, memory: &Arc<MemoryBudget>) -> Result<Self> {
        selection.validate_len(self.len)?;
        let selected = selection.count();
        if selected == self.len { return Ok(self); }
        let span = selection.contiguous_span();
        if let Some(rows) = &span
            && self.filter_slice_fits(rows.clone(), memory)
        {
            return self.slice(rows.start, rows.len(), memory);
        }
        let compact = if span.is_some() { 0 } else {
            self.columns.iter().filter(|column| matches!(column, Column::Selected(selected) if !matches!(selected.cells, SelectedRows::Picks(_)))).count()
        };
        let picks = compact.checked_mul(selected).and_then(|cells| cells.checked_mul(size_of::<(usize, usize)>())).ok_or_else(size_error)?;
        let bytes = distinct_charges(self.page_charges(), memory)?;
        let reservation = memory.reserve(bytes.saturating_add(picks))?;
        let predicate = arrow_select::filter::FilterBuilder::new(selection.mask()).build();
        let columns = self.columns.into_iter().map(|column| Ok(match column {
            Column::Arrow { array, field, logical } => Column::Arrow {
                array: predicate.filter(array.as_ref()).map_err(|error| invalid("column-filter", error))?, field, logical,
            },
            Column::Selected(column) => Column::Selected(column.select(selection, span.as_ref())),
            Column::Values(values) => Column::Values(values.into_iter().zip(selection.mask().values().iter())
                .filter_map(|(value, keep)| keep.then_some(value)).collect()),
        })).collect::<Result<Vec<_>>>()?;
        Self::settled(columns, selected, reservation)
    }
}

impl Column {
    pub fn expression_cell(&self, row: usize) -> Option<rtdb_columnar::ArrowCell<'_>> {
        let (array, field, logical, row) = self.arrow_cell(row)??;
        if logical.is_some_and(|logical| rtdb_columnar::from_field(field).ok().as_ref() != Some(logical)) {
            return None;
        }
        let cell = rtdb_columnar::ArrowCell { field, array, row };
        if cell.is_undefined().ok()? { return None; }
        Some(cell)
    }
}
pub fn projection_page_bytes(width: usize) -> Result<usize> {
    width.checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)
}

impl Column {
    pub fn duplicate(&self) -> Self {
        match self {
            Self::Arrow { array, field, logical } => Self::Arrow { array: Arc::clone(array), field: Arc::clone(field), logical: logical.clone() },
            Self::Selected(column) => Self::Selected(column.clone()),
            Self::Values(values) => Self::Values(values.clone()),
        }
    }

    pub fn duplicate_for_projection(&self, owner: &Arc<MemoryReservation>, memory: &Arc<MemoryBudget>)
        -> Result<(Self, Arc<MemoryReservation>)> {
        let reservation = match self {
            Self::Arrow { logical, .. } => {
                let copied = logical.as_ref().map_or(Ok(0), |logical| {
                    logical.retained_bytes()?.checked_sub(size_of::<LogicalType>()).ok_or_else(size_error)
                })?;
                if copied == 0 { Arc::clone(owner) }
                else { memory.reserve_with_backing(copied, std::iter::once(Arc::clone(owner)))? }
            }
            Self::Selected(_) => Arc::clone(owner),
            Self::Values(values) => {
                let (copied, shared) = values.iter().try_fold((0usize, false), |(bytes, shared), value| {
                    let backing = ColumnBatch::replay_value_backing(value)?;
                    let copied = value.retained_bytes()?.checked_sub(backing).ok_or_else(size_error)?;
                    Ok::<_, rtdb_types::Anomaly>((bytes.checked_add(copied).ok_or_else(size_error)?, shared || backing != 0))
                })?;
                if shared { memory.reserve_with_backing(copied, std::iter::once(Arc::clone(owner)))? }
                else { memory.reserve(copied)? }
            }
        };
        Ok((self.duplicate(), reservation))
    }
}

/// Projects batches through expressions computed over whole columns where their plan-time binding against the schema
/// allows, and row by row through the evaluator otherwise.
pub fn owned_projection_bytes(column: &Column) -> Result<usize> {
    let bytes = column.retained_bytes()?;
    match column {
        Column::Arrow { field, logical, .. } => {
            let logical = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
            bytes.checked_add(field.size()).and_then(|bytes| bytes.checked_add(logical)).ok_or_else(size_error)
        }
        Column::Selected(selected) => selected.sources.iter().flatten().try_fold(bytes, |bytes, (_, field, _, owner)| {
            bytes.checked_add(if owner.is_none() { field.size() } else { 0 }).ok_or_else(size_error)
        }),
        Column::Values(_) => Ok(bytes),
    }
}

pub fn finish_expression_page(
    mut columns: Vec<Column>, owners: Vec<Option<Arc<MemoryReservation>>>, len: usize, base: usize,
    mut reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let bytes = columns.iter().zip(&owners).filter(|(_, owner)| owner.is_none()).try_fold(base, |bytes, (column, _)| {
        bytes.checked_add(owned_projection_bytes(column)?).ok_or_else(size_error)
    })?;
    let lease = Arc::get_mut(&mut reservation).expect("Batch projection owns its reservation");
    if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }

    let pack = columns.iter().any(|column| matches!(column, Column::Values(values) if !values.is_empty()));
    let mut appended = Vec::with_capacity(columns.len());
    for (column, owner) in columns.iter_mut().zip(owners) {
        let mut owner = match owner {
            Some(owner) => owner,
            None => lease.split_off(owned_projection_bytes(column)?)?,
        };
        if pack && let Column::Values(values) = column {
            let (packed, mut charge) = pack_evaluated_column(values, memory)?;
            let bytes = owned_projection_bytes(&packed)?;
            let lease = Arc::get_mut(&mut charge).expect("A packed projection owns its reservation");
            if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
            *column = packed;
            owner = charge;
        }
        appended.push(owner);
    }
    Ok(ColumnBatch { columns, len, reservation, appended })
}

pub fn scalar_result(values: &[Value], memory: &Arc<MemoryBudget>) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some(ty) = scalar_result_type(values.iter()) else { return Ok(None); };
    match pack_scalar_values(values, ty, memory) {
        Ok(column) => Ok(Some(column)),
        Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => Ok(None),
        Err(error) => Err(error),
    }
}

pub fn repeated_cell_bound(value: &Value, count: usize) -> Result<usize> {
    let ty = value.logical_type();
    let metadata = ty.retained_bytes()?.checked_mul(8).ok_or_else(size_error)?;
    let builder = rtdb_columnar::estimate_builder_bytes(&ty, std::slice::from_ref(value))?;
    count.checked_mul(std::mem::size_of::<(usize, usize)>())
        .and_then(|bytes| bytes.checked_add(builder))
        .and_then(|bytes| bytes.checked_add(metadata))
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)
}

pub fn repeat_cell(value: &Value, count: usize) -> Result<Column> {
    let ty = value.logical_type();
    let (array, field) = (
        rtdb_columnar::copy_array(&ty, std::slice::from_ref(value))?,
        Arc::new(rtdb_columnar::to_field("value", &ty)?),
    );
    Ok(Column::Selected(SelectedColumn::new(
        vec![Some((array, field, Some(ty), None))],
        Arc::new(vec![(0, 0); count]),
    )))
}

pub fn pack_scalar_values(values: &[Value], ty: LogicalType, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    pack_scalar_cells(values, ty, memory, rtdb_columnar::copy_array)
}

fn pack_scalar_cells<T: Borrow<Value>>(
    values: &[T], ty: LogicalType, memory: &Arc<MemoryBudget>, copy: impl FnOnce(&LogicalType, &[T]) -> Result<ArrayRef>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let (array, scratch) = if plain_scalar(&ty) == Some(&ScalarType::Utf8) {
        pack_utf8_values(values, memory)?
    } else {
        let scratch = memory.reserve(rtdb_columnar::estimate_builder_bytes_refs(&ty, values.iter().map(Borrow::borrow))?)?;
        (copy(&ty, values)?, scratch)
    };
    let field = Arc::new(rtdb_columnar::to_field("value", &ty)?);
    Ok((Column::Arrow { array, field, logical: Some(ty) }, scratch))
}

pub fn pack_utf8_values(values: &[impl Borrow<Value>], memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let texts = values.iter().map(|value| match value.borrow() {
        Value::Utf8(text) => Some(text.as_str()),
        Value::Null => None,
        _ => unreachable!("The scalar result type admitted only strings and nulls"),
    });
    pack_utf8_cells(texts, memory)
}

pub fn pack_utf8_cells<'a>(
    texts: impl ExactSizeIterator<Item = Option<&'a str>> + Clone, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let payload = texts.clone().flatten().try_fold(0usize, |bytes, text| {
        bytes.checked_add(text.len()).ok_or_else(size_error)
    })?;
    i32::try_from(payload).map_err(|_| size_error())?;
    let bound = texts.len().checked_add(1)
        .and_then(|offsets| offsets.checked_mul(size_of::<i32>()))
        .and_then(|bytes| bytes.checked_add(payload))
        .and_then(|bytes| bytes.checked_add(texts.len().div_ceil(8)))
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(size_error)?;
    let scratch = memory.reserve(bound)?;
    let mut builder = StringBuilder::with_capacity(texts.len(), payload);
    for text in texts { builder.append_option(text); }
    Ok((Arc::new(builder.finish()), scratch))
}

pub fn pack_evaluated_column(values: &[Value], memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    pack_evaluated_cells(values, memory, rtdb_columnar::copy_array)
}

pub fn pack_evaluated_cells<T: Borrow<Value>>(
    values: &[T], memory: &Arc<MemoryBudget>, copy: impl Fn(&LogicalType, &[T]) -> Result<ArrayRef>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let cells_in = values.iter().map(Borrow::borrow);
    if let Some(ty) = scalar_result_type(cells_in.clone()) {
        return pack_scalar_cells(values, ty, memory, copy);
    }
    let bytes = values.len().checked_mul(
        2 * std::mem::size_of::<(usize, usize)>() + 2 * std::mem::size_of::<Option<StoredVector>>(),
    ).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
    let mut inventory = memory.reserve(bytes)?;
    let mut sources = Vec::new();
    let mut cells = Vec::with_capacity(values.len());
    let cell_type = |value: &Value| {
        if matches!(value, Value::Undefined) { LogicalType::Null } else { value.logical_type() }
    };
    if let Some(kind) = cells_in.clone().find(|value| !value.is_null()).and_then(float_vector_kind)
        && cells_in.clone().all(|value| value.is_null() || float_vector_kind(value) == Some(kind.clone()))
        && let Some(packed) = pack_float_vectors(values, kind, memory)?
    {
        let PackedFloatColumn { array, field, logical, reservation } = packed;
        return Ok((Column::Arrow { array, field, logical: Some(logical) }, reservation));
    }
    let mut start = 0;
    while start < values.len() {
        if let Some(kind) = float_vector_kind(values[start].borrow()) {
            let end = start + values[start..].iter().map(Borrow::borrow).take_while(|value| {
                float_vector_kind(value) == Some(kind.clone())
            }).count();
            if let Some(PackedFloatColumn { array, field, logical, reservation }) = pack_float_vectors(&values[start..end], kind, memory)? {
                let source = sources.len();
                cells.extend((0..end - start).map(|row| (source, row)));
                sources.push(Some((array, field, Some(logical), Some(reservation))));
                start = end;
                continue;
            }
        }
        let ty = cell_type(values[start].borrow());
        let field = Arc::new(rtdb_columnar::to_field("value", &ty)?);
        let mut end = start + 1;
        while end < values.len()
            && rtdb_columnar::to_field("value", &cell_type(values[end].borrow()))? == *field {
            end += 1;
        }
        let run = &values[start..end];
        let bound = rtdb_columnar::estimate_builder_bytes_refs(&ty, run.iter().map(Borrow::borrow))?;
        let mut custody = memory.reserve(bound)?;
        let array = copy(&ty, run)?;
        let lease = Arc::get_mut(&mut custody).expect("The evaluated column owns its run");
        let retained = array.get_array_memory_size().checked_add(field.size()).ok_or_else(size_error)?;
        if retained > lease.bytes() { lease.grow_to(retained)?; } else { lease.shrink_to(retained)?; }
        if start == 0 && end == values.len() {
            return Ok((Column::Arrow { array, field, logical: Some(ty) }, custody));
        }
        let source = sources.len();
        cells.extend((0..run.len()).map(|row| (source, row)));
        sources.push(Some((array, field, Some(ty), Some(custody))));
        start = end;
    }
    let column = Column::Selected(SelectedColumn::new(sources, Arc::new(cells)));
    let bytes = column.retained_bytes()?.checked_add(256).ok_or_else(size_error)?;
    let lease = Arc::get_mut(&mut inventory).expect("The evaluated column owns its selection");
    if bytes > lease.bytes() { lease.grow_to(bytes)?; } else { lease.shrink_to(bytes)?; }
    Ok((column, inventory))
}

fn literal_cell(expression: &rtdb_plan::Expr) -> Option<&Value> {
    match expression { rtdb_plan::Expr::Literal(value) => Some(value), _ => None }
}

fn scalar_result_type<'a>(values: impl Iterator<Item = &'a Value>) -> Option<LogicalType> {
    let mut ty = None;
    let mut nullable = false;
    let mut remaining_variable_bytes = i32::MAX as usize;
    for value in values {
        match value {
            Value::Utf8(value) => remaining_variable_bytes = remaining_variable_bytes.checked_sub(value.len())?,
            Value::Keyword(value) => remaining_variable_bytes = remaining_variable_bytes.checked_sub(value.as_str().len())?,
            Value::Binary(value) => remaining_variable_bytes = remaining_variable_bytes.checked_sub(value.len())?,
            _ => {}
        }
        match value {
            Value::Null => nullable = true,
            Value::Bool(_) | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_)
            | Value::F16(_) | Value::F32(_) | Value::F64(_) | Value::Utf8(_) | Value::Keyword(_) | Value::Binary(_)
            | Value::Uuid(_) | Value::FixedSizeBinary(_) | Value::Timestamp { .. }
            | Value::DateDay(_) | Value::DateMilli(_) | Value::Duration { .. }
            | Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_) | Value::Decimal(_) if packable_decimal(value) => {
                let next = value.logical_type();
                match &ty {
                    Some(ty) if *ty != next => return None,
                    None => ty = Some(next),
                    _ => {}
                }
            }
            _ => return None,
        }
    }
    Some(ty.map_or(LogicalType::Null, |ty: LogicalType| if nullable { ty.maybe() } else { ty }))
}

/// A coefficient beyond its declared precision keeps its owned value or per-run layout rather than joining a scalar
/// page, so its precision error is raised only where that cell is read.
fn packable_decimal(value: &Value) -> bool {
    let Value::Decimal(decimal) = value else { return true; };
    if decimal.bit_width == 128
        && let Ok(coefficient) = <[u8; 16]>::try_from(decimal.unscaled.as_slice())
        && let Ok(precision @ 1..=38) = u32::try_from(decimal.precision)
    {
        return i128::from_be_bytes(coefficient).unsigned_abs() < 10u128.pow(precision);
    }
    false
}

/// Column-at-a-time projection for input columns, scalar constants, `+ - *` over 64-bit integers and floats, records of
/// those, `COALESCE`, casts to a column's own type and row copies; `Ok(None)` where the evaluator must compute it,
/// including any integer overflow, so its error is raised.

impl ColumnBatch {
    pub fn project(self, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut batch = self;
        let width = positions.len();
        if positions.iter().copied().eq(0..batch.columns.len()) { return Ok(batch); }
        let reservation = memory.reserve(projection_page_bytes(width)?)?;
        let mut output = ColumnBatch { columns: Vec::with_capacity(width), len: batch.len, reservation, appended: Vec::with_capacity(width) };
        if width == 0 { return Ok(output); }

        let scratch = batch.columns.len().checked_mul(size_of::<usize>()).ok_or_else(size_error)?;
        let _uses = memory.reserve(scratch)?;
        let mut uses = vec![0usize; batch.columns.len()];
        for &position in positions.iter() { uses[position] += 1; }
        for &position in positions.iter() {
            uses[position] -= 1;
            let owner = batch.column_reservation(position);
            let (column, owner) = if uses[position] == 0 {
                let owner = Arc::clone(owner);
                let column = std::mem::replace(&mut batch.columns[position], Column::Values(Vec::new()));
                (column, owner)
            } else {
                batch.columns[position].duplicate_for_projection(owner, memory)?
            };
            output.columns.push(column);
            output.appended.push(owner);
        }
        Ok(output)
    }
}

#[async_trait::async_trait]
pub trait BatchCursor: Send {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>>;
    fn skip_complete_pages(&mut self, _rows: u64) -> Result<u64> { Ok(0) }
    fn trace_attributes(&self, _span: &mut dyn rtdb_observe::TraceSpan) {}
    fn scan_counts(&self) -> Option<rtdb_query_cursor::ScanCounts> { None }
}
pub type BoxBatchCursor = Box<dyn BatchCursor>;

pub fn observed_scalar_column(values: impl Array + 'static) -> Result<Column> {
    let len = values.len();
    let nulls = values.null_count();
    let (array, nullable): (ArrayRef, bool) = if nulls == len {
        drop(values);
        (Arc::new(NullArray::new(len)), true)
    } else {
        (Arc::new(values), nulls != 0)
    };
    let field = Arc::new(ArrowField::new("value", array.data_type().clone(), nullable));
    let logical = rtdb_columnar::from_field(&field)?;
    Ok(Column::Arrow { array, field, logical: Some(logical) })
}
