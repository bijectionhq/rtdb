//! The index of an equi-join on one flat key column.
//!
//! [`FlatJoinIndex`] numbers the build rows in input order and links the rows of one key in that order. The first row of
//! a key stands for the key in a [`SlotTable`], with the key itself where it is a word, so that a probe reads one slot.
//! A row whose key is NULL has a number, so that an outer join can track it, but no link and no slot: a join key written
//! `=` never matches NULL.

#[path = "vectorized_join_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vectorized_join_step;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::error::Result;

use crate::flat_keys::{HashedPlace, KeyCell, KeyColumn, KeyKind, Place};
use crate::row_chains::{Chains, Row, Runs};
use crate::slot_table::{SlotTable, Vacancy, bytes_hash, size_for, slot_hash, word_hash};

/// A key that is a word, and its first build row.
#[derive(Clone, Copy)]
struct WordKey {
    word: u64,
    first: Place,
}

// A free slot takes no more room than a taken one.
const _: () = assert!(size_of::<Option<WordKey>>() == 16);

/// The first build row of each key.
enum FirstRows {
    Words(SlotTable<WordKey>),
    /// Text or binary keys, which stay in the build batches.
    Bytes(SlotTable<HashedPlace>),
}

/// The build rows of a join by their flat key.
pub(crate) struct FlatJoinIndex {
    kind: KeyKind,
    key: usize,
    positions: Vec<(u32, u32)>,
    /// Each row keeps how many rows have its key, at the first of them only.
    rows: Chains<u32>,
    firsts: FirstRows,
    _reservation: Arc<MemoryReservation>,
}

fn build_layout(batches: &[ColumnBatch], key: usize, rows: usize) -> Option<(KeyKind, usize)> {
    let mut kinds = batches.iter().filter(|batch| vectorized_join_step::nonempty(batch.len)).map(|batch| {
        KeyColumn::bind(batch.columns.get(key)?, batch.len)?.0
    });
    let kind = kinds.next()??;
    let boolean = kind == KeyKind::Bool;
    let uniform = boolean || kinds.all(|other| other == Some(kind));
    let count = vectorized_join_step::build_rows(boolean, uniform, rows)?;
    Some((kind, size_for(count)?))
}

fn reservation_bytes(rows: usize, size: usize, is_bytes: bool) -> Option<usize> {
    let slot = vectorized_join_step::slot_width(is_bytes, size_of::<Option<HashedPlace>>(), size_of::<Option<WordKey>>());
    let row_bytes = vectorized_join_step::array_bytes(rows, size_of::<(u32, u32)>() + size_of::<Row<u32>>())?;
    let slot_bytes = vectorized_join_step::array_bytes(size, slot)?;
    vectorized_join_step::index_bytes(row_bytes, slot_bytes)
}

fn reserve_index(
    work: &dyn BatchWork, rows: usize, size: usize, is_bytes: bool,
) -> Option<(Arc<MemoryReservation>, Arc<MemoryReservation>)> {
    let bytes = reservation_bytes(rows, size, is_bytes)?;
    let memory = work.memory();
    let index = memory.try_reserve(bytes)?;
    let ends = memory.try_reserve(vectorized_join_step::array_bytes(rows, size_of::<u32>())?)?;
    Some((index, ends))
}

fn append_row(runs: &mut Runs<u32>, first: Option<usize>, ordinal: usize) -> Result<()> {
    let appended = match vectorized_join_step::row_link(first, ordinal) {
        vectorized_join_step::Link::Start(count) => runs.start(count),
        vectorized_join_step::Link::Extend(head) => {
            let count = vectorized_join_step::next_count(runs.rows().item(head));
            runs.keep(head, count);
            runs.extend(head, 0)
        }
    };
    appended.ok_or_else(crate::batch_join::size_error)?;
    Ok(())
}

impl FlatJoinIndex {
    /// `None` when there is no build row, when the build key is not one flat column of one kind, or when the budget does
    /// not hold the index. The caller then takes the general one.
    pub(crate) fn try_build(batches: &[ColumnBatch], key: usize, rows: usize, work: &dyn BatchWork) -> Result<Option<Self>> {
        let Some((kind, size)) = build_layout(batches, key, rows) else { return Ok(None) };
        let is_bytes = matches!(kind, KeyKind::Utf8 | KeyKind::Binary);
        let Some((reservation, _ends)) = reserve_index(work, rows, size, is_bytes) else { return Ok(None) };
        let mut index = Self {
            kind,
            key,
            positions: Vec::with_capacity(rows),
            rows: Runs::new().finish(),
            firsts: if is_bytes { FirstRows::Bytes(SlotTable::sized(size)) } else { FirstRows::Words(SlotTable::sized(size)) },
            _reservation: reservation,
        };
        let Some(chains) = index.populate(batches, rows, work)? else { return Ok(None) };
        index.rows = chains;
        Ok(Some(index))
    }

    fn populate(&mut self, batches: &[ColumnBatch], rows: usize, work: &dyn BatchWork) -> Result<Option<Chains<u32>>> {
        let mut runs = Runs::new();
        runs.reserve(rows);
        for (page, batch) in batches.iter().enumerate().filter(|(_, batch)| vectorized_join_step::nonempty(batch.len)) {
            let Some((_, column)) = batch.columns.get(self.key).and_then(|column| KeyColumn::bind(column, batch.len)) else {
                return Ok(None);
            };
            for row in 0..batch.len {
                let ordinal = self.positions.len();
                work.check_cancelled_at(ordinal)?;
                self.positions.push((page as u32, row as u32));
                let first = self.first_of(batches, column.cell(row), ordinal)?;
                append_row(&mut runs, first, ordinal)?;
            }
        }
        Ok(Some(runs.finish()))
    }

    /// The first build row with the key of build row `ordinal`, which may be that row. `None` for a NULL key.
    fn first_of(&mut self, batches: &[ColumnBatch], cell: KeyCell<'_>, ordinal: usize) -> Result<Option<usize>> {
        let found = match cell {
            KeyCell::Null => return Ok(None),
            KeyCell::Bytes(bytes) => self.find_bytes(batches, bytes),
            KeyCell::I64(value) => self.find_word(value as u64),
            KeyCell::Bool(value) => self.find_word(vectorized_join_step::boolean_word(value)),
        };
        let vacancy = match found {
            Ok(first) => return Ok(Some(first.number())),
            Err(vacancy) => vacancy,
        };
        self.insert_first(vacancy, cell, ordinal)?;
        Ok(Some(ordinal))
    }

    fn insert_first(&mut self, vacancy: Vacancy, cell: KeyCell<'_>, ordinal: usize) -> Result<()> {
        let first = Place::new(ordinal).ok_or_else(crate::batch_join::size_error)?;
        let stored = match (&mut self.firsts, cell) {
            (FirstRows::Words(slots), KeyCell::I64(value)) => slots.store(vacancy, WordKey { word: value as u64, first }),
            (FirstRows::Words(slots), KeyCell::Bool(value)) => slots.store(vacancy, WordKey { word: vectorized_join_step::boolean_word(value), first }),
            (FirstRows::Bytes(slots), _) => {
                let hash = vacancy.hash();
                slots.store(vacancy, HashedPlace { hash, place: first })
            }
            (FirstRows::Words(_), _) => return Err(crate::broken("A build key has another kind than its index")),
        };
        if !stored { return Err(crate::broken("The slot of a new build key is taken")); }
        Ok(())
    }

    #[inline]
    #[allow(clippy::unreachable, reason = "The key kind of the index chooses its slots, and `bind` admits only probe columns of that kind.")]
    fn find_word(&self, word: u64) -> std::result::Result<Place, Vacancy> {
        let FirstRows::Words(slots) = &self.firsts else { unreachable!("verified build key") };
        slots.find(slot_hash(word_hash(word)), |key| vectorized_join_step::word_matches(key.word, word)).map(|key| key.first)
    }

    #[inline]
    #[allow(clippy::unreachable, reason = "The key kind of the index chooses its slots, and `bind` admits only probe columns of that kind.")]
    fn find_bytes(&self, batches: &[ColumnBatch], bytes: &[u8]) -> std::result::Result<Place, Vacancy> {
        let FirstRows::Bytes(slots) = &self.firsts else { unreachable!("verified build key") };
        let hash = slot_hash(bytes_hash(bytes));
        slots.find(hash, |key| key.hash == hash && self.held_bytes(batches, key.place) == bytes).map(|key| key.place)
    }

    /// The text or binary key of build row `ordinal`, whose column was bound when the index was built.
    #[inline]
    #[allow(clippy::indexing_slicing, clippy::unreachable, reason = "`try_build` bound the Arrow key column of each page that `position` names.")]
    fn held_bytes<'b>(&self, batches: &'b [ColumnBatch], ordinal: Place) -> &'b [u8] {
        let (page, row) = self.position(ordinal.number());
        let Column::Arrow { array, .. } = &batches[page].columns[self.key] else { unreachable!("verified build key") };
        if self.kind == KeyKind::Binary { array.as_binary::<i32>().value(row) } else { array.as_string::<i32>().value(row).as_bytes() }
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "The ordinals are rows that `try_build` numbered, so `positions` holds each of them.")]
    fn position(&self, ordinal: usize) -> (usize, usize) {
        let (page, row) = self.positions[ordinal];
        (page as usize, row as usize)
    }

    /// Reads the keys of a probe batch, or `None` when its key column has another kind or layout.
    pub(crate) fn bind<'a>(&'a self, batches: &'a [ColumnBatch], probe: &'a ColumnBatch, key: usize) -> Option<BoundProbe<'a>> {
        let (kind, column) = KeyColumn::bind(probe.columns.get(key)?, probe.len)?;
        vectorized_join_step::probe_kind(kind.map(|kind| kind == self.kind)).then_some(BoundProbe { index: self, batches, column })
    }
}

/// The key column of one probe batch against an index.
#[derive(Clone, Copy)]
pub(crate) struct BoundProbe<'a> {
    index: &'a FlatJoinIndex,
    batches: &'a [ColumnBatch],
    column: KeyColumn<'a>,
}

impl<'a> BoundProbe<'a> {
    /// A page of the build side, by its place in the positions of the index.
    #[allow(clippy::indexing_slicing, reason = "The positions of the index name only its own pages.")]
    pub(crate) fn page(self, page: usize) -> &'a ColumnBatch { &self.batches[page] }

    /// The key column of the probe batch.
    pub(crate) fn column(self) -> KeyColumn<'a> { self.column }

    /// Every probe key is NULL, so none matches.
    pub(crate) fn all_null(self) -> bool { matches!(self.column, KeyColumn::Nulls) }

    /// The build rows with a word key, or `None` when there are none.
    #[inline]
    pub(crate) fn find_word(self, word: u64) -> Option<EqualRows<'a>> {
        Some(EqualRows { index: self.index, first: self.index.find_word(word).ok()? })
    }

    /// The build rows whose key equals that of probe row `row`, or `None` when there are none.
    #[inline]
    pub(crate) fn find(self, row: usize) -> Option<EqualRows<'a>> {
        match self.column.cell(row) {
            KeyCell::Null => None,
            KeyCell::I64(value) => self.find_word(value as u64),
            KeyCell::Bool(value) => self.find_word(vectorized_join_step::boolean_word(value)),
            KeyCell::Bytes(bytes) =>
                Some(EqualRows { index: self.index, first: self.index.find_bytes(self.batches, bytes).ok()? }),
        }
    }
}

/// The build rows of one key.
#[derive(Clone, Copy)]
pub(crate) struct EqualRows<'a> {
    index: &'a FlatJoinIndex,
    first: Place,
}

impl<'a> EqualRows<'a> {
    /// How many there are, at least one.
    pub(crate) fn count(self) -> usize { self.index.rows.item(self.first.number()) as usize }

    /// Their numbers and positions in input order.
    #[inline]
    pub(crate) fn rows(self) -> impl Iterator<Item = (usize, (usize, usize))> + use<'a> {
        let index = self.index;
        std::iter::successors(Some(self.first.number()), move |&row| index.rows.after(row))
            .map(move |row| (row, index.position(row)))
    }
}
