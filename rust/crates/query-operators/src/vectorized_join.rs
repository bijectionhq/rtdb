//! The index of an equi-join on one flat key column.
//!
//! [`FlatJoinIndex`] numbers the build rows in input order and links the rows of one key in that order. The first row of
//! a key stands for the key in a [`SlotTable`]. A row whose key is NULL has a number, so that an outer join can track it,
//! but no link and no place: a join key written `=` never matches NULL.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::error::Result;

use crate::flat_keys::{KeyCell, KeyColumn, KeyKind};
use crate::slot_table::{Cell, SlotTable, bytes_hash, slot_hash, word_hash};

/// No further row has the key.
const LAST: u32 = u32::MAX;

/// What the index keeps for a build row.
#[derive(Clone, Copy)]
struct Link {
    /// The key itself where it fits a word, else its hash.
    word: u64,
    /// The next row with the same key.
    next: u32,
    /// How many rows have the key, at its first row only.
    count: u32,
}

/// The build rows of a join by their flat key.
pub(crate) struct FlatJoinIndex {
    kind: KeyKind,
    key: usize,
    positions: Vec<(u32, u32)>,
    links: Vec<Link>,
    slots: SlotTable,
    _reservation: Arc<MemoryReservation>,
}

/// The hash and the word of a key, or `None` for NULL, which no key equals.
#[inline]
fn hashed(cell: KeyCell<'_>) -> Option<(u32, u64)> {
    match cell {
        KeyCell::Null => None,
        KeyCell::I64(value) => Some((slot_hash(word_hash(value as u64)), value as u64)),
        KeyCell::Bool(value) => Some((slot_hash(word_hash(u64::from(value))), u64::from(value))),
        KeyCell::Bytes(bytes) => {
            let hash = bytes_hash(bytes);
            Some((slot_hash(hash), hash))
        }
    }
}

impl FlatJoinIndex {
    /// `None` when there is no build row, when the build key is not one flat column of one kind, or when the budget does
    /// not hold the index. The caller then takes the general one.
    pub(crate) fn try_build(batches: &[ColumnBatch], key: usize, rows: usize, work: &dyn BatchWork) -> Result<Option<Self>> {
        let mut kinds = batches.iter().filter(|batch| batch.len > 0).map(|batch| {
            KeyColumn::bind(batch.columns.get(key)?, batch.len)?.0
        });
        let Some(Some(kind)) = kinds.next() else { return Ok(None) };
        if kind == KeyKind::Bool || !kinds.all(|other| other == Some(kind)) || rows > i32::MAX as usize { return Ok(None); }

        let Some(size) = SlotTable::size_for(rows as u32) else { return Ok(None) };
        let Some(bytes) = rows.checked_mul(size_of::<(u32, u32)>() + size_of::<Link>())
            .and_then(|bytes| bytes.checked_add(size.checked_mul(size_of::<Cell>())?))
            .and_then(|bytes| bytes.checked_add(256)) else { return Ok(None) };
        let memory = work.memory();
        let Some(reservation) = memory.try_reserve(bytes) else { return Ok(None) };
        let Some(_ends) = rows.checked_mul(size_of::<u32>()).and_then(|bytes| memory.try_reserve(bytes)) else { return Ok(None) };

        let mut index = Self {
            kind,
            key,
            positions: Vec::with_capacity(rows),
            links: Vec::with_capacity(rows),
            slots: SlotTable::sized(size),
            _reservation: reservation,
        };
        // The last row so far of each key, at the key's first row.
        let mut ends = vec![LAST; rows];
        for (page, batch) in batches.iter().enumerate().filter(|(_, batch)| batch.len > 0) {
            let (_, column) = KeyColumn::bind(&batch.columns[key], batch.len).expect("verified build key");
            for row in 0..batch.len {
                let ordinal = index.positions.len();
                work.check_cancelled_at(ordinal)?;
                index.positions.push((page as u32, row as u32));
                let cell = column.cell(row);
                let Some((hash, word)) = hashed(cell) else {
                    index.links.push(Link { word: 0, next: LAST, count: 0 });
                    continue;
                };
                index.links.push(Link { word, next: LAST, count: 1 });
                match index.slots.find(hash, |first| index.has_key(batches, first, word, cell)) {
                    Ok(first) => {
                        let first = first as usize;
                        index.links[ends[first] as usize].next = ordinal as u32;
                        index.links[first].count += 1;
                        ends[first] = ordinal as u32;
                    }
                    Err(vacancy) => {
                        index.slots.store(vacancy, ordinal as u32);
                        ends[ordinal] = ordinal as u32;
                    }
                }
            }
        }
        Ok(Some(index))
    }

    /// Whether build row `ordinal` has the key `cell`, whose word is `word`.
    #[inline]
    fn has_key(&self, batches: &[ColumnBatch], ordinal: u32, word: u64, cell: KeyCell<'_>) -> bool {
        self.links[ordinal as usize].word == word && match cell {
            KeyCell::Bytes(bytes) => self.held_bytes(batches, ordinal) == bytes,
            KeyCell::Null | KeyCell::I64(_) | KeyCell::Bool(_) => true,
        }
    }

    /// The text or binary key of build row `ordinal`, whose column was bound when the index was built.
    #[inline]
    fn held_bytes<'b>(&self, batches: &'b [ColumnBatch], ordinal: u32) -> &'b [u8] {
        let (page, row) = self.position(ordinal);
        let Column::Arrow { array, .. } = &batches[page].columns[self.key] else { unreachable!("verified build key") };
        if self.kind == KeyKind::Binary { array.as_binary::<i32>().value(row) } else { array.as_string::<i32>().value(row).as_bytes() }
    }

    #[inline]
    fn position(&self, ordinal: u32) -> (usize, usize) {
        let (page, row) = self.positions[ordinal as usize];
        (page as usize, row as usize)
    }

    /// Reads the keys of a probe batch, or `None` when its key column has another kind or layout.
    pub(crate) fn bind<'a>(&'a self, batches: &'a [ColumnBatch], probe: &'a ColumnBatch, key: usize) -> Option<BoundProbe<'a>> {
        let (kind, column) = KeyColumn::bind(probe.columns.get(key)?, probe.len)?;
        kind.is_none_or(|kind| kind == self.kind).then_some(BoundProbe { index: self, batches, column })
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
    pub(crate) fn batches(self) -> &'a [ColumnBatch] { self.batches }

    /// Every probe key is NULL, so none matches.
    pub(crate) fn all_null(self) -> bool { matches!(self.column, KeyColumn::Nulls) }

    /// The build rows whose key equals that of probe row `row`, or `None` when there are none.
    #[inline]
    pub(crate) fn find(self, row: usize) -> Option<EqualRows<'a>> {
        let cell = self.column.cell(row);
        let (hash, word) = hashed(cell)?;
        let first = self.index.slots.find(hash, |first| self.index.has_key(self.batches, first, word, cell)).ok()?;
        Some(EqualRows { index: self.index, first })
    }
}

/// The build rows of one key.
#[derive(Clone, Copy)]
pub(crate) struct EqualRows<'a> {
    index: &'a FlatJoinIndex,
    first: u32,
}

impl<'a> EqualRows<'a> {
    /// How many there are, at least one.
    pub(crate) fn count(self) -> usize { self.index.links[self.first as usize].count as usize }

    /// Their numbers and positions in input order.
    #[inline]
    pub(crate) fn rows(self) -> impl Iterator<Item = (usize, (usize, usize))> + use<'a> {
        let index = self.index;
        std::iter::successors(Some(self.first), move |&row| {
            Some(index.links[row as usize].next).filter(|&next| next != LAST)
        }).map(move |row| (row as usize, index.position(row)))
    }
}
