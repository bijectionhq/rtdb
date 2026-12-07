use std::sync::Arc;

use arrow_array::{
    RecordBatch,
    builder::{ArrayBuilder, BinaryBuilder, Int64Builder},
};
use bytes::Bytes;
use rtdb_session::feeds::retained_changes::feed::{Effect, KeyRange, Touch};

use crate::protocol::{
    Outcome, Rows,
    proto::{self, refusal, touch::Target},
};

use super::FeedPage;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FeedValue<'a> {
    Put(&'a [u8]),
    Delete,
    Counter(i64),
}

impl FeedPage<'_, FeedValue<'_>> {
    pub fn inspected_through(&self) -> u64 {
        match self {
            Self::Full(page) => page.inspected_through,
            Self::FirstTouch(page) => page.inspected_through(),
        }
    }

    /// Encode the selected page at the inspected position in its authorized snapshot.
    pub fn into_wire(
        self,
        table: &proto::Table,
        through: proto::Cut,
    ) -> Outcome<(proto::ChangePage, Rows)> {
        if through.position != self.inspected_through() {
            return Err(incomplete());
        }
        let mut rows = ReplyRows::default();
        let (after, basis, groups) = match self {
            Self::Full(page) => {
                let groups = page
                    .batches
                    .into_iter()
                    .map(|batch| {
                        let touches = batch
                            .groups
                            .into_iter()
                            .map(|effect| {
                                let target = match effect {
                                    Effect::Key { key, group } => {
                                        let row = rows.push(key, Some(*group), table)?;
                                        match group {
                                            FeedValue::Put(_) => Target::Put(row),
                                            FeedValue::Delete => Target::Delete(row),
                                            FeedValue::Counter(_) => Target::Counter(row),
                                        }
                                    }
                                    Effect::Erase { scope } => erase(*scope, table),
                                };
                                Ok(proto::Touch {
                                    target: Some(target),
                                })
                            })
                            .collect::<Outcome<_>>()?;
                        Ok(proto::ChangeGroup {
                            at: batch.at,
                            touches,
                            matched_ranges: Vec::new(),
                        })
                    })
                    .collect::<Outcome<Vec<_>>>()?;
                (page.after, page.basis, groups)
            }
            Self::FirstTouch(page) => {
                let groups = page
                    .first
                    .into_iter()
                    .map(|first| {
                        let touches = first
                            .touches
                            .into_iter()
                            .map(|touch| {
                                let target = match touch {
                                    Touch::Key(key) => Target::Key(rows.push(key, None, table)?),
                                    Touch::Erase(scope) => erase(scope, table),
                                };
                                Ok(proto::Touch {
                                    target: Some(target),
                                })
                            })
                            .collect::<Outcome<_>>()?;
                        let matched_ranges = first
                            .matched_ranges
                            .into_iter()
                            .map(|index| u32::try_from(index).map_err(|_| incomplete()))
                            .collect::<Outcome<_>>()?;
                        Ok(proto::ChangeGroup {
                            at: first.at,
                            touches,
                            matched_ranges,
                        })
                    })
                    .collect::<Outcome<Vec<_>>>()?;
                (page.after, page.basis, groups)
            }
        };
        let page = proto::ChangePage {
            after,
            seen: basis.seen,
            groups,
            admitted_through: basis.cut,
            through: Some(through),
            sealed: None,
        };
        Ok((page, rows.finish()?))
    }
}

fn erase(scope: KeyRange<'_>, table: &proto::Table) -> Target {
    let (start, end) = scope.bounds();
    Target::Erase(proto::EraseScope {
        table: Some(table.clone()),
        ranges: vec![proto::ByteRange {
            start: Bytes::copy_from_slice(start),
            end: end.map(Bytes::copy_from_slice),
        }],
    })
}

#[derive(Default)]
struct ReplyRows {
    keys: BinaryBuilder,
    values: BinaryBuilder,
    counters: Int64Builder,
}

impl ReplyRows {
    fn push(
        &mut self,
        key: &[u8],
        value: Option<FeedValue<'_>>,
        table: &proto::Table,
    ) -> Outcome<proto::Key> {
        let row = u32::try_from(self.keys.len()).map_err(|_| memory())?;
        let (bytes, counter) = match value {
            Some(FeedValue::Put(bytes)) => (Some(bytes), None),
            Some(FeedValue::Counter(counter)) => (None, Some(counter)),
            Some(FeedValue::Delete) | None => (None, None),
        };
        if self.keys.values_slice().len().saturating_add(key.len()) > i32::MAX as usize
            || self
                .values
                .values_slice()
                .len()
                .saturating_add(bytes.map_or(0, <[u8]>::len))
                > i32::MAX as usize
        {
            return Err(memory());
        }
        self.keys.append_value(key);
        self.values.append_option(bytes);
        self.counters.append_option(counter);
        Ok(proto::Key {
            table: Some(table.clone()),
            row,
        })
    }

    fn finish(mut self) -> Outcome<Rows> {
        let batch = RecordBatch::try_new(
            Rows::schema(),
            vec![
                Arc::new(self.keys.finish()),
                Arc::new(self.values.finish()),
                Arc::new(self.counters.finish()),
            ],
        )
        .map_err(|_| incomplete())?;
        Rows::new(batch).ok_or_else(incomplete)
    }
}

/// A reply past Arrow's 32-bit offsets is a memory overload: refused before any effect.
fn memory() -> refusal::Reason {
    refusal::Reason::Overloaded(refusal::Overloaded {
        dimension: refusal::OverloadDimension::AwakeState.into(),
    })
}

fn incomplete() -> refusal::Reason {
    refusal::Reason::IncompleteHistory(proto::Empty {})
}

#[cfg(test)]
mod tests;
