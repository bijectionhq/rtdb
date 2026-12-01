use std::collections::BTreeMap;

use rtdb_index::branches::{
    BranchCut,
    store::{KeyRange, Projection, StoreEntry, StorePage, StoreRead},
};
use rtdb_stream_journal::{Lsn, RetainedPrefix};
use rtdb_tx::transact::{Outcome, Receipt};
use rtdb_types::{Timestamp, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

use super::DATABASE;

pub(super) const PREFIX: &str = "model/";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Mutation {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Layout {
    Values,
    Reverse,
    KeysOnly,
    Slices,
}

impl Layout {
    pub fn from_seed(seed: u64) -> Self {
        [Self::Values, Self::Reverse, Self::KeysOnly, Self::Slices][(seed % 4) as usize]
    }

    pub fn request(self) -> StoreRead {
        StoreRead {
            range: KeyRange {
                start: PREFIX.as_bytes().to_vec(),
                end: Some(b"model0".to_vec()),
            },
            after: None,
            limit: match self {
                Self::Reverse | Self::Slices => 1,
                _ => 2,
            },
            projection: match self {
                Self::Values | Self::Reverse => Projection::Values,
                Self::KeysOnly => Projection::Keys,
                Self::Slices => Projection::Slice { start: 1, len: 4 },
            },
            filter: None,
            reverse: matches!(self, Self::Reverse),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ExpectedReceipt {
    pub key: u8,
    pub cut: BranchCut,
}

impl ExpectedReceipt {
    pub fn new(key: u8, position: Lsn, time: Timestamp) -> Self {
        let basis = Basis::new(*DATABASE.as_bytes(), position.0);
        Self {
            key,
            cut: BranchCut {
                basis,
                system_time: time,
            },
        }
    }

    pub fn check(self, receipt: &Receipt, replayed: bool) -> Result<(), Invariant> {
        if receipt.key != [self.key; 16]
            || receipt.basis != self.cut.basis
            || receipt.system_time != self.cut.system_time
            || receipt.store_reading != Some(self.cut.system_time)
            || receipt.outcome != Outcome::Then
            || receipt.replayed != replayed
            || receipt.erasure.is_some()
            || receipt.decision_clock.is_some()
        {
            return Err(Invariant::CommitReceipt);
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(super) struct Model {
    cells: BTreeMap<Vec<u8>, (Vec<u8>, Basis)>,
}

impl Model {
    pub fn value(&self, key: &[u8]) -> Option<&[u8]> {
        self.cells.get(key).map(|(value, _)| value.as_slice())
    }

    pub fn commit(&mut self, receipt: ExpectedReceipt, mutations: &[Mutation]) {
        for mutation in mutations {
            let key = mutation.key.as_bytes();
            match &mutation.value {
                Some(value) => {
                    self.cells
                        .insert(key.to_vec(), (value.as_bytes().to_vec(), receipt.cut.basis));
                }
                None => {
                    self.cells.remove(key);
                }
            }
        }
    }

    pub fn pages(&self, cut: BranchCut, layout: Layout) -> Vec<StorePage> {
        let mut entries: Vec<_> = self
            .cells
            .iter()
            .filter(|(key, _)| key.starts_with(PREFIX.as_bytes()))
            .map(|(key, (value, written))| StoreEntry {
                key: key.clone(),
                value: match layout {
                    Layout::Values | Layout::Reverse => Some(value.clone()),
                    Layout::KeysOnly => None,
                    Layout::Slices => Some(value.iter().skip(1).take(4).copied().collect()),
                },
                written: *written,
            })
            .collect();
        let limit = match layout {
            Layout::Values | Layout::KeysOnly => 2,
            Layout::Reverse | Layout::Slices => 1,
        };
        if layout == Layout::Reverse {
            entries.reverse();
        }
        let mut pages = Vec::new();
        let mut chunks = entries.chunks(limit).peekable();
        while let Some(entries) = chunks.next() {
            let resume = chunks.peek().map(|_| entries.last().unwrap().key.clone());
            pages.push(StorePage {
                cut,
                entries: entries.to_vec(),
                resume,
            });
        }
        if pages.is_empty() {
            pages.push(StorePage {
                cut,
                entries: Vec::new(),
                resume: None,
            });
        }
        pages
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Invariant {
    CommitReceipt,
    ReadCut,
    ReadContents,
    IndivisibleHold,
    CheckpointFloor,
    RetainedSuffix,
    RetainedBytes,
}

pub(super) fn check_pages(actual: &[StorePage], expected: &[StorePage]) -> Result<(), Invariant> {
    if actual
        .iter()
        .zip(expected)
        .any(|(actual, expected)| actual.cut != expected.cut)
    {
        return Err(Invariant::ReadCut);
    }
    if actual != expected {
        return Err(Invariant::ReadContents);
    }
    Ok(())
}

pub(super) fn check_hold(prefix: &RetainedPrefix, first_retained: Lsn) -> Result<(), Invariant> {
    if prefix.floor != first_retained {
        return Err(Invariant::IndivisibleHold);
    }
    Ok(())
}

pub(super) fn check_reclaim(
    prefix: &RetainedPrefix,
    checkpoint_through: Lsn,
    local_bytes: Option<u64>,
    suffix: &[(Lsn, bytes::Bytes)],
) -> Result<(), Invariant> {
    if Some(prefix.floor.0) != checkpoint_through.0.checked_add(1) {
        return Err(Invariant::CheckpointFloor);
    }
    if !suffix
        .iter()
        .map(|(at, _)| at.0)
        .eq(prefix.floor.0..=prefix.head.0)
    {
        return Err(Invariant::RetainedSuffix);
    }
    let remaining_bytes = suffix.iter().map(|(_, record)| record.len() as u64).sum();
    if prefix.retained_bytes != Some(remaining_bytes) || prefix.retained_bytes != local_bytes {
        return Err(Invariant::RetainedBytes);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_changed_receipt_wrong_cut_and_premature_reclaim() {
        let expected = ExpectedReceipt::new(1, Lsn(4), Timestamp(20));
        let mut receipt = Receipt {
            key: vec![1; 16],
            basis: expected.cut.basis,
            system_time: Timestamp(20),
            outcome: Outcome::Then,
            replayed: true,
            erasure: None,
            decision_clock: None,
            store_reading: Some(Timestamp(20)),
        };
        assert_eq!(expected.check(&receipt, true), Ok(()));
        receipt.store_reading = Some(Timestamp(21));
        assert_eq!(
            expected.check(&receipt, true),
            Err(Invariant::CommitReceipt)
        );

        let mut model = Model::default();
        model.commit(
            expected,
            &[Mutation {
                key: "model/a".to_owned(),
                value: Some("value".to_owned()),
            }],
        );
        let pages = model.pages(expected.cut, Layout::Values);
        assert_eq!(check_pages(&pages, &pages), Ok(()));
        let mut wrong_cut = pages.clone();
        wrong_cut[0].cut.basis = Basis::new(*DATABASE.as_bytes(), 5);
        assert_eq!(check_pages(&wrong_cut, &pages), Err(Invariant::ReadCut));
        let mut corrupt = pages.clone();
        corrupt[0].entries[0].value = Some(vec![0]);
        assert_eq!(check_pages(&corrupt, &pages), Err(Invariant::ReadContents));

        let mut prefix = RetainedPrefix {
            head: Lsn(7),
            floor: Lsn(6),
            checkpoint: None,
            replay: None,
            retained_bytes: Some(2),
        };
        let suffix = [
            (Lsn(6), bytes::Bytes::from_static(b"x")),
            (Lsn(7), bytes::Bytes::from_static(b"y")),
        ];
        assert_eq!(check_hold(&prefix, Lsn(6)), Ok(()));
        assert_eq!(check_reclaim(&prefix, Lsn(5), Some(2), &suffix), Ok(()));
        prefix.floor = Lsn(7);
        assert_eq!(check_hold(&prefix, Lsn(6)), Err(Invariant::IndivisibleHold));
        assert_eq!(
            check_reclaim(&prefix, Lsn(5), Some(2), &suffix),
            Err(Invariant::CheckpointFloor)
        );
        prefix.floor = Lsn(6);
        assert_eq!(
            check_reclaim(&prefix, Lsn(5), Some(2), &suffix[1..]),
            Err(Invariant::RetainedSuffix)
        );
        assert_eq!(
            check_reclaim(&prefix, Lsn(5), Some(1), &suffix),
            Err(Invariant::RetainedBytes)
        );
    }
}
