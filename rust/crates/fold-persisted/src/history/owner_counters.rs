//! The deciding owner's counters over its retained version line.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    sync::Arc,
};

use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory};
use rtdb_typed::owner_counter::{Add, Address, Outcome, PAGE_SIZE, Settlement, Tenure};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result},
    schema::Schema,
    timestamp::Timestamp,
};

use super::{DbHead, snapshots::invalid};
mod wire;
pub use wire::{
    decode_owner_counter_add, decode_owner_counter_settlement, encode_owner_counter_add,
    encode_owner_counter_settlement,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CounterDecision {
    Add(Vec<Add>),
    Settle {
        settlement: Settlement,
        witnessed_lo: Timestamp,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnerCounterEdit {
    pub tenure: Tenure,
    pub decision: CounterDecision,
}

impl OwnerCounterEdit {
    pub(super) fn admit(
        &self,
        admitted: &AdmittedSchemas,
        inventory: &SchemaInventory,
    ) -> Result<AdmittedSchemas> {
        let mut next = admitted.clone();
        for (family, id) in [
            (Self::NAME, Self::ID),
            (OwnerCounterSnapshot::NAME, OwnerCounterSnapshot::ID),
            (crate::sections::TxBatch::NAME, crate::sections::TxBatch::ID),
        ] {
            if !next.schemas().any(|entry| entry == (family, id)) {
                next = next.apply(SchemaAdmitted::from_single(family, id), inventory)?;
            }
        }
        Ok(next)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Image {
    Pending {
        amount: u128,
        due_micros: i64,
        attempt: u32,
    },
    Parked {
        amount: u128,
        cause: String,
    },
    Retired,
}

#[derive(Clone, Debug)]
struct History {
    close_at_micros: i64,
    images: Vec<(Version, Image)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClosedCounter {
    pub address: Address,
    pub revision: Version,
    pub amount: u128,
    pub attempt: u32,
}

#[derive(Debug)]
pub struct CounterPage {
    pub counters: Vec<ClosedCounter>,
    pub next: Option<Address>,
    pub next_due_micros: Option<i64>,
}

#[derive(Clone, Debug, Default)]
pub struct OwnerCounterSnapshot(Arc<Counters>);

#[derive(Clone, Debug, Default)]
struct Counters {
    histories: BTreeMap<Address, History>,
    pending: BTreeSet<(i64, Address)>,
    first_attempt: BTreeSet<Address>,
}

impl Counters {
    fn index_image(&mut self, address: &Address, image: &Image) {
        if let Image::Pending {
            due_micros,
            attempt,
            ..
        } = image
        {
            self.pending.insert((*due_micros, address.clone()));
            if *attempt == 0 {
                self.first_attempt.insert(address.clone());
            }
        }
    }

    fn from_histories(histories: BTreeMap<Address, History>) -> Self {
        let mut counters = Self::default();
        for (address, history) in &histories {
            if let Some((_, image)) = history.images.last() {
                counters.index_image(address, image);
            }
        }
        counters.histories = histories;
        counters
    }

    fn reindex(&mut self) {
        *self = Self::from_histories(std::mem::take(&mut self.histories));
    }
}

fn moved() -> Anomaly {
    Anomaly::from_code(
        Kind::Conflict(ConflictKind::Conflict).code(),
        "The owner counter image has changed or is still open",
    )
}

impl OwnerCounterSnapshot {
    pub(super) fn is_empty(&self) -> bool {
        self.0.histories.is_empty()
    }

    fn plan(
        &self,
        edit: &OwnerCounterEdit,
        at: Timestamp,
    ) -> Result<BTreeMap<Address, (i64, Image)>> {
        let mut planned = BTreeMap::new();
        match &edit.decision {
            CounterDecision::Add(adds) => {
                for add in adds {
                    if !add.valid() || at.0 >= add.key.window_end_micros {
                        return Err(moved());
                    }
                    let address = Address {
                        tenure: edit.tenure,
                        key: add.key.clone(),
                    };
                    let prior = self.0.histories.get(&address).and_then(|history| {
                        history
                            .images
                            .last()
                            .map(|(_, image)| (history.close_at_micros, image))
                    });
                    let previous = match prior {
                        Some((
                            close_at,
                            Image::Pending {
                                amount, attempt: 0, ..
                            },
                        )) if close_at == add.close_at_micros => *amount,
                        None => 0,
                        Some(_) => return Err(moved()),
                    };
                    let (_, image) = planned.entry(address).or_insert((
                        add.close_at_micros,
                        Image::Pending {
                            amount: previous,
                            due_micros: add.close_at_micros,
                            attempt: 0,
                        },
                    ));
                    let Image::Pending {
                        amount, due_micros, ..
                    } = image
                    else {
                        return Err(moved());
                    };
                    if *due_micros != add.close_at_micros {
                        return Err(moved());
                    }
                    *amount = amount
                        .checked_add(u128::from(add.amount))
                        .ok_or_else(Anomaly::capacity_exceeded)?;
                }
            }
            CounterDecision::Settle {
                settlement,
                witnessed_lo,
            } => {
                if !settlement.valid() || settlement.serving_owner != edit.tenure.owner {
                    return Err(moved());
                }
                let history = self
                    .0
                    .histories
                    .get(&settlement.address)
                    .ok_or_else(moved)?;
                let Some((
                    revision,
                    Image::Pending {
                        amount,
                        due_micros,
                        attempt,
                    },
                )) = history.images.last()
                else {
                    return Err(moved());
                };
                if *revision != settlement.revision {
                    return Err(Anomaly::from_code(
                        Kind::Incorrect(IncorrectKind::Invalid).code(),
                        "A settlement must name the exact pending owner counter revision",
                    ));
                }
                if !ready(
                    settlement.address.tenure,
                    edit.tenure,
                    *due_micros,
                    *attempt,
                    *witnessed_lo,
                ) {
                    return Err(moved());
                }
                let image = match &settlement.outcome {
                    Outcome::Retire => Image::Retired,
                    Outcome::Park { cause } => Image::Parked {
                        amount: *amount,
                        cause: cause.clone(),
                    },
                    Outcome::Retry {
                        delay_micros,
                        attempt: next,
                    } => {
                        if attempt.checked_add(1) != Some(*next) {
                            return Err(moved());
                        }
                        let delay = i64::try_from(*delay_micros).map_err(|_| moved())?;
                        let due = at.0.checked_add(delay).ok_or_else(moved)?;
                        Image::Pending {
                            amount: *amount,
                            due_micros: due,
                            attempt: *next,
                        }
                    }
                };
                planned.insert(settlement.address.clone(), (history.close_at_micros, image));
            }
        }
        Ok(planned)
    }

    fn page(
        &self,
        serving: Tenure,
        through: Version,
        floor: Timestamp,
        due_through: Timestamp,
        after: Option<&Address>,
    ) -> CounterPage {
        let lower = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut rows = self
            .0
            .histories
            .range::<Address, _>((lower, Bound::Unbounded))
            .peekable();
        let mut counters = Vec::new();
        let mut last = None;
        let mut next_due_micros = None;
        for (address, history) in rows.by_ref().take(PAGE_SIZE) {
            last = Some(address);
            let images =
                &history.images[..history.images.partition_point(|(at, _)| *at <= through)];
            if let Some((
                revision,
                Image::Pending {
                    amount,
                    due_micros,
                    attempt,
                },
            )) = images.last()
            {
                let due = counter_due(address.tenure, serving, *due_micros, *attempt);
                if due > due_through.0 {
                    continue;
                }
                if due <= floor.0 {
                    counters.push(ClosedCounter {
                        address: address.clone(),
                        revision: *revision,
                        amount: *amount,
                        attempt: *attempt,
                    });
                } else {
                    next_due_micros =
                        Some(next_due_micros.map_or(due, |first: i64| first.min(due)));
                }
            }
        }
        let next = if rows.peek().is_some() {
            last.cloned()
        } else {
            None
        };
        CounterPage {
            counters,
            next,
            next_due_micros,
        }
    }

    pub(super) fn fold(
        &mut self,
        edit: &OwnerCounterEdit,
        at: Timestamp,
        version: Version,
    ) -> Result<()> {
        let planned = self.plan(edit, at)?;
        if planned.keys().any(|address| {
            self.0
                .histories
                .get(address)
                .and_then(|history| history.images.last())
                .is_some_and(|(previous, _)| *previous >= version)
        }) {
            return Err(invalid("The owner counter revision did not advance"));
        }
        let counters = Arc::make_mut(&mut self.0);
        for (address, (close_at_micros, image)) in planned {
            let history = counters
                .histories
                .entry(address.clone())
                .or_insert_with(|| History {
                    close_at_micros,
                    images: Vec::new(),
                });
            if let Some((
                _,
                Image::Pending {
                    due_micros,
                    attempt,
                    ..
                },
            )) = history.images.last()
            {
                counters.pending.remove(&(*due_micros, address.clone()));
                if *attempt == 0 {
                    counters.first_attempt.remove(&address);
                }
            }
            history.images.push((version, image.clone()));
            counters.index_image(&address, &image);
        }
        Ok(())
    }

    pub(super) fn rewind(&mut self, cap: Version) {
        if self.0.histories.is_empty() {
            return;
        }
        let counters = Arc::make_mut(&mut self.0);
        counters.histories.retain(|_, history| {
            history.images.truncate(
                history
                    .images
                    .partition_point(|(version, _)| *version <= cap),
            );
            !history.images.is_empty()
        });
        counters.reindex();
    }

    pub(super) fn trim_below(&mut self, floor: Version) {
        if self.0.histories.is_empty() {
            return;
        }
        Arc::make_mut(&mut self.0).histories.retain(|_, history| {
            let through = history
                .images
                .partition_point(|(version, _)| *version <= floor);
            history.images.drain(..through.saturating_sub(1));
            !matches!(history.images.as_slice(), [(version, Image::Retired)] if *version <= floor)
        });
    }

    pub(super) fn require_through(&self, cut: Version) -> Result<()> {
        if self
            .0
            .histories
            .values()
            .any(|history| history.images.last().is_some_and(|(at, _)| *at > cut))
        {
            return Err(invalid(
                "An owner counter revision exceeds its snapshot cut",
            ));
        }
        Ok(())
    }
}

fn ready(
    original: Tenure,
    serving: Tenure,
    due_micros: i64,
    attempt: u32,
    floor: Timestamp,
) -> bool {
    counter_due(original, serving, due_micros, attempt) <= floor.0
}

fn counter_due(original: Tenure, serving: Tenure, due_micros: i64, attempt: u32) -> i64 {
    if original != serving && attempt == 0 {
        Timestamp::MIN.0
    } else {
        due_micros
    }
}

impl DbHead {
    pub fn check_owner_counter_edit(&self, edit: &OwnerCounterEdit, time: Timestamp) -> Result<()> {
        self.index.owner_counters.plan(edit, time).map(drop)
    }

    pub fn with_owner_counter_edit(&self, edit: &OwnerCounterEdit) -> Result<Self> {
        let mut next = self.clone();
        let cut = next.head();
        let index = next.index_mut();
        index.admitted = edit.admit(&index.admitted, &crate::catalog::roots::host_inventory())?;
        index
            .owner_counters
            .fold(edit, cut.system_time, cut.basis.version())?;
        Ok(next)
    }

    pub fn without_owner_counters(&self) -> Self {
        let mut next = self.clone();
        next.index_mut().owner_counters = OwnerCounterSnapshot::default();
        next
    }

    /// The giver's stream has ended. Its original addresses travel with the
    /// entire range to the sole owner that can still settle them.
    pub fn inherit_owner_counters(&self, giver: &Self, through: Version) -> Result<Self> {
        let inherited = &giver.index.owner_counters.0.histories;
        if inherited.is_empty() {
            return Ok(self.clone());
        }
        let mut next = self.clone();
        let index = next.index_mut();
        let inventory = crate::catalog::roots::host_inventory();
        for (family, id) in [
            (OwnerCounterEdit::NAME, OwnerCounterEdit::ID),
            (OwnerCounterSnapshot::NAME, OwnerCounterSnapshot::ID),
        ] {
            if !index.admitted.schemas().any(|entry| entry == (family, id)) {
                index.admitted = index
                    .admitted
                    .apply(SchemaAdmitted::from_single(family, id), &inventory)?;
            }
        }
        let counters = Arc::make_mut(&mut index.owner_counters.0);
        for (address, history) in inherited {
            let count = history
                .images
                .partition_point(|(version, _)| *version <= through);
            if count == 0 {
                continue;
            }
            if counters.histories.contains_key(address) {
                return Err(invalid("Two live owners carry the same counter address"));
            }
            counters.histories.insert(
                address.clone(),
                History {
                    close_at_micros: history.close_at_micros,
                    images: history.images[..count].to_vec(),
                },
            );
        }
        counters.reindex();
        Ok(next)
    }

    pub fn owner_counter_due(&self, serving: Tenure) -> Option<i64> {
        let counters = &self.index.owner_counters.0;
        if counters
            .first_attempt
            .first()
            .into_iter()
            .chain(counters.first_attempt.last())
            .any(|address| address.tenure != serving)
        {
            return Some(0);
        }
        counters.pending.first().map(|(due, _)| *due)
    }

    pub fn owner_counter_page(
        &self,
        serving: Tenure,
        through: Version,
        floor: Timestamp,
        due_through: Timestamp,
        after: Option<&Address>,
    ) -> CounterPage {
        self.index
            .owner_counters
            .page(serving, through, floor, due_through, after)
    }
}

#[cfg(test)]
mod tests;
