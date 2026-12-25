//! The deciding owner's counters over its retained version line.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    sync::Arc,
};

use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory};
use rtdb_typed::{
    fence::FenceActor,
    owner_counter::{Add, Address, MAX_ACTOR_COUNTERS, MAX_RETRY_DELAY_MICROS, Outcome, PAGE_SIZE, Settlement, Tenure},
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, BusyKind, ConflictKind, IncorrectKind, Kind, Result},
    schema::Schema,
    timestamp::Timestamp,
};

use super::{DbHead, snapshots::invalid, value_line::ValueLine};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
mod wire;
pub use wire::{
    decode_owner_counter_add, decode_owner_counter_settlement, encode_owner_counter_add,
    encode_owner_counter_settlement,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CounterDecision {
    Add {
        actor: FenceActor,
        adds: Vec<Add>,
    },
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
    pub fn admit(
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
    images: ValueLine<Image>,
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
    /// How many of the pending counters each actor holds.
    held: BTreeMap<FenceActor, usize>,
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
            if self.pending.insert((*due_micros, address.clone())) {
                *self.held.entry(address.actor).or_default() += 1;
            }
            if *attempt == 0 {
                self.first_attempt.insert(address.clone());
            }
        }
    }

    fn end_pending(&mut self, address: &Address, due_micros: i64) {
        if !self.pending.remove(&(due_micros, address.clone())) {
            return;
        }
        if let Some(held) = self.held.get_mut(&address.actor) {
            *held -= 1;
            if *held == 0 {
                self.held.remove(&address.actor);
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
            CounterDecision::Add { actor, adds } => {
                for add in adds {
                    if !add.valid() || at.0 >= add.key.window_end_micros {
                        return Err(moved());
                    }
                    let address = Address {
                        tenure: edit.tenure,
                        actor: *actor,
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
                let ends = match settlement.outcome {
                    Outcome::Retire | Outcome::Park { .. } => true,
                    Outcome::Retry { .. } => false,
                };
                let from = step::settles_from(ends, settlement.address.tenure != edit.tenure, *due_micros, *attempt);
                if !step::closed(from, witnessed_lo.0) {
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
                        let due = step::retried(*attempt, *next, at.0, *delay_micros).ok_or_else(moved)?;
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
            if let Some((
                revision,
                Image::Pending {
                    amount,
                    due_micros,
                    attempt,
                },
            )) = history.images.entry_at(through)
            {
                let due = step::due(address.tenure != serving, *due_micros, *attempt);
                match step::stand(due, floor.0, due_through.0) {
                    step::Stand::Closed => counters.push(ClosedCounter {
                        address: address.clone(),
                        revision: *revision,
                        amount: *amount,
                        attempt: *attempt,
                    }),
                    step::Stand::Waits => next_due_micros = Some(step::earliest(next_due_micros, due)),
                    step::Stand::Later => {}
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
                    images: ValueLine::new(),
                });
            let ended = match history.images.last() {
                Some((
                    _,
                    Image::Pending {
                        due_micros,
                        attempt,
                        ..
                    },
                )) => Some((*due_micros, *attempt)),
                _ => None,
            };
            history.images.enter(version, image.clone());
            if let Some((due_micros, attempt)) = ended {
                counters.end_pending(&address, due_micros);
                if attempt == 0 {
                    counters.first_attempt.remove(&address);
                }
            }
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
            history.images.rewind(cap);
            !history.images.is_empty()
        });
        counters.reindex();
    }

    pub(super) fn trim_below(&mut self, floor: Version) {
        if self.0.histories.is_empty() {
            return;
        }
        Arc::make_mut(&mut self.0).histories.retain(|_, history| {
            history.images.trim_below(floor);
            !matches!(history.images.entries(), [(version, Image::Retired)] if *version <= floor)
        });
    }

    pub(super) fn require_through(&self, cut: Version) -> Result<()> {
        if self
            .0
            .histories
            .values()
            .any(|history| history.images.ends_by(cut).is_err())
        {
            return Err(invalid(
                "An owner counter revision exceeds its snapshot cut",
            ));
        }
        Ok(())
    }
}

impl DbHead {
    /// The counters as they stood at `cut`, for a database that takes them over.
    pub(crate) fn owner_counters_through(&self, cut: Version) -> OwnerCounterSnapshot {
        let mut counters = self.index.owner_counters.clone();
        counters.rewind(cut);
        counters
    }

    /// This birth with the `counters` that its lost predecessor owed. Each keeps its address, which names the lost database,
    /// and is due at once if no attempt settled it yet. The predecessor can have delivered one before, with another amount if
    /// an add above the cut was lost too: a receiver counts an address once.
    pub(crate) fn taking_over_counters(mut self, counters: OwnerCounterSnapshot) -> Self {
        self.index_mut().owner_counters = counters;
        self
    }

    pub fn check_owner_counter_edit(&self, edit: &OwnerCounterEdit, time: Timestamp) -> Result<()> {
        self.index.owner_counters.plan(edit, time).map(drop)
    }

    /// Refuses adds that would open more counters than their actor may hold. The decision asks it and a replay does not, so
    /// the bound can change without a change to what a record means.
    pub fn require_owner_counter_room(&self, edit: &OwnerCounterEdit) -> Result<()> {
        let CounterDecision::Add { actor, adds } = &edit.decision else {
            return Ok(());
        };
        let counters = &self.index.owner_counters.0;
        let opened = adds
            .iter()
            .map(|add| Address {
                tenure: edit.tenure,
                actor: *actor,
                key: add.key.clone(),
            })
            .filter(|address| !counters.histories.contains_key(address))
            .collect::<BTreeSet<_>>()
            .len();
        let held = counters.held.get(actor).copied().unwrap_or_default();
        if !step::has_room(held, opened, MAX_ACTOR_COUNTERS) {
            return Err(Anomaly::from_code(
                Kind::Busy(BusyKind::Busy).code(),
                "The owner counter quota of this actor is full",
            ));
        }
        Ok(())
    }

    /// Refuses a retry that would wait longer than [`MAX_RETRY_DELAY_MICROS`]. The decision asks it and a replay does not, as for
    /// the room of an actor.
    pub fn require_owner_counter_retry_bound(edit: &OwnerCounterEdit) -> Result<()> {
        match &edit.decision {
            CounterDecision::Settle { settlement, .. } if !settlement.waits_within_bound() => Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(),
                format!("An owner counter is tried again within {MAX_RETRY_DELAY_MICROS} microseconds"),
            )),
            CounterDecision::Settle { .. } | CounterDecision::Add { .. } => Ok(()),
        }
    }

    pub fn with_owner_counter_edit(&self, edit: &OwnerCounterEdit) -> Result<Self> {
        let mut next = self.clone();
        let cut = next.head();
        let index = next.index_mut();
        index.admitted = edit.admit(&index.admitted, &crate::catalog::roots::base_inventory())?;
        index
            .owner_counters
            .fold(edit, cut.system_time, cut.basis.version())?;
        Ok(next)
    }

    /// How many counters are owed to their receivers: no settlement retired or parked them.
    pub fn owed_owner_counters(&self) -> usize { self.index.owner_counters.0.pending.len() }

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
