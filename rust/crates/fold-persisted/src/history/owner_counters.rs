//! The deciding owner's counters over its retained version line.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    sync::Arc,
};

use rtdb_history::admission::{AdmittedSchemas, SchemaInventory};
use rtdb_typed_model::{
    owner_counter::CounterActor,
    owner_counter::{Add, Address, MAX_ACTOR_COUNTERS, MAX_RETRY_DELAY_MICROS, Outcome, PAGE_SIZE, Settlement, Tenure},
};
use rtdb_storage_encoding::{coord::Version, keyed_index::{Noted, renote}, schema::Schema, tally};
use rtdb_value::{error::{Anomaly, BusyKind, ConflictKind, IncorrectKind, Kind, Result}, timestamp::Timestamp};

use super::{DbHead, snapshots::invalid, value_line::ValueLine};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
#[path = "owner_counters_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owner_counters_step;
use step::Image;
mod wire;
pub use wire::{
    decode_owner_counter_add, decode_owner_counter_settlement, encode_owner_counter_add,
    encode_owner_counter_settlement,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CounterDecision {
    Add {
        actor: CounterActor,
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
        admitted.including([
            (Self::NAME, Self::ID),
            (OwnerCounterSnapshot::NAME, OwnerCounterSnapshot::ID),
            (crate::sections::TxBatch::NAME, crate::sections::TxBatch::ID),
        ], inventory)
    }
}

impl Image {
    /// What the index of the counters says of this image: when it is due if it is still owed, and whether no attempt settled it.
    fn noted(&self) -> Noted<i64> {
        let (at, marked) = owner_counters_step::noted(self.pending());
        Noted { at, marked }
    }

    /// The amount, the due time and the attempts of a counter that is still owed.
    fn pending(&self) -> Option<(u128, i64, u32)> {
        match self {
            Self::Pending { amount, due_micros, attempt } => Some((*amount, *due_micros, *attempt)),
            Self::Parked { .. } | Self::Retired => None,
        }
    }
}

/// What the index says of a counter that has no image.
const UNNOTED: Noted<i64> = Noted { at: None, marked: false };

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

impl ClosedCounter {
    fn new(address: Address, revision: Version, amount: u128, tries: u32) -> Self {
        Self { address, revision, amount, attempt: tries }
    }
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
    held: BTreeMap<CounterActor, u64>,
    first_attempt: BTreeSet<Address>,
}

impl Counters {
    /// Takes what the index says of `address` from the image that `was` the last one to `image`.
    fn index_image(&mut self, address: &Address, was: Noted<i64>, image: &Image) {
        let now = image.noted();
        renote(&mut self.pending, &mut self.first_attempt, address, was, now);
        if was.at.is_some() { tally::take(&mut self.held, address.actor, 1); }
        if now.at.is_some() { tally::give(&mut self.held, address.actor, 1); }
    }

    fn from_histories(histories: BTreeMap<Address, History>) -> Self {
        let mut counters = Self::default();
        for (address, history) in &histories {
            if let Some((_, image)) = history.images.last() {
                counters.index_image(address, UNNOTED, image);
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

    fn plan(&self, edit: &OwnerCounterEdit, at: Timestamp) -> Result<BTreeMap<Address, (i64, Image)>> {
        match &edit.decision {
            CounterDecision::Add { actor, adds } => self.plan_adds(edit.tenure, *actor, adds, at),
            CounterDecision::Settle { settlement, witnessed_lo } => {
                self.plan_settlement(edit.tenure, settlement, *witnessed_lo, at)
            }
        }
    }

    fn plan_adds(&self, tenure: Tenure, actor: CounterActor, adds: &[Add], at: Timestamp) -> Result<BTreeMap<Address, (i64, Image)>> {
        let mut planned: BTreeMap<Address, (i64, u128)> = BTreeMap::new();
        for add in adds {
            if !owner_counters_step::accepts_add(add.valid(), at.0, add.key.window_end_micros) {
                return Err(moved());
            }
            let address = Address { tenure, actor, key: add.key.clone() };
            // A second add of the same batch finds what the first one leaves.
            let standing = planned.get(&address).map(|(closes, amount)| owner_counters_step::batch_standing(*closes, *amount))
                .or_else(|| self.standing(&address));
            let previous = step::found(standing, add.close_at_micros).ok_or_else(moved)?;
            let amount = owner_counters_step::add_amount(previous, add.amount).ok_or_else(Anomaly::capacity_exceeded)?;
            planned.insert(address, (add.close_at_micros, amount));
        }
        Ok(planned.into_iter().map(|(address, (closes, amount))| {
            let (amount, due_micros, attempt) = owner_counters_step::new_pending(amount, closes);
            (address, (closes, Image::Pending { amount, due_micros, attempt }))
        }).collect())
    }

    /// When the counter closes, and the amount and the attempts if it is still owed.
    fn standing(&self, address: &Address) -> Option<(i64, Option<(u128, u32)>)> {
        let history = self.0.histories.get(address)?;
        let (_, image) = history.images.last()?;
        Some((history.close_at_micros, image.pending().map(|(amount, _, attempt)| (amount, attempt))))
    }

    fn plan_settlement(
        &self, tenure: Tenure, settlement: &Settlement, witnessed_lo: Timestamp, at: Timestamp,
    ) -> Result<BTreeMap<Address, (i64, Image)>> {
        let history = self.0.histories.get(&settlement.address).ok_or_else(moved)?;
        let (revision, image) = history.images.last().ok_or_else(moved)?;
        let (amount, due_micros, attempt) = image.pending().ok_or_else(moved)?;
        let (ask, cause) = match &settlement.outcome {
            Outcome::Retire => (step::Ask::Retire, ""),
            Outcome::Park { cause } => (step::Ask::Park, cause.as_str()),
            Outcome::Retry { delay_micros, attempt } => (step::Ask::Retry { attempt: *attempt, delay_micros: *delay_micros }, ""),
        };
        let owed = step::Owed { other_tenure: settlement.address.tenure != tenure, revision: revision.0, due_micros, attempt };
        let serving = owner_counters_step::serves_owner(settlement.serving_owner, tenure.owner);
        let image = match step::next_image(settlement.valid(), serving, owed, settlement.revision.0, ask, witnessed_lo.0, at.0) {
            step::NextImage::OtherRevision => return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A settlement must name the exact pending owner counter revision",
            )),
            step::NextImage::Refused => return Err(moved()),
            step::NextImage::Retired => Image::Retired,
            step::NextImage::Parked => Image::Parked { amount, cause: cause.to_owned() },
            step::NextImage::Pending { due_micros, attempt } => Image::Pending { amount, due_micros, attempt },
        };
        Ok(BTreeMap::from([(settlement.address.clone(), (history.close_at_micros, image))]))
    }

    fn page(
        &self, serving: Tenure, through: Version, floor: Timestamp, due_through: Timestamp, after: Option<&Address>,
    ) -> CounterPage {
        let lower = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut rows = self.0.histories.range::<Address, _>((lower, Bound::Unbounded)).peekable();
        let mut counters = Vec::new();
        let mut last = None;
        let mut next_due_micros = None;
        for (address, history) in rows.by_ref().take(PAGE_SIZE) {
            last = Some(address);
            let Some((revision, (amount, due_micros, tries))) = history.images.entry_at(through)
                .and_then(|(revision, image)| Some((*revision, image.pending()?))) else { continue };
            if step::visit_pending(address.tenure != serving, due_micros, tries, floor.0, due_through.0, &mut next_due_micros) {
                counters.push(ClosedCounter::new(address.clone(), revision, amount, tries));
            }
        }
        let next = owner_counters_step::page_cursor(rows.peek().is_some(), last).cloned();
        CounterPage { counters, next, next_due_micros }
    }

    pub(super) fn fold(
        &mut self,
        edit: &OwnerCounterEdit,
        at: Timestamp,
        version: Version,
    ) -> Result<()> {
        let planned = self.plan(edit, at)?;
        if planned.keys().any(|address| {
            let previous = self.0.histories.get(address)
                .and_then(|history| history.images.last())
                .map(|(revision, _)| revision.0);
            !owner_counters_step::can_enter(previous, version.0)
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
            let was = history.images.last().map_or(UNNOTED, |(_, image)| image.noted());
            history.images.enter(version, image.clone());
            counters.index_image(&address, was, &image);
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
            owner_counters_step::keep_history(matches!(history.images.only_from(floor), Some(Image::Retired)))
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
        if !step::has_room(tally::held_at(&counters.held, actor), opened as u64, MAX_ACTOR_COUNTERS as u64) {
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
        let all_local = serving.opened_all(counters.first_attempt.first(), counters.first_attempt.last());
        owner_counters_step::next_due(all_local, counters.pending.first().map(|(due, _)| *due))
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
#[test]
fn adds_stop_at_the_window_end_and_the_amount_limit() {
    assert!(!owner_counters_step::accepts_add(true, 7, 7));
    assert_eq!(owner_counters_step::add_amount(u128::MAX - 1, 1), Some(u128::MAX));
    assert_eq!(owner_counters_step::add_amount(u128::MAX, 1), None);
    let planned = owner_counters_step::batch_standing(7, u128::MAX - 1);
    assert_eq!(step::found(Some(planned), 8), None);
    assert_eq!(step::found(Some(planned), 7), Some(u128::MAX - 1));
    let fresh = owner_counters_step::new_pending(u128::MAX, 7);
    assert_eq!(owner_counters_step::noted(Some(fresh)), (Some(7), true));
    assert!(!owner_counters_step::can_enter(Some(7), 7));
}

#[cfg(test)]
mod tests;
