//! The deciding owner's counters over its retained version line.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    sync::Arc,
};

use rtdb_history::admission::{AdmittedSchemas, SchemaInventory};
use rtdb_typed::{
    fence::FenceActor,
    owner_counter::{Add, Address, MAX_ACTOR_COUNTERS, MAX_RETRY_DELAY_MICROS, Outcome, PAGE_SIZE, Settlement, Tenure},
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, BusyKind, ConflictKind, IncorrectKind, Kind, Result},
    schema::Schema,
    tally,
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
        admitted.including([
            (Self::NAME, Self::ID),
            (OwnerCounterSnapshot::NAME, OwnerCounterSnapshot::ID),
            (crate::sections::TxBatch::NAME, crate::sections::TxBatch::ID),
        ], inventory)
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

impl Image {
    /// The amount, the due time and the attempts of a counter that is still owed.
    fn pending(&self) -> Option<(u128, i64, u32)> {
        match self {
            Self::Pending { amount, due_micros, attempt } => Some((*amount, *due_micros, *attempt)),
            Self::Parked { .. } | Self::Retired => None,
        }
    }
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
    held: BTreeMap<FenceActor, u64>,
    first_attempt: BTreeSet<Address>,
}

impl Counters {
    fn index_image(&mut self, address: &Address, image: &Image) {
        let Some((_, due_micros, attempt)) = image.pending() else { return };
        if self.pending.insert((due_micros, address.clone())) {
            tally::give(&mut self.held, address.actor, 1);
        }
        if attempt == 0 {
            self.first_attempt.insert(address.clone());
        }
    }

    /// The pending image of `address` that was due at `due_micros` stands no more.
    fn end_pending(&mut self, address: &Address, due_micros: i64) {
        if self.pending.remove(&(due_micros, address.clone())) {
            tally::take(&mut self.held, address.actor, 1);
        }
        self.first_attempt.remove(address);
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

    fn plan(&self, edit: &OwnerCounterEdit, at: Timestamp) -> Result<BTreeMap<Address, (i64, Image)>> {
        match &edit.decision {
            CounterDecision::Add { actor, adds } => self.plan_adds(edit.tenure, *actor, adds, at),
            CounterDecision::Settle { settlement, witnessed_lo } => {
                self.plan_settlement(edit.tenure, settlement, *witnessed_lo, at)
            }
        }
    }

    fn plan_adds(&self, tenure: Tenure, actor: FenceActor, adds: &[Add], at: Timestamp) -> Result<BTreeMap<Address, (i64, Image)>> {
        let mut planned: BTreeMap<Address, (i64, u128)> = BTreeMap::new();
        for add in adds {
            if !add.valid() || at.0 >= add.key.window_end_micros {
                return Err(moved());
            }
            let address = Address { tenure, actor, key: add.key.clone() };
            // A second add of the same batch finds what the first one leaves.
            let standing = planned.get(&address).map(|(closes, amount)| (*closes, Some((*amount, 0))))
                .or_else(|| self.standing(&address));
            let amount = step::found(standing, add.close_at_micros).ok_or_else(moved)?
                .checked_add(u128::from(add.amount)).ok_or_else(Anomaly::capacity_exceeded)?;
            planned.insert(address, (add.close_at_micros, amount));
        }
        Ok(planned.into_iter().map(|(address, (closes, amount))| {
            (address, (closes, Image::Pending { amount, due_micros: closes, attempt: 0 }))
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
        if !settlement.valid() || settlement.serving_owner != tenure.owner {
            return Err(moved());
        }
        let history = self.0.histories.get(&settlement.address).ok_or_else(moved)?;
        let (revision, image) = history.images.last().ok_or_else(moved)?;
        let (amount, due_micros, attempt) = image.pending().ok_or_else(moved)?;
        let retry = match settlement.outcome {
            Outcome::Retry { delay_micros, attempt } => Some((attempt, delay_micros)),
            Outcome::Retire | Outcome::Park { .. } => None,
        };
        let settled = step::settled(
            step::Owed { other_tenure: settlement.address.tenure != tenure, revision: revision.0, due_micros, attempt },
            settlement.revision.0, retry, witnessed_lo.0, at.0,
        );
        let image = match (settled, &settlement.outcome) {
            (step::Settled::OtherRevision, _) => return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A settlement must name the exact pending owner counter revision",
            )),
            (step::Settled::Ends, Outcome::Retire) => Image::Retired,
            (step::Settled::Ends, Outcome::Park { cause }) => Image::Parked { amount, cause: cause.clone() },
            (step::Settled::Waits { due_micros, attempt }, Outcome::Retry { .. }) => Image::Pending { amount, due_micros, attempt },
            (step::Settled::Refused | step::Settled::Ends | step::Settled::Waits { .. }, _) => return Err(moved()),
        };
        Ok(BTreeMap::from([(settlement.address.clone(), (history.close_at_micros, image))]))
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
            let Some((revision, image)) = history.images.entry_at(through) else { continue };
            let Some((amount, due_micros, attempt)) = image.pending() else { continue };
            let due = step::due(address.tenure != serving, due_micros, attempt);
            match step::stand(due, floor.0, due_through.0) {
                step::Stand::Closed => counters.push(ClosedCounter { address: address.clone(), revision: *revision, amount, attempt }),
                step::Stand::Waits => next_due_micros = Some(step::earliest(next_due_micros, due)),
                step::Stand::Later => {}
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
            let ended = history.images.last().and_then(|(_, image)| image.pending());
            history.images.enter(version, image.clone());
            if let Some((_, due_micros, _)) = ended {
                counters.end_pending(&address, due_micros);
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
