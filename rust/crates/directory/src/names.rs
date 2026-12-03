//! `name#<name>`: the one key class with authority (T7, T13).
//!
//! A name moves only along these transitions, each a compare-and-set on the observed version:
//!
//! ```text
//! absent | Dropped ─► Creating(i) ─► Live(i) ─► Dropping(i) ─► Dropped
//!                         │            │ ▲  ▲
//!                         ▼            │ │  └── Moving{i, A, B} ◄─ Live(i) in A; ends Live(i) in B
//!                      Dropped         ▼ │
//!                              Restoring{from: i, to: j, cut, lost?} ─► Live(j)
//!                                        └─► Live(i), retiring j: the abort, before i is ended
//! ```
//!
//! Intent first (R7): every multi-step operation writes its intent state and arms
//! `due#…#<inc>#lifecycle` in one atomic batch ([`begin`]), and its last step writes the final state
//! and clears that item in one batch ([`finish`]). Incarnation ids are never reused: a transition that
//! would bind an incarnation the item already mentions is refused.

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use crate::{
    Cell, Condition, Domain, DueItem, DueKey, DueKind, Incarnation, Key, Millis, Obligation, Pool, Position, Table, Transacted, Value,
    Versioned, Write, Written,
};

/// The parent root a fork or restore child starts from (SPEC §5.7 step 2, §5.9 step 0): recorded in the intent
/// before the parent's holder pins it with `fork(child, at)`, so any driver can redo that `fork` with the same `at`
/// and check that the pin it returns is this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Basis {
    pub parent: Incarnation,
    /// The `through` of the parent's announced root.
    pub at: Position,
    /// That root's top-page digest.
    pub root: [u8; 32],
    /// The parent system time, in microseconds, the child reads that root as of, when it is below the root's head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap: Option<i64>,
}

/// The owner's declaration of a loss, carried by a declared-loss salvage (SPEC 5.9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossEvidence {
    /// The digest of the `Lineage` record in the salvaged incarnation's genesis.
    pub lineage: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum NameState {
    /// Intent to create `inc`: its genesis may or may not exist yet. A fork child carries its parent's `basis`.
    Creating {
        inc: Incarnation,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        basis: Option<Basis>,
    },
    /// `inc` is the name's database.
    Live { inc: Incarnation },
    /// Intent to drop `inc`: its holder ends it with `end(dispose)`.
    Dropping { inc: Incarnation },
    /// Intent to replace `from` by `to`, forked from `from` at `cut`. `basis` is the retained root of `from` that
    /// step 0 found at or below `cut`, which `to` is forked from. `lost` marks a declared-loss salvage, which has none.
    Restoring {
        from: Incarnation,
        to: Incarnation,
        cut: Position,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        basis: Option<Basis>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lost: Option<LossEvidence>,
    },
    /// Intent to move `inc` from one pool to another in the same storage domain.
    Moving { inc: Incarnation, from_pool: Pool, to_pool: Pool },
    /// No database. The name may be created again.
    Dropped,
}

impl NameState {
    /// The incarnation an operation in this state works on, and whose lifecycle item it arms.
    pub fn subject(&self) -> Option<Incarnation> {
        match self {
            Self::Creating { inc, .. } | Self::Live { inc } | Self::Dropping { inc } | Self::Moving { inc, .. } => Some(*inc),
            Self::Restoring { from, .. } => Some(*from),
            Self::Dropped => None,
        }
    }

    /// Whether this state is an intent that a lifecycle item must cover.
    pub fn is_intent(&self) -> bool {
        matches!(self, Self::Creating { .. } | Self::Dropping { .. } | Self::Restoring { .. } | Self::Moving { .. })
    }
}

/// `{inc, state, pool, cell, lineage}`: the incarnation lives in the state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NameItem {
    pub state: NameState,
    /// The pool the name's database is placed in. During `Moving` it stays the source pool.
    pub pool: Pool,
    pub cell: Cell,
    /// Every incarnation this name bound or intended before, oldest first. Never shrinks.
    pub lineage: Vec<Incarnation>,
    /// The fork depth of the name's database (SPEC §8 limit 18): the number of fork edges from it to a root database
    /// with no basis. Fixed when `Creating` is written (0 for a create, the parent's depth plus one for a fork) and kept
    /// by every later transition, so a fork reads its parent's depth from the parent's item without a walk. A restore
    /// or salvage keeps it: the successor takes `from`'s place, and `from` is ended. An item written before this field
    /// reads as depth 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub depth: u32,
    /// The database's history window in seconds (O7): how far back a point-in-time restore or an as-of read may reach.
    /// Set when `Creating` is written (the request's, else a fork parent's, else the node's `--history-window`), kept by
    /// every transition, and changed only by `Live(inc) → Live(inc)` ([`NameItem::with_history_window`]). The lifecycle
    /// writes it into the database's log before the name goes `Live`, so the log's fold always holds it. `None` only in
    /// an item written before this field, which takes the node's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_window_secs: Option<u64>,
}

fn is_zero(depth: &u32) -> bool {
    *depth == 0
}

/// What ingress does with a name (SPEC 5.1, A1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution {
    /// Route to `inc`, trying the pools in order.
    Serve { inc: Incarnation, pools: Vec<Pool> },
    /// A lifecycle operation is in flight: refuse retryably.
    Retry,
    /// No database: answer `Gone`.
    Gone,
}

impl NameItem {
    pub fn resolve(&self) -> Resolution {
        match &self.state {
            NameState::Live { inc } => Resolution::Serve { inc: *inc, pools: vec![self.pool.clone()] },
            NameState::Moving { inc, from_pool, to_pool } => Resolution::Serve { inc: *inc, pools: vec![to_pool.clone(), from_pool.clone()] },
            NameState::Creating { .. } | NameState::Dropping { .. } | NameState::Restoring { .. } => Resolution::Retry,
            NameState::Dropped => Resolution::Gone,
        }
    }

    /// Whether the item names `inc` anywhere: in its state or its lineage.
    pub fn mentions(&self, inc: Incarnation) -> bool {
        self.lineage.contains(&inc)
            || match &self.state {
                NameState::Restoring { from, to, .. } => *from == inc || *to == inc,
                state => state.subject() == Some(inc),
            }
    }

    /// absent | Dropped → Creating(inc), with the parent root of a fork child. `depth` is 0 without a basis and the
    /// parent's depth plus one with one.
    pub fn creating(
        previous: Option<&NameItem>, inc: Incarnation, basis: Option<Basis>, depth: u32, history_window_secs: Option<u64>,
        pool: Pool, cell: Cell,
    ) -> Result<Self> {
        let lineage = previous.map(|previous| previous.lineage.clone()).unwrap_or_default();
        checked(previous, Self { state: NameState::Creating { inc, basis }, pool, cell, lineage, depth, history_window_secs })
    }

    /// Live(inc) → Live(inc) with the history window `history_window_secs` (`None`: the node's default).
    pub fn with_history_window(&self, history_window_secs: Option<u64>) -> Result<Self> {
        if !matches!(self.state, NameState::Live { .. }) {
            return Err(illegal(self, "change the history window of"));
        }
        checked(Some(self), Self { history_window_secs, ..self.clone() })
    }

    /// Creating(inc) → Live(inc): the genesis exists.
    pub fn bind(&self) -> Result<Self> {
        let NameState::Creating { inc, .. } = self.state else { return Err(illegal(self, "bind")) };
        self.next(NameState::Live { inc }, None)
    }

    /// Creating(inc) → Dropped: the orphan abort. Only after it applied may a node end `inc`.
    pub fn abort(&self) -> Result<Self> {
        let NameState::Creating { inc, .. } = self.state else { return Err(illegal(self, "abort")) };
        self.next(NameState::Dropped, Some(inc))
    }

    /// Live(inc) → Dropping(inc).
    pub fn dropping(&self) -> Result<Self> {
        let NameState::Live { inc } = self.state else { return Err(illegal(self, "drop")) };
        self.next(NameState::Dropping { inc }, None)
    }

    /// Dropping(inc) → Dropped: `inc` was ended.
    pub fn dropped(&self) -> Result<Self> {
        let NameState::Dropping { inc } = self.state else { return Err(illegal(self, "finish dropping")) };
        self.next(NameState::Dropped, Some(inc))
    }

    /// Live(inc) → Restoring{from: inc, to, cut, basis, lost}.
    pub fn restoring(&self, to: Incarnation, cut: Position, basis: Option<Basis>, lost: Option<LossEvidence>) -> Result<Self> {
        let NameState::Live { inc } = self.state else { return Err(illegal(self, "restore")) };
        self.next(NameState::Restoring { from: inc, to, cut, basis, lost }, None)
    }

    /// Restoring{from, to} → Live(to): `from` was ended, or its end is retried by the lifecycle item.
    pub fn restored(&self) -> Result<Self> {
        let NameState::Restoring { from, to, .. } = self.state else { return Err(illegal(self, "finish restoring")) };
        self.next(NameState::Live { inc: to }, Some(from))
    }

    /// Restoring{from, to} → Live(from): the restore aborted before `from` was ended, and `to` is retired. Only a
    /// restore with a basis aborts; a declared-loss salvage's successor already exists.
    pub fn reverted(&self) -> Result<Self> {
        let NameState::Restoring { from, to, lost: None, .. } = self.state else { return Err(illegal(self, "revert restoring")) };
        self.next(NameState::Live { inc: from }, Some(to))
    }

    /// Live(inc) in pool A → Moving{inc, A, to_pool}.
    pub fn moving(&self, to_pool: Pool) -> Result<Self> {
        let NameState::Live { inc } = self.state else { return Err(illegal(self, "move")) };
        self.next(NameState::Moving { inc, from_pool: self.pool.clone(), to_pool }, None)
    }

    /// Moving{inc, A, B} → Live(inc) in pool B.
    pub fn moved(&self) -> Result<Self> {
        let NameState::Moving { inc, to_pool, .. } = &self.state else { return Err(illegal(self, "finish moving")) };
        let next = Self {
            state: NameState::Live { inc: *inc },
            pool: to_pool.clone(),
            cell: self.cell.clone(),
            lineage: self.lineage.clone(),
            depth: self.depth,
            history_window_secs: self.history_window_secs,
        };
        checked(Some(self), next)
    }

    fn next(&self, state: NameState, retire: Option<Incarnation>) -> Result<Self> {
        let mut lineage = self.lineage.clone();
        lineage.extend(retire);
        checked(Some(self), Self { state, pool: self.pool.clone(), cell: self.cell.clone(), lineage, depth: self.depth, history_window_secs: self.history_window_secs })
    }
}

fn checked(previous: Option<&NameItem>, next: NameItem) -> Result<NameItem> {
    if admits(previous, &next) {
        Ok(next)
    } else {
        Err(Anomaly::incorrect("rtdb.directory/name-transition", format!("A name cannot go from {:?} to {:?}", previous.map(|item| &item.state), next.state)))
    }
}

fn illegal(item: &NameItem, operation: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.directory/name-transition", format!("Cannot {operation} a name in state {:?}", item.state))
}

/// The transitions of T7 and T13: whether `previous` (absent when `None`) may become `next`.
pub fn admits(previous: Option<&NameItem>, next: &NameItem) -> bool {
    use NameState::*;
    // A `Creating` without a basis is a root (depth 0); a fork child is at least one edge deep.
    let depth_fits = |item: &NameItem| matches!(&item.state, Creating { basis, .. } if basis.is_none() == (item.depth == 0));
    let Some(previous) = previous else {
        return depth_fits(next) && next.lineage.is_empty();
    };
    // Only a new `Creating` sets the depth; every other transition keeps it.
    if !matches!(next.state, Creating { .. }) && previous.depth != next.depth {
        return false;
    }
    // Only a new `Creating` sets the history window, and only `Live(inc) → Live(inc)` changes it.
    let rewindows = matches!((&previous.state, &next.state), (Live { inc: was }, Live { inc }) if was == inc);
    if !matches!(next.state, Creating { .. }) && !rewindows && previous.history_window_secs != next.history_window_secs {
        return false;
    }
    let same_place = previous.pool == next.pool && previous.cell == next.cell;
    let same_lineage = previous.lineage == next.lineage;
    let retires = |inc: Incarnation| {
        next.lineage.len() == previous.lineage.len() + 1
            && next.lineage.starts_with(&previous.lineage)
            && next.lineage.last() == Some(&inc)
    };
    match (&previous.state, &next.state) {
        (Dropped, Creating { inc, .. }) => same_lineage && !previous.mentions(*inc) && depth_fits(next),
        (Creating { inc: was, .. }, Live { inc }) => was == inc && same_place && same_lineage,
        (Live { inc: was }, Live { inc }) => was == inc && same_place && same_lineage,
        (Creating { inc, .. }, Dropped) => same_place && retires(*inc),
        (Live { inc: was }, Dropping { inc }) => was == inc && same_place && same_lineage,
        (Dropping { inc }, Dropped) => same_place && retires(*inc),
        (Live { inc }, Restoring { from, to, .. }) => from == inc && !previous.mentions(*to) && same_place && same_lineage,
        (Restoring { from, to, .. }, Live { inc }) => same_place && ((to == inc && retires(*from)) || (from == inc && retires(*to))),
        (Live { inc: was }, Moving { inc, from_pool, to_pool }) => {
            was == inc && *from_pool == previous.pool && to_pool != from_pool && same_place && same_lineage
        }
        (Moving { inc: was, to_pool, .. }, Live { inc }) => {
            was == inc && next.pool == *to_pool && previous.cell == next.cell && same_lineage
        }
        _ => false,
    }
}

fn condition(observed: Option<&Versioned<NameItem>>) -> Condition {
    observed.map_or(Condition::Absent, |observed| Condition::Version(observed.version))
}

fn require(observed: Option<&Versioned<NameItem>>, next: &NameItem) -> Result<()> {
    if admits(observed.map(|observed| &observed.value), next) {
        Ok(())
    } else {
        Err(Anomaly::incorrect(
            "rtdb.directory/name-transition",
            format!("A name cannot go from {:?} to {:?}", observed.map(|observed| &observed.value.state), next.state),
        ))
    }
}

/// The lifecycle item of the operation whose state is `state`.
pub fn lifecycle_key(domain: &Domain, state: &NameState) -> Option<DueKey> {
    state.subject().map(|inc| DueKey::new(domain.clone(), inc, DueKind::Lifecycle))
}

/// One name transition from the consistently read `observed` item, conditioned on its version.
pub async fn transition(table: &dyn Table, name: &str, observed: Option<&Versioned<NameItem>>, next: NameItem) -> Result<Written> {
    require(observed, &next)?;
    table.put_if(&Key::name(name), condition(observed), Value::Name(next)).await
}

/// Writes an intent state and arms its lifecycle item at `due_at`, atomically (R7).
pub async fn begin(
    table: &dyn Table, name: &str, domain: &Domain, observed: Option<&Versioned<NameItem>>, next: NameItem, due_at: Millis,
) -> Result<Transacted> {
    require(observed, &next)?;
    let Some(key) = next.state.is_intent().then(|| lifecycle_key(domain, &next.state)).flatten() else {
        return Err(Anomaly::incorrect("rtdb.directory/name-transition", "Only an intent state begins a lifecycle operation"));
    };
    let due = DueItem { obligation: Obligation::Lifecycle { name: name.to_owned() }, due_at };
    table.transact(vec![
        Write::Put { key: Key::name(name), condition: condition(observed), value: Value::Name(next) },
        Write::Put { key: Key::Due(key), condition: Condition::Always, value: Value::Due(due) },
    ]).await
}

/// Writes the state that ends a lifecycle operation, clears the operation's lifecycle item and arms
/// `then` (for example the dropped incarnation's `dispose` item), atomically.
pub async fn finish(
    table: &dyn Table, name: &str, domain: &Domain, observed: &Versioned<NameItem>, next: NameItem, then: Option<(DueKey, DueItem)>,
) -> Result<Transacted> {
    require(Some(observed), &next)?;
    let Some(key) = lifecycle_key(domain, &observed.value.state).filter(|_| observed.value.state.is_intent()) else {
        return Err(Anomaly::incorrect("rtdb.directory/name-transition", "Only an intent state finishes a lifecycle operation"));
    };
    let mut writes = vec![
        Write::Put { key: Key::name(name), condition: Condition::Version(observed.version), value: Value::Name(next) },
        Write::Delete { key: Key::Due(key), condition: Condition::Always },
    ];
    if let Some((key, item)) = then {
        writes.push(Write::Put { key: Key::Due(key), condition: Condition::Always, value: Value::Due(item) });
    }
    table.transact(writes).await
}

#[cfg(test)]
mod basis_tests {
    use super::Basis;
    use crate::Incarnation;

    #[test]
    fn an_uncapped_basis_encodes_as_it_did_before_a_cap_existed_and_a_capped_one_round_trips() {
        let uncapped = Basis { parent: Incarnation(uuid::Uuid::from_u128(1)), at: 7, root: [2; 32], cap: None };
        let json = serde_json::to_value(uncapped).unwrap();
        assert!(json.get("cap").is_none());
        assert_eq!(serde_json::from_value::<Basis>(json).unwrap(), uncapped);
        let capped = Basis { cap: Some(150), ..uncapped };
        assert_eq!(serde_json::from_value::<Basis>(serde_json::to_value(capped).unwrap()).unwrap(), capped);
    }
}
