//! The bytes a request's operators hold at once.
//!
//! An operator charges its state to the request's one [`Admission`] before it allocates it: group keys, accumulators,
//! extrema, hits and scratch. A native read passes its own read budget. A caller that runs passive operators over rows
//! it already admitted passes a [`Workspace`], and gives every operator of one request the same one, so their
//! concurrent state adds up.
//!
//! Only admitted, disclosed inputs are charged, so neither a refusal nor [`Workspace::peak`] says anything about a row
//! the reader may not see. The result bound and the logical work are separate quantities with their own refusals.

use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};

use crate::{model::Value, read::Admission};

/// The state one request's operators may hold together.
pub const OPERATOR_STATE_BYTES: u64 = 64 << 20;

fn exhausted() -> Anomaly {
    let kind = Kind::Busy(BusyKind::ResourceExhausted);
    Anomaly::from_code(kind.code(), "The operators of this request exceed its state budget")
}

/// An in-memory [`Admission`] for operators that run outside a native read.
#[derive(Debug)]
pub struct Workspace {
    limit: u64,
    held: u64,
    peak: u64,
    ceiling: Option<u64>,
}

impl Workspace {
    pub fn new(limit: u64) -> Self { Self { limit, held: 0, peak: 0, ceiling: None } }

    /// An account that measures and never refuses, for a replay at ordering: its inputs are already held, and its verdict
    /// may not depend on capacity.
    pub fn unlimited() -> Self { Self::new(u64::MAX) }

    /// The maximum bytes this account may hold at once.
    pub fn limit(&self) -> u64 { self.limit }

    /// The bytes still admissible before hitting [`Self::limit`].
    pub fn remaining(&self) -> u64 { self.limit.saturating_sub(self.held) }

    /// The most bytes held at once so far. Operator telemetry only.
    pub fn peak(&self) -> u64 { self.peak }
}

impl Default for Workspace {
    fn default() -> Self { Self::new(OPERATOR_STATE_BYTES) }
}

impl Admission for Workspace {
    fn admit(&mut self, bytes: u64) -> Result<()> {
        let held = self.held.checked_add(bytes).filter(|held| *held <= self.limit).ok_or_else(exhausted)?;
        self.held = held;
        self.peak = self.peak.max(held);
        Ok(())
    }

    fn charged(&self) -> u64 { self.held }

    fn release(&mut self, bytes: u64) { self.held = self.held.saturating_sub(bytes); }

    fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }

    fn headroom(&self) -> Option<u64> {
        let room = self.remaining();
        Some(self.ceiling.map_or(room, |ceiling| room.min(ceiling.saturating_sub(self.held))))
    }
}

#[derive(Debug)]
struct AccountState {
    limit: u64,
    held: u64,
    peak: u64,
}

/// One node in a compositional account hierarchy. Locks are acquired strictly child-to-parent so
/// concurrent charges and releases across sibling sub-accounts never deadlock.
#[derive(Debug)]
struct AccountNode {
    state: Mutex<AccountState>,
    parent: Option<Arc<AccountNode>>,
}

impl AccountNode {
    fn new(limit: u64, parent: Option<Arc<AccountNode>>) -> Arc<Self> {
        Arc::new(Self { state: Mutex::new(AccountState { limit, held: 0, peak: 0 }), parent })
    }

    fn admit(&self, bytes: u64) -> Result<()> {
        self.admit_up_to(bytes, None, None)
    }

    fn admit_under(&self, bytes: u64, ceiling: Option<u64>) -> Result<()> {
        self.admit_up_to(bytes, ceiling, None)
    }

    fn admit_up_to(&self, bytes: u64, ceiling: Option<u64>, stop: Option<*const AccountNode>) -> Result<()> {
        if bytes == 0 || stop.is_some_and(|lca| std::ptr::eq(self, lca)) {
            return Ok(());
        }
        let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let next = state.held.checked_add(bytes).ok_or_else(exhausted)?;
        if ceiling.is_some_and(|ceiling| next > ceiling) {
            return Err(crate::optimizer::over_allowance());
        }
        if next > state.limit {
            return Err(exhausted());
        }
        if let Some(parent) = &self.parent {
            parent.admit_up_to(bytes, None, stop)?;
        }
        state.held = next;
        state.peak = state.peak.max(next);
        Ok(())
    }

    fn release(&self, bytes: u64) {
        self.release_up_to(bytes, None);
    }

    fn release_up_to(&self, bytes: u64, stop: Option<*const AccountNode>) {
        if bytes == 0 || stop.is_some_and(|lca| std::ptr::eq(self, lca)) {
            return;
        }
        let released = {
            let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let released = bytes.min(state.held);
            state.held -= released;
            released
        };
        if released > 0 && let Some(parent) = &self.parent {
            parent.release_up_to(released, stop);
        }
    }

    fn set_limit(&self, limit: u64) {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).limit = limit;
    }

    fn excess(&self) -> u64 {
        let mut over = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.held.saturating_sub(state.limit)
        };
        let mut ancestor = self.parent.as_deref();
        while let Some(parent) = ancestor {
            let state = parent.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            over = over.max(state.held.saturating_sub(state.limit));
            ancestor = parent.parent.as_deref();
        }
        over
    }

    fn lowest_common_ancestor(&self, other: &Self) -> Option<*const AccountNode> {
        let mut ancestors: Vec<*const AccountNode> = Vec::new();
        let mut cur = Some(self);
        while let Some(node) = cur {
            ancestors.push(node as *const AccountNode);
            cur = node.parent.as_deref();
        }
        let mut cursor = Some(other);
        while let Some(node) = cursor {
            let ptr = node as *const AccountNode;
            if ancestors.contains(&ptr) {
                return Some(ptr);
            }
            cursor = node.parent.as_deref();
        }
        None
    }

    fn charged(&self) -> u64 {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).held
    }

    fn peak(&self) -> u64 {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).peak
    }

    fn limit(&self) -> u64 {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).limit
    }

    fn remaining(&self) -> u64 {
        let mut room = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.limit.saturating_sub(state.held)
        };
        let mut ancestor = self.parent.as_deref();
        while let Some(parent) = ancestor {
            let state = parent.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            room = room.min(state.limit.saturating_sub(state.held));
            ancestor = parent.parent.as_deref();
        }
        room
    }
}

/// A cloneable, compositional memory account shared across a request's operators and RAII [`Hold`]s.
///
/// Operators that take `&mut impl Admission` compose directly with `&mut account`, while concurrent
/// allocations, decoded JSON rows, temporal walks and retained entries acquire owned [`Hold`]s that
/// release their charged bytes exactly once on drop, refusal, retry or cancellation.
#[derive(Clone, Debug)]
pub struct Account {
    node: Arc<AccountNode>,
    ceiling: Option<u64>,
}

impl Account {
    pub fn new(limit: u64) -> Self { Self { node: AccountNode::new(limit, None), ceiling: None } }

    /// An account that measures and never refuses, for a replay at ordering.
    pub fn unlimited() -> Self { Self::new(u64::MAX) }

    /// A sub-account capped at `limit` whose charges also debit this parent account atomically.
    /// Releasing a child charge credits both child and parent exactly once.
    pub fn child(&self, limit: u64) -> Self {
        Self { node: AccountNode::new(limit, Some(Arc::clone(&self.node))), ceiling: None }
    }

    pub fn limit(&self) -> u64 { self.node.limit() }

    /// Update this account's byte ceiling in place (quota shrink or expansion).
    /// Existing holds retain their exact bytes so they release cleanly; new growth refuses
    /// while held bytes exceed the updated ceiling on this account or any ancestor.
    pub fn set_limit(&self, limit: u64) { self.node.set_limit(limit); }

    /// Maximum bytes by which this account or any ancestor currently exceeds its limit.
    pub fn excess(&self) -> u64 { self.node.excess() }

    /// True iff this account or any ancestor is currently over its limit.
    pub fn over_limit(&self) -> bool { self.excess() > 0 }

    pub fn charged(&self) -> u64 { self.node.charged() }

    pub fn peak(&self) -> u64 { self.node.peak() }

    /// The bytes admissible before hitting this account's own limit, any ancestor's limit, or an active ceiling.
    pub fn remaining(&self) -> u64 {
        let room = self.node.remaining();
        self.ceiling.map_or(room, |ceiling| room.min(ceiling.saturating_sub(self.charged())))
    }

    /// Whether two handles refer to the same underlying account node.
    pub fn same(&self, other: &Self) -> bool { Arc::ptr_eq(&self.node, &other.node) }

    /// Admits `bytes` and returns an RAII [`Hold`] that releases them exactly once when dropped.
    /// Refuses with nothing charged if the limit, an ancestor limit, or an active ceiling is exceeded.
    pub fn hold(&self, bytes: u64) -> Result<Hold> {
        if bytes == 0 {
            return Ok(self.empty_hold());
        }
        self.node.admit_under(bytes, self.ceiling)?;
        Ok(Hold { node: Arc::clone(&self.node), bytes })
    }

    /// A zero-byte [`Hold`] attached to this account, ready for incremental [`Hold::grow`] or [`Hold::absorb`].
    pub fn empty_hold(&self) -> Hold {
        Hold { node: Arc::clone(&self.node), bytes: 0 }
    }

    /// An owned RAII [`Admission`] scoped to this account.
    ///
    /// Every byte admitted through the returned [`HoldAdmission`] is tracked by an owned [`Hold`] and released
    /// exactly once on drop, error, refusal, retry or async cancellation.
    /// Releasing through [`Admission::release`] never credits sibling holds on the same account or its parent.
    pub fn scoped_admission(&self) -> HoldAdmission {
        HoldAdmission { hold: self.empty_hold(), ceiling: None }
    }
}

impl Default for Account {
    fn default() -> Self { Self::new(OPERATOR_STATE_BYTES) }
}

impl Admission for Account {
    fn admit(&mut self, bytes: u64) -> Result<()> { self.node.admit(bytes) }

    fn charged(&self) -> u64 { self.node.charged() }

    fn release(&mut self, bytes: u64) { self.node.release(bytes); }

    fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }

    fn headroom(&self) -> Option<u64> { Some(self.remaining()) }
}

/// An owned RAII byte lease against an [`Account`].
///
/// Releases its charged bytes exactly once when dropped, whether on normal completion, early `?`,
/// retry or async cancellation.
#[must_use = "A Hold releases its charged bytes when dropped"]
#[derive(Debug)]
pub struct Hold {
    node: Arc<AccountNode>,
    bytes: u64,
}

impl Hold {
    /// Bytes currently held by this lease.
    pub fn bytes(&self) -> u64 { self.bytes }

    /// Bytes still admissible against this lease's account and every ancestor limit.
    pub fn remaining(&self) -> u64 { self.node.remaining() }

    /// Charges `more` bytes to this lease, leaving it unchanged on refusal.
    pub fn grow(&mut self, more: u64) -> Result<()> {
        self.grow_under(more, None)
    }

    /// Charges `more` bytes to this lease subject to an optional ceiling on `self.bytes()`.
    /// Leaves the lease and its account hierarchy unchanged on refusal.
    pub fn grow_under(&mut self, more: u64, ceiling: Option<u64>) -> Result<()> {
        if more == 0 {
            return Ok(());
        }
        let next = self.bytes.checked_add(more).ok_or_else(exhausted)?;
        if ceiling.is_some_and(|ceiling| next > ceiling) {
            return Err(crate::optimizer::over_allowance());
        }
        self.node.admit(more)?;
        self.bytes = next;
        Ok(())
    }

    /// Returns up to `less` bytes immediately, never releasing more than this lease holds.
    pub fn shrink(&mut self, less: u64) {
        let released = less.min(self.bytes);
        if released > 0 {
            self.bytes -= released;
            self.node.release(released);
        }
    }

    /// Adjusts a speculative pre-decode or pre-lowering lease to `actual` bytes.
    /// Excess is returned immediately; growth fails atomically without mutating the lease.
    pub fn set(&mut self, actual: u64) -> Result<()> {
        if actual <= self.bytes {
            self.shrink(self.bytes - actual);
            Ok(())
        } else {
            self.grow(actual - self.bytes)
        }
    }

    /// Moves all held bytes into a fresh [`Hold`], leaving `self` empty so dropping `self` releases nothing.
    pub fn take(&mut self) -> Self {
        Self { node: Arc::clone(&self.node), bytes: std::mem::take(&mut self.bytes) }
    }

    /// Transfers up to `bytes` into a fresh [`Hold`] with no double-counting and no uncharged gap.
    pub fn split(&mut self, bytes: u64) -> Self {
        let moved = bytes.min(self.bytes);
        self.bytes -= moved;
        Self { node: Arc::clone(&self.node), bytes: moved }
    }

    /// Merges `other` (from the same [`Account`]) into `self` without releasing or re-charging.
    pub fn absorb(&mut self, mut other: Self) {
        assert!(Arc::ptr_eq(&self.node, &other.node), "Hold::absorb requires holds from the same Account");
        let moved = std::mem::take(&mut other.bytes);
        self.bytes = self.bytes.checked_add(moved).expect("Combined holds fit their Account");
    }

    /// Checked merge of `other` (from the same [`Account`]) into `self` without releasing or re-charging. Bijection's
    /// kernel merges the hold of each page into its read's with it.
    pub fn try_absorb(&mut self, mut other: Self) -> Result<()> {
        if !Arc::ptr_eq(&self.node, &other.node) {
            return Err(exhausted());
        }
        let next = checked_add_bytes(self.bytes, other.bytes)?;
        other.bytes = 0;
        self.bytes = next;
        Ok(())
    }

    /// Atomically transfers this hold's bytes onto `target` with zero uncharged gap and zero
    /// peak double-charging on shared ancestors.
    ///
    /// * Same account node: moves bytes directly without locking.
    /// * Shared ancestor (child <-> parent or siblings): charges `target` up to the lowest common
    ///   ancestor, then releases `self` up to that ancestor.
    /// * Disjoint accounts: charges `target`, then releases `self`.
    ///
    /// On refusal, `self` remains completely unchanged.
    pub fn transfer_to(&mut self, target: &Account) -> Result<Hold> {
        if self.bytes == 0 {
            return Ok(target.empty_hold());
        }
        if Arc::ptr_eq(&self.node, &target.node) {
            return Ok(self.take());
        }
        let bytes = self.bytes;
        let lca = self.node.lowest_common_ancestor(&target.node);
        target.node.admit_up_to(bytes, target.ceiling, lca)?;
        self.bytes = 0;
        self.node.release_up_to(bytes, lca);
        Ok(Hold { node: Arc::clone(&target.node), bytes })
    }

    /// Pair this active [`Hold`] directly with a retained value without releasing or re-charging.
    pub fn into_retained<T>(self, value: T) -> RetainedEntry<T> {
        RetainedEntry::from_hold(value, self)
    }

    /// Releases this lease explicitly.
    pub fn release(self) { drop(self); }

    /// Converts this lease into a scoped RAII [`HoldAdmission`] with zero gap and zero re-charging.
    pub fn into_admission(self) -> HoldAdmission {
        HoldAdmission { hold: self, ceiling: None }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let bytes = std::mem::take(&mut self.bytes);
        if bytes > 0 {
            self.node.release(bytes);
        }
    }
}

/// An owned RAII [`Admission`] backed by one [`Hold`].
///
/// Operators that take `&mut impl Admission` (such as [`crate::query::equijoin::JoinReduction`],
/// [`crate::series_buckets::BucketFold`] and [`crate::series_frames::FrameWalk`]) can charge and release through
/// `HoldAdmission` without manual teardown.
/// Dropping the guard on early `?`, refusal, retry or async cancellation releases every remaining byte it admitted
/// exactly once without affecting sibling holds on the same [`Account`].
#[must_use = "A HoldAdmission releases its charged bytes when dropped"]
#[derive(Debug)]
pub struct HoldAdmission {
    hold: Hold,
    ceiling: Option<u64>,
}

impl HoldAdmission {
    /// Borrows the underlying [`Hold`].
    pub fn hold(&self) -> &Hold { &self.hold }

    /// Mutably borrows the underlying [`Hold`] for direct resize, split or absorb transitions.
    pub fn hold_mut(&mut self) -> &mut Hold { &mut self.hold }

    /// Extracts the underlying [`Hold`] with zero release and zero uncharged gap.
    pub fn into_hold(self) -> Hold { self.hold }

    /// Bytes still admissible before hitting this guard's account limits, any ancestor limit, or an active ceiling.
    pub fn remaining(&self) -> u64 {
        let room = self.hold.remaining();
        self.ceiling.map_or(room, |ceiling| room.min(ceiling.saturating_sub(self.hold.bytes())))
    }
}

impl Admission for HoldAdmission {
    fn admit(&mut self, bytes: u64) -> Result<()> {
        self.hold.grow_under(bytes, self.ceiling)
    }

    fn charged(&self) -> u64 {
        self.hold.bytes()
    }

    fn release(&mut self, bytes: u64) {
        self.hold.shrink(bytes);
    }

    fn ceiling(&mut self) -> &mut Option<u64> {
        &mut self.ceiling
    }

    fn headroom(&self) -> Option<u64> {
        Some(self.remaining())
    }
}

/// Bounded standing-state budget for state that outlives one request (resumable continuation pages,
/// incremental delta views). Owned by the host, session or database, never by a single request future.
#[derive(Clone, Debug)]
pub struct RetainedBudget {
    account: Account,
}

impl RetainedBudget {
    pub fn new(limit: u64) -> Self { Self { account: Account::new(limit) } }

    /// A standing budget nested under a wider parent [`Account`].
    pub fn child(parent: &Account, limit: u64) -> Self { Self { account: parent.child(limit) } }

    pub fn account(&self) -> &Account { &self.account }

    pub fn limit(&self) -> u64 { self.account.limit() }

    /// Update this standing budget's byte ceiling in place; callers evict until [`Self::excess`] is 0.
    pub fn set_limit(&self, limit: u64) { self.account.set_limit(limit); }

    /// Maximum bytes by which this standing budget or any ancestor exceeds its limit.
    pub fn excess(&self) -> u64 { self.account.excess() }

    /// True iff this standing budget or any ancestor is currently over its limit.
    pub fn over_limit(&self) -> bool { self.account.over_limit() }

    pub fn charged(&self) -> u64 { self.account.charged() }

    pub fn peak(&self) -> u64 { self.account.peak() }

    pub fn remaining(&self) -> u64 { self.account.remaining() }

    /// Charges `bytes` before wrapping `value` in a [`RetainedEntry`] that releases its charge
    /// exactly once when consumed, evicted, invalidated or dropped.
    pub fn admit<T>(&self, value: T, bytes: u64) -> Result<RetainedEntry<T>> {
        let hold = self.account.hold(bytes)?;
        Ok(RetainedEntry { value, hold })
    }

    /// Adopts an existing pre-allocation [`Hold`] (transferring it atomically onto this standing
    /// budget with zero gap and zero shared-ancestor double-charging) into a [`RetainedEntry`].
    pub fn admit_with_hold<T>(&self, value: T, mut hold: Hold) -> Result<RetainedEntry<T>> {
        let transferred = hold.transfer_to(&self.account)?;
        Ok(RetainedEntry { value, hold: transferred })
    }

    /// Acquires a bare [`Hold`] against this standing budget before allocating the retained value.
    pub fn hold(&self, bytes: u64) -> Result<Hold> { self.account.hold(bytes) }
}

/// One retained state object paired with its RAII [`Hold`].
///
/// Dropping the entry — whether by consumption, TTL expiry, LRU eviction, erasure invalidation or
/// shutdown — returns its charged bytes exactly once.
#[derive(Debug)]
pub struct RetainedEntry<T> {
    value: T,
    hold: Hold,
}

impl<T> RetainedEntry<T> {
    pub fn from_hold(value: T, hold: Hold) -> Self { Self { value, hold } }

    pub fn get(&self) -> &T { &self.value }

    pub fn get_mut(&mut self) -> &mut T { &mut self.value }

    pub fn bytes(&self) -> u64 { self.hold.bytes() }

    /// Adjusts the entry's charge when its retained memory grows or shrinks.
    pub fn resize(&mut self, actual: u64) -> Result<()> { self.hold.set(actual) }

    /// Consumes the entry, returning both its value and its active [`Hold`] with no uncharged gap.
    pub fn into_inner(self) -> (T, Hold) { (self.value, self.hold) }
}

/// An upper bound on the bytes one `BTreeMap` entry occupies beyond its heap payload. Every node but the root is at
/// least 5/11 full, which costs under 2.7 slots an entry with the interior nodes and their edges included.
pub const fn entry_bytes<K, V>() -> usize { 3 * size_of::<(K, V)>() }

/// The bytes a lowered row holds: its entries, field names and values.
pub fn fields_bytes(fields: &BTreeMap<String, Value>) -> usize {
    fields.iter().fold(0, |bytes, (name, value)| bytes.saturating_add(field_bytes(name, value)))
}

/// The bytes one named field holds in a row.
pub fn field_bytes(name: &str, value: &Value) -> usize {
    entry_bytes::<String, Value>().saturating_add(name.len()).saturating_add(value.heap_bytes())
}

/// Checked addition of byte counts, refusing [`BusyKind::ResourceExhausted`] on overflow.
pub fn checked_add_bytes(a: u64, b: u64) -> Result<u64> {
    a.checked_add(b).ok_or_else(exhausted)
}

/// Checked multiplication of a byte count by a factor, refusing [`BusyKind::ResourceExhausted`] on overflow.
pub fn checked_mul_bytes(bytes: u64, count: u64) -> Result<u64> {
    bytes.checked_mul(count).ok_or_else(exhausted)
}

/// Checked sum of byte counts, refusing [`BusyKind::ResourceExhausted`] on overflow.
pub fn checked_sum_bytes(iter: impl IntoIterator<Item = u64>) -> Result<u64> {
    iter.into_iter().try_fold(0u64, checked_add_bytes)
}

/// Checked bytes one named field holds in a row, refusing on overflow.
pub fn checked_field_bytes(name: &str, value: &Value) -> Result<u64> {
    let base = u64::try_from(entry_bytes::<String, Value>()).map_err(|_| exhausted())?;
    let name_len = u64::try_from(name.len()).map_err(|_| exhausted())?;
    let heap = u64::try_from(value.heap_bytes()).map_err(|_| exhausted())?;
    checked_add_bytes(checked_add_bytes(base, name_len)?, heap)
}

/// Checked bytes a lowered row holds across all fields, refusing on overflow.
pub fn checked_fields_bytes(fields: &BTreeMap<String, Value>) -> Result<u64> {
    fields.iter().try_fold(0u64, |acc, (name, value)| {
        checked_add_bytes(acc, checked_field_bytes(name, value)?)
    })
}

/// Runs `step` with `bytes` of scratch charged and returns them when it ends, refused or not. Whatever else the step
/// charged stays charged.
pub fn with_scratch<B: Admission, T>(budget: &mut B, bytes: usize, step: impl FnOnce(&mut B) -> Result<T>) -> Result<T> {
    let bytes = u64::try_from(bytes).map_err(|_| exhausted())?;
    budget.charge(bytes)?;
    let answer = step(budget);
    budget.release(bytes);
    answer
}

#[cfg(test)]
mod tests {
    use super::{Account, RetainedBudget, Workspace, with_scratch};
    use crate::read::Admission;
    use rtdb_value::error::{BusyKind, Kind};

    #[test]
    fn a_refused_charge_holds_nothing_and_the_exact_limit_is_admitted() {
        let mut state = Workspace::new(1024);
        assert_eq!((state.limit(), state.remaining(), state.headroom()), (1024, 1024, Some(1024)));
        state.charge(1024).unwrap();
        assert_eq!((state.remaining(), state.headroom()), (0, Some(0)));
        let refused = state.charge(1).unwrap_err();
        assert!(refused.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        assert_eq!((state.charged(), state.peak()), (1024, 1024));
        assert!(state.charge(u64::MAX).is_err());
        state.release(1024);
        assert_eq!((state.charged(), state.peak(), state.remaining()), (0, 1024, 1024));
    }

    #[test]
    fn scratch_counts_toward_the_peak_and_is_returned_on_refusal() {
        let mut state = Workspace::new(100);
        state.charge(40).unwrap();
        let refused = with_scratch(&mut state, 50, |state| state.charge(11));
        assert!(refused.is_err());
        assert_eq!((state.charged(), state.peak()), (40, 90));
        with_scratch(&mut state, 50, |state| state.charge(10)).unwrap();
        assert_eq!((state.charged(), state.peak()), (50, 100));
    }

    #[test]
    fn hold_releases_exactly_once_across_speculative_set_split_absorb_and_drop() {
        let account = Account::new(100);
        let mut speculative = account.hold(80).unwrap();
        assert_eq!((account.charged(), account.peak(), account.remaining()), (80, 80, 20));
        // Settling a pre-decode bound down returns excess immediately.
        speculative.set(30).unwrap();
        assert_eq!((speculative.bytes(), account.charged(), account.peak()), (30, 30, 80));
        // Growing past the limit refuses without mutating the lease.
        assert!(speculative.set(101).is_err());
        assert_eq!((speculative.bytes(), account.charged()), (30, 30));
        // Split and absorb transfer bytes with zero gap and zero double-release.
        let mut part = speculative.split(12);
        assert_eq!((speculative.bytes(), part.bytes(), account.charged()), (18, 12, 30));
        let taken = part.take();
        assert_eq!((part.bytes(), taken.bytes(), account.charged()), (0, 12, 30));
        drop(part);
        assert_eq!(account.charged(), 30);
        speculative.absorb(taken);
        assert_eq!((speculative.bytes(), account.charged()), (30, 30));
        // Shrinking past the held amount clamps at zero.
        speculative.shrink(999);
        assert_eq!((speculative.bytes(), account.charged()), (0, 0));
        speculative.release();
        assert_eq!(account.charged(), 0);
    }

    #[test]
    fn hierarchical_child_accounts_compose_under_one_parent_ceiling() {
        let parent = Account::new(100);
        let left = parent.child(80);
        let right = parent.child(80);
        let hold_left = left.hold(60).unwrap();
        assert_eq!((left.charged(), parent.charged(), right.remaining()), (60, 60, 40));
        // Right has local room (50 <= 80) but exceeds parent (60 + 50 > 100): rolls back atomically.
        assert!(right.hold(50).is_err());
        assert_eq!((right.charged(), right.peak(), parent.charged()), (0, 0, 60));
        let hold_right = right.hold(40).unwrap();
        assert_eq!((parent.charged(), parent.peak(), left.remaining(), right.remaining()), (100, 100, 0, 0));
        drop(hold_left);
        assert_eq!((left.charged(), right.charged(), parent.charged()), (0, 40, 40));
        // Over-releasing a child via Admission::release never credits sibling charges in parent.
        let mut raw_left = left.clone();
        raw_left.release(500);
        assert_eq!((left.charged(), right.charged(), parent.charged()), (0, 40, 40));
        drop(hold_right);
        assert_eq!(parent.charged(), 0);
    }

    #[test]
    fn retained_budget_releases_entries_once_on_eviction_or_transfer() {
        let parent = Account::new(200);
        let retained = RetainedBudget::child(&parent, 120);
        let mut entry = retained.admit(vec![1u8, 2, 3], 70).unwrap();
        assert_eq!((retained.charged(), parent.charged(), entry.bytes()), (70, 70, 70));
        entry.resize(90).unwrap();
        assert_eq!((retained.charged(), retained.peak(), parent.charged()), (90, 90, 90));
        assert!(retained.admit("too-wide", 31).is_err());
        let (value, hold) = entry.into_inner();
        assert_eq!((value.len(), retained.charged(), parent.charged()), (3, 90, 90));
        drop(hold);
        assert_eq!((retained.charged(), parent.charged()), (0, 0));
    }

    #[test]
    fn hold_admission_releases_on_drop_respects_ceiling_and_isolates_siblings() {
        let parent = Account::new(100);
        let sibling = parent.hold(30).unwrap();
        {
            let mut scoped = parent.scoped_admission();
            assert_eq!((scoped.charged(), scoped.remaining(), scoped.headroom()), (0, 70, Some(70)));
            scoped.charge(25).unwrap();
            assert_eq!((scoped.charged(), parent.charged(), parent.peak()), (25, 55, 55));

            // Speculative ceiling refuses with over_allowance() without mutating held bytes.
            *scoped.ceiling() = Some(35);
            assert_eq!(scoped.headroom(), Some(10));
            let err = scoped.charge(11).unwrap_err();
            assert_eq!(err.code, crate::optimizer::SPECULATION_ALLOWANCE);
            assert_eq!((scoped.charged(), parent.charged()), (25, 55));
            scoped.charge(10).unwrap();
            assert_eq!((scoped.charged(), parent.charged(), parent.peak()), (35, 65, 65));
            *scoped.ceiling() = None;

            // Scratch counts toward peak and is returned on refusal.
            let scratch_err = with_scratch(&mut scoped, 30, |b| b.charge(6));
            assert!(scratch_err.is_err());
            assert_eq!((scoped.charged(), parent.charged(), parent.peak()), (35, 65, 95));

            // Over-release through Admission::release clamps to scoped bytes and never credits sibling.
            scoped.release(500);
            assert_eq!((scoped.charged(), parent.charged(), sibling.bytes()), (0, 30, 30));

            // Remaining charge releases automatically when scoped drops (error / cancel path).
            scoped.charge(40).unwrap();
            assert_eq!((scoped.charged(), parent.charged()), (40, 70));
        }
        assert_eq!((parent.charged(), sibling.bytes()), (30, 30));

        // into_hold transfers ownership with zero uncharged gap.
        let mut scoped = parent.scoped_admission();
        scoped.charge(20).unwrap();
        let transferred = scoped.into_hold();
        assert_eq!((transferred.bytes(), parent.charged()), (20, 50));
        let mut resumed = transferred.into_admission();
        resumed.charge(10).unwrap();
        assert_eq!((resumed.charged(), parent.charged()), (30, 60));
        drop(resumed);
        drop(sibling);
        assert_eq!(parent.charged(), 0);
    }

    #[test]
    fn hold_transfer_moves_across_shared_ancestors_without_peak_double_charging() {
        let parent = Account::new(100);
        let seed = parent.child(100);
        let retained = RetainedBudget::child(&parent, 100);
        let mut seed_hold = seed.hold(80).unwrap();
        assert_eq!((seed.charged(), parent.charged(), parent.peak()), (80, 80, 80));

        // Transferring 80 bytes from seed -> retained under a 100-byte parent MUST succeed
        // without double-charging `parent` to 160 (which would falsely refuse).
        let entry = retained.admit_with_hold("live-view", seed_hold.take()).unwrap();
        assert_eq!((seed.charged(), retained.charged(), parent.charged(), parent.peak()), (0, 80, 80, 80));

        // Refused transfer to a tighter sibling leaves the source hold completely intact.
        let tight = parent.child(40);
        let (_, mut live_hold) = entry.into_inner();
        assert!(live_hold.transfer_to(&tight).is_err());
        assert_eq!((live_hold.bytes(), retained.charged(), tight.charged(), parent.charged()), (80, 80, 0, 80));

        // Transferring upward to parent releases child without uncharged gap on parent.
        let parent_hold = live_hold.transfer_to(&parent).unwrap();
        assert_eq!((live_hold.bytes(), retained.charged(), parent.charged(), parent.peak()), (0, 0, 80, 80));
        drop(parent_hold);
        assert_eq!(parent.charged(), 0);
    }

    #[test]
    fn quota_shrink_reports_excess_blocks_growth_and_releases_cleanly() {
        let root = Account::new(200);
        let retained = RetainedBudget::child(&root, 200);
        let a = retained.admit("a", 90).unwrap();
        let b = retained.admit("b", 70).unwrap();
        assert_eq!((retained.charged(), retained.excess(), retained.over_limit()), (160, 0, false));

        // Shrink quota below currently held bytes: excess is reported and new growth refuses.
        root.set_limit(100);
        assert_eq!((root.excess(), retained.excess(), retained.over_limit()), (60, 60, true));
        assert!(retained.hold(1).is_err());

        // Evicting `b` drops usage to 90 <= 100, clearing excess and permitting 10 bytes of new growth.
        drop(b);
        assert_eq!((retained.charged(), retained.excess(), retained.over_limit()), (90, 0, false));
        let c = retained.admit("c", 10).unwrap();
        assert_eq!(root.charged(), 100);
        drop(a);
        drop(c);
        assert_eq!(root.charged(), 0);
    }

    #[test]
    fn checked_byte_arithmetic_refuses_overflow_instead_of_saturating() {
        use super::{checked_add_bytes, checked_mul_bytes, checked_sum_bytes};
        assert_eq!(checked_add_bytes(10, 20).unwrap(), 30);
        assert!(checked_add_bytes(u64::MAX, 1).is_err());
        assert_eq!(checked_mul_bytes(1024, 4).unwrap(), 4096);
        assert!(checked_mul_bytes(u64::MAX / 2 + 1, 2).is_err());
        assert!(checked_sum_bytes([u64::MAX - 5, 10]).is_err());
    }
}
