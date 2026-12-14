//! Physical removal of closed units from a database's data and derived files (SHARD-v2 §5.1 K11, X20).
//!
//! An erase by unit closes the unit: every read masks it at once. Its rows are removed from storage by the erase's own reported
//! versions first, and then, independently of whether those reports were complete, by this pass: it finds the live files that
//! truly hold a closed unit by the fingerprint sets they carry, and plans a rewrite of each through the erasure mask.
//!
//! Once per deadline window `W` the pass collects the closed units whose rewrite deadline (`erase_by` less the rewrite bound,
//! less `W`) falls in the next window, then
//!
//! 1. reads each live file's Bloom filter, which the catalog descriptor carries, against them;
//! 2. reads the file's exact set only on a Bloom hit, and drops a hit the exact set does not confirm;
//! 3. treats a file whose Bloom filter hits and whose set is missing, damaged or never written as a hit (fail-safe).
//!
//! A file's verdict is kept for the window it was reached in, so each window reads a file's exact set at most once.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, MutexGuard}};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{ErasurePolicy, LineageErasures};
use rtdb_fold_persisted::catalog::BoundedCatalog;
use rtdb_catalog::{CatalogTrie, UnitSet, read_unit_set, unit_fingerprint};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::SpaceId, error::Result, id::TableRef, object::ObjectName, timestamp::Timestamp, unit_digest::UnitDigest};

/// One live file that holds a closed unit, as the removal pass found it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hit {
    /// The earliest rewrite deadline of the units the file holds: its rewrite is taken up in the order of it.
    pub rewrite_deadline: Timestamp,
    /// The earliest legal deadline of those units: the time by which the file must have been rewritten.
    pub erase_by: Timestamp,
    /// The bytes a rewrite of the file reads.
    pub bytes: u64,
}

/// The live files of a catalog that hold a closed unit, by the name of their data object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnitHits(BTreeMap<ObjectName, Hit>);

impl UnitHits {
    /// No file holds a closed unit.
    pub fn none() -> Self { Self::default() }

    /// The hits `files` name, by the sequence of each file's data object, for a test of the projection.
    #[cfg(test)]
    pub(crate) fn of(files: impl IntoIterator<Item = (u64, Hit)>) -> Self {
        Self(files.into_iter().map(|(seq, hit)| (ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([1; 32]), seq }, hit)).collect())
    }

    pub fn get(&self, file: &ObjectName) -> Option<&Hit> { self.0.get(file) }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn len(&self) -> usize { self.0.len() }

    pub fn iter(&self) -> impl Iterator<Item = (&ObjectName, &Hit)> + '_ { self.0.iter() }

    /// Whether every rewrite the hits owe is projected to finish by its file's legal deadline, were they rewritten earliest
    /// deadline first from `now` at the policy's throughput: the projection the throttle is judged by.
    pub fn finish_within(&self, now: Timestamp, policy: &ErasurePolicy) -> bool {
        let mut order: Vec<&Hit> = self.0.values().collect();
        order.sort_by_key(|hit| (hit.rewrite_deadline, hit.erase_by));
        let mut bytes = 0u128;
        order.iter().all(|hit| {
            bytes += u128::from(hit.bytes);
            let micros = bytes.saturating_mul(1_000_000) / u128::from(policy.rewrite_throughput.max(1));
            let finish = i128::from(now.0).saturating_add(i128::try_from(micros).unwrap_or(i128::MAX));
            finish <= i128::from(hit.erase_by.0)
        })
    }
}

/// What one file's verdict was reached against: the window, and the due units it was judged for.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Verdict {
    window: i64,
    due: [u8; 32],
    hit: Option<(Timestamp, bool)>,
}

/// The removal pass of one storage domain, which keeps each file's verdict for the window it was reached in, per catalog: home's
/// and each shard's own catalog (SHARD-v2 §2) are scanned apart, and a scan of one keeps the verdicts of every other.
pub struct UnitPurge {
    policy: ErasurePolicy,
    verdicts: Mutex<BTreeMap<SpaceId, BTreeMap<ObjectName, Verdict>>>,
}

impl UnitPurge {
    pub fn new(policy: ErasurePolicy) -> Self { Self { policy, verdicts: Mutex::new(BTreeMap::new()) } }

    pub fn policy(&self) -> &ErasurePolicy { &self.policy }

    fn verdicts(&self) -> MutexGuard<'_, BTreeMap<SpaceId, BTreeMap<ObjectName, Verdict>>> {
        self.verdicts.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The index of the window `now` falls in.
    fn window_of(&self, now: Timestamp) -> i64 {
        let window = i64::try_from(self.policy.window.as_micros()).unwrap_or(i64::MAX).max(1);
        now.0.div_euclid(window)
    }

    /// The live files of `catalog` that hold a unit `closed` closed whose rewrite falls in the window `now` starts, with the
    /// order and deadline to rewrite them in. Reads no exact set for a file whose Bloom filter misses every such unit, or whose
    /// verdict this window already holds. With no `now`, every closed unit is due and no verdict is kept: a worker that builds a
    /// job plans it again over the files the writer's window may not have reached yet.
    pub async fn scan(
        &self, catalog: &BoundedCatalog, closed: &LineageErasures, store: &UnitStore, memory: &Arc<MemoryBudget>, now: Option<Timestamp>,
    ) -> Result<UnitHits> {
        let due: Vec<Due> = closed.closed_due()
            .filter(|(_, erase_by)| now.is_none_or(|now| self.policy.collected_in_window(*erase_by, now))).collect();
        if due.is_empty() {
            if now.is_some() { self.verdicts().remove(&catalog.database_id()); }
            return Ok(UnitHits::none());
        }
        self.scan_tables(catalog, catalog.tables(), &due, store, memory, now).await
    }

    /// Replans one table over every closed unit, without a clock or a window verdict.
    pub(crate) async fn scan_table(
        &self, catalog: &BoundedCatalog, table: &TableRef, closed: &LineageErasures, store: &UnitStore, memory: &Arc<MemoryBudget>,
    ) -> Result<UnitHits> {
        let due = closed.closed_due().collect::<Vec<_>>();
        if due.is_empty() { return Ok(UnitHits::none()); }
        self.scan_tables(catalog, std::iter::once(table), &due, store, memory, None).await
    }

    async fn scan_tables<'a>(
        &self, catalog: &BoundedCatalog, tables: impl Iterator<Item = &'a TableRef>, due: &[Due],
        store: &UnitStore, memory: &Arc<MemoryBudget>, now: Option<Timestamp>,
    ) -> Result<UnitHits> {
        let window = now.map(|now| (self.window_of(now), due_key(due)));
        let mut hits = BTreeMap::new();
        let mut live = BTreeSet::new();
        for table in tables {
            let tries = catalog.tries(table).await?;
            for file in tries.files() {
                let name = file.meta.object.name;
                let descriptor = &file.descriptor;
                let held = window.and_then(|(window, key)| {
                    live.insert(name);
                    self.verdicts().get(&catalog.database_id()).and_then(|verdicts| verdicts.get(&name))
                        .filter(|held| held.window == window && held.due == key).cloned()
                });
                let hit = match held {
                    Some(held) => held.hit,
                    None => {
                        descriptor.require_held_unit_evidence(table)?;
                        let hit = file_hit(descriptor, due, store, memory).await?;
                        if let Some((window, key)) = window {
                            self.verdicts().entry(catalog.database_id()).or_default().insert(name, Verdict { window, due: key, hit });
                        }
                        hit
                    }
                };
                if let Some((erase_by, _)) = hit {
                    let bytes = descriptor.data.as_ref().and_then(|data| data.length).unwrap_or(0);
                    hits.insert(name, Hit { rewrite_deadline: self.policy.rewrite_deadline(erase_by), erase_by, bytes });
                }
            }
        }
        if now.is_some() && let Some(verdicts) = self.verdicts().get_mut(&catalog.database_id()) {
            verdicts.retain(|name, _| live.contains(name));
        }
        Ok(UnitHits(hits))
    }
}

/// A commitment to the due units a verdict was reached for.
fn due_key(due: &[([u8; 32], Timestamp)]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new_with_prefix(b"rtdb.unit-purge.due/v1\0");
    for (unit, erase_by) in due {
        digest.update(unit);
        digest.update(erase_by.0.to_be_bytes());
    }
    digest.finalize().into()
}

type Due = ([u8; 32], Timestamp);

/// The `due` units `file`'s Bloom filter does not rule out: all of them for a file that carries no filter.
fn bloom_hits(file: &rtdb_catalog::proto::publication::File, due: &[Due]) -> Result<Vec<Due>> {
    let mut hits = Vec::new();
    for &(unit, erase_by) in due {
        if file.may_contain_units([UnitDigest(unit)])? { hits.push((unit, erase_by)); }
    }
    Ok(hits)
}

/// The verdict on a file the Bloom filter hit `bloom` units of, given its exact `set`: the earliest legal deadline among the
/// units it truly holds, `exact` where the set confirmed them. A file with no set is a candidate for every unit the filter hit.
fn confirmed(bloom: Vec<Due>, set: Option<&UnitSet>) -> Option<(Timestamp, bool)> {
    let earliest = |units: &[Due]| units.iter().map(|(_, erase_by)| *erase_by).min();
    let Some(set) = set else { return earliest(&bloom).map(|erase_by| (erase_by, false)) };
    let exact: Vec<Due> = bloom.into_iter().filter(|(unit, _)| set.contains(unit_fingerprint(unit))).collect();
    earliest(&exact).map(|erase_by| (erase_by, true))
}

/// Whether `file` holds one of the `due` units, and by when the earliest of them must be gone: the Bloom filter first, the exact
/// set only on a hit.
async fn file_hit(
    file: &rtdb_catalog::proto::publication::File, due: &[Due], store: &UnitStore, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Timestamp, bool)>> {
    let bloom = bloom_hits(file, due)?;
    if bloom.is_empty() { return Ok(None); }
    let set = match CatalogTrie::published(file)?.unit_set_object() {
        Some(object) => read_unit_set(store, object, memory).await?,
        None => None,
    };
    Ok(confirmed(bloom, set.as_ref()))
}

/// Whether `file`, a data file with the derived files built over its trie, may hold one of `units` (SHARD-v2 §5.1 K11, R53), by
/// the removal pass's own verdict ([`file_hit`]): its Bloom filter first, its exact set only on a hit, and a file whose filter
/// hits and whose set is missing, damaged or never written may hold them (fail-safe). An erase's purge receipt reads its family
/// window by it.
pub async fn may_hold_units(
    file: &rtdb_catalog::proto::publication::File, units: &[[u8; 32]], store: &UnitStore, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    let due: Vec<Due> = units.iter().map(|unit| (*unit, Timestamp(0))).collect();
    Ok(file_hit(file, &due, store, memory).await?.is_some())
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::erasure::EraseInflight;
    use rtdb_catalog::{SegmentUnits, proto::publication};

    use super::*;

    const DAY: i64 = 86_400_000_000;

    fn policy() -> ErasurePolicy {
        ErasurePolicy::new(EraseInflight::DEFAULT).with_bounds(
            std::time::Duration::from_secs(10 * 86_400), std::time::Duration::from_secs(5 * 86_400), std::time::Duration::from_secs(86_400), 1_000_000,
        ).unwrap()
    }

    fn unit(seed: u8) -> UnitDigest { UnitDigest::of(&[seed]) }

    fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([1; 32]), seq } }

    /// A file whose Bloom filter holds `units`, with no exact set.
    fn bloomed(units: &[u8]) -> publication::File {
        let memory = MemoryBudget::new(1 << 22);
        let mut builder = SegmentUnits::default();
        for &seed in units { builder.observe_unit(unit(seed), &memory).unwrap(); }
        publication::File { unit_filter: Some(builder.finish().unwrap().filter), ..Default::default() }
    }

    #[test]
    fn a_file_with_no_bloom_filter_is_a_candidate_for_every_due_unit() {
        let due = [(unit(1).0, Timestamp(10 * DAY)), (unit(2).0, Timestamp(7 * DAY))];
        let hits = bloom_hits(&publication::File::default(), &due).unwrap();
        assert_eq!(hits, due.to_vec(), "it holds no negative evidence");
        assert_eq!(confirmed(hits, None), Some((Timestamp(7 * DAY), false)), "and with no set it is rewritten");
    }

    #[test]
    fn a_bloom_miss_is_no_hit_and_asks_for_no_set() {
        let due = [(unit(9).0, Timestamp(10 * DAY))];
        assert!(bloom_hits(&bloomed(&[1, 2, 3]), &due).unwrap().is_empty());
    }

    #[test]
    fn a_bloom_hit_on_a_file_with_no_set_is_a_fail_safe_candidate_at_the_earliest_deadline() {
        let due = [(unit(2).0, Timestamp(8 * DAY)), (unit(3).0, Timestamp(6 * DAY))];
        let hits = bloom_hits(&bloomed(&[1, 2, 3]), &due).unwrap();
        assert_eq!(confirmed(hits, None), Some((Timestamp(6 * DAY), false)));
    }

    #[test]
    fn the_exact_set_drops_a_bloom_false_positive_and_keeps_the_units_it_holds() {
        let set = UnitSet::of_units([unit(1), unit(2)]);
        let bloom = vec![(unit(3).0, Timestamp(4 * DAY)), (unit(2).0, Timestamp(9 * DAY))];
        assert_eq!(confirmed(bloom.clone(), Some(&set)), Some((Timestamp(9 * DAY), true)), "only the unit the set holds counts");
        assert_eq!(confirmed(vec![bloom[0]], Some(&set)), None, "a Bloom hit the set does not confirm triggers no rewrite");
    }

    #[test]
    fn rewrites_projected_inside_every_deadline_are_within_and_one_past_its_deadline_is_not() {
        let policy = policy();
        let hit = |deadline, bytes| Hit { rewrite_deadline: Timestamp(deadline), erase_by: Timestamp(deadline + 5 * DAY), bytes };
        let within = UnitHits(BTreeMap::from([(name(1), hit(5 * DAY, 3_000_000))]));
        assert!(within.finish_within(Timestamp(0), &policy), "three seconds of rewriting finish inside ten days");
        let behind = UnitHits(BTreeMap::from([(name(1), hit(5 * DAY, 1_000_000 * 86_400 * 11))]));
        assert!(!behind.finish_within(Timestamp(0), &policy), "eleven days of rewriting cannot finish by day ten");
    }

    #[test]
    fn the_projection_orders_rewrites_by_deadline_so_a_late_deadline_waits_behind_an_early_one() {
        let policy = policy();
        let early = Hit { rewrite_deadline: Timestamp(DAY), erase_by: Timestamp(6 * DAY), bytes: 1_000_000 * 86_400 * 5 };
        let late = Hit { rewrite_deadline: Timestamp(4 * DAY), erase_by: Timestamp(9 * DAY), bytes: 1_000_000 * 86_400 * 5 };
        let hits = UnitHits(BTreeMap::from([(name(1), late), (name(2), early)]));
        assert!(!hits.finish_within(Timestamp(0), &policy), "the early file ends on day five, the late one on day ten, past its day nine");
        assert!(UnitHits(BTreeMap::from([(name(2), early)])).finish_within(Timestamp(0), &policy));
    }
}
