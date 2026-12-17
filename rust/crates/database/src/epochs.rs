//! Lock-free atomic metadata epoch tracking for single-step epoch-predicated reads and submits
//! (Pillar #26.3, aligned with Bijection `BIJ-W4C`).
//!
//! Clients may attach the ASCII gRPC metadata header [`EXPECT_EPOCHS_HEADER`]
//! (`c=<u64>,p=<u64>,e=<u64>,g<bucket>=<u64>`) to `Read` or `Submit` calls. The server checks
//! the expectations against the database's [`EpochTracker`] in one snapshot:
//!
//! - **Hit:** the RPC executes normally and attaches [`OBSERVED_EPOCHS_HEADER`] to response metadata.
//! - **Mismatch:** the RPC refuses immediately with `FAILED_PRECONDITION` carrying the exact
//!   current [`OBSERVED_EPOCHS_HEADER`] so the caller refreshes in 1 RTT with 0 extra catalog/grant RPCs.

use std::{fmt, sync::Arc};

use arc_swap::ArcSwap;
use rtdb_typed::{model::TableName, submit::Mutation};

/// Request gRPC ASCII metadata header carrying expected epochs (`c=<u64>,p=<u64>,e=<u64>,g<bucket>=<u64>`).
pub const EXPECT_EPOCHS_HEADER: &str = "x-rtdb-expect-epochs";

/// Response/trailer gRPC ASCII metadata header carrying observed epochs (`c=<u64>,p=<u64>,e=<u64>[,g<bucket>=<u64>...]`).
pub const OBSERVED_EPOCHS_HEADER: &str = "x-rtdb-observed-epochs";

/// Number of sharded grant epoch buckets.
pub const GRANT_BUCKETS: usize = 64;

const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Computes the 64-sharded grant bucket index for `key` using 64-bit FNV-1a `% 64`.
#[inline]
pub fn grant_bucket(key: &[u8]) -> usize {
    let mut hash = FNV1A_OFFSET_BASIS;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV1A_PRIME);
    }
    (hash % (GRANT_BUCKETS as u64)) as usize
}

/// Lock-free atomic epoch counters for one database attachment.
///
/// Tracks `catalog`, `program`, `erasure`, and 64-sharded `grants[64]` epochs.
pub struct EpochTracker {
    current: ArcSwap<EpochSnapshot>,
}

#[derive(Clone, Copy)]
struct EpochSnapshot {
    catalog: u64,
    program: u64,
    erasure: u64,
    grants: [u64; GRANT_BUCKETS],
}

impl Default for EpochTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EpochTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let current = self.current.load();
        f.debug_struct("EpochTracker")
            .field("catalog", &current.catalog)
            .field("program", &current.program)
            .field("erasure", &current.erasure)
            .finish()
    }
}

impl EpochTracker {
    pub fn new() -> Self {
        Self {
            current: ArcSwap::from_pointee(EpochSnapshot {
                catalog: 0,
                program: 0,
                erasure: 0,
                grants: [0; GRANT_BUCKETS],
            }),
        }
    }

    /// The edit may be retried if another writer publishes first.
    fn update(&self, mut edit: impl FnMut(&mut EpochSnapshot)) {
        self.current.rcu(|previous| {
            let mut next = **previous;
            edit(&mut next);
            Arc::new(next)
        });
    }

    #[inline]
    pub fn catalog(&self) -> u64 {
        self.current.load().catalog
    }

    #[inline]
    pub fn program(&self) -> u64 {
        self.current.load().program
    }

    #[inline]
    pub fn erasure(&self) -> u64 {
        self.current.load().erasure
    }

    #[inline]
    pub fn grant_at(&self, bucket: usize) -> u64 {
        self.current.load().grants[bucket % GRANT_BUCKETS]
    }

    #[inline]
    pub fn grant_for_key(&self, key: &[u8]) -> u64 {
        self.grant_at(grant_bucket(key))
    }

    fn bump(&self, counter: impl Fn(&mut EpochSnapshot) -> &mut u64) -> u64 {
        let mut published = 0;
        self.update(|next| {
            let value = counter(next);
            *value = value.wrapping_add(1);
            published = *value;
        });
        published
    }

    pub fn bump_catalog(&self) -> u64 {
        self.bump(|next| &mut next.catalog)
    }

    pub fn bump_program(&self) -> u64 {
        self.bump(|next| &mut next.program)
    }

    pub fn bump_erasure(&self) -> u64 {
        self.bump(|next| &mut next.erasure)
    }

    pub fn bump_grant_bucket(&self, bucket: usize) -> u64 {
        self.bump(|next| &mut next.grants[bucket % GRANT_BUCKETS])
    }

    pub fn bump_grant_key(&self, key: &[u8]) -> u64 {
        self.bump_grant_bucket(grant_bucket(key))
    }

    pub fn bump_all_grants(&self) {
        EpochBumpPlan { grant_mask: u64::MAX, ..Default::default() }.apply(self);
    }

    /// Snapshots `catalog`, `program`, `erasure`, and the requested `grant_buckets` (sorted, deduplicated).
    pub fn observe(&self, grant_buckets: &[usize]) -> ObservedEpochs {
        let current = self.current.load();
        let catalog = current.catalog;
        let program = current.program;
        let erasure = current.erasure;
        let mut grants = Vec::with_capacity(grant_buckets.len());
        for &bucket in grant_buckets {
            let b = bucket % GRANT_BUCKETS;
            if !grants.iter().any(|(existing, _)| *existing == b) {
                grants.push((b, current.grants[b]));
            }
        }
        grants.sort_unstable_by_key(|(b, _)| *b);
        ObservedEpochs {
            catalog,
            program,
            erasure,
            grants,
        }
    }

    /// Atomically checks `expected` against one snapshot of the counters.
    ///
    /// Returns `Ok(observed)` when every specified expectation matches, or `Err(observed)`
    /// carrying the current epochs when any expectation is stale.
    pub fn check(&self, expected: &ExpectedEpochs) -> Result<ObservedEpochs, ObservedEpochs> {
        let current = self.current.load();
        let catalog = current.catalog;
        let program = current.program;
        let erasure = current.erasure;
        let mut matched = expected.catalog.is_none_or(|v| v == catalog)
            && expected.program.is_none_or(|v| v == program)
            && expected.erasure.is_none_or(|v| v == erasure);

        let mut grants = Vec::with_capacity(expected.grants.len());
        for &(bucket, want) in &expected.grants {
            let actual = current.grants[bucket % GRANT_BUCKETS];
            if actual != want {
                matched = false;
            }
            grants.push((bucket, actual));
        }

        if let Some(bucket) = expected.observe_grant {
            grants.push((bucket, current.grants[bucket % GRANT_BUCKETS]));
        }
        let observed = ObservedEpochs {
            catalog,
            program,
            erasure,
            grants,
        };
        if matched {
            Ok(observed)
        } else {
            Err(observed)
        }
    }

    /// Atomically bumps all epochs affected by a committed slice of typed mutations.
    pub fn record_mutations(&self, ops: &[Mutation]) {
        EpochBumpPlan::from_mutations(ops).apply(self);
    }
}

/// Pre-computed, compact bump plan extracted from a branch's mutations before committing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EpochBumpPlan {
    pub catalog: bool,
    pub program: bool,
    pub erasure: bool,
    /// Bitmask of grant buckets (`0..64`) touched by this branch (`u64::MAX` for all buckets).
    pub grant_mask: u64,
}

impl EpochBumpPlan {
    /// Inspects `ops` and summarizes which metadata epoch counters should be bumped if committed.
    pub fn from_mutations(ops: &[Mutation]) -> Self {
        let mut plan = Self::default();
        for op in ops {
            match op {
                Mutation::Define(_)
                | Mutation::DefineGoverned { .. }
                | Mutation::DefineWithCoverage { .. }
                | Mutation::PrepareIndex { .. } => {
                    plan.catalog = true;
                }
                Mutation::DropTable { table, .. } => {
                    plan.catalog = true;
                    plan.record_table(table, None);
                }
                Mutation::Erase(_) => {
                    plan.erasure = true;
                }
                Mutation::Put { table, row } | Mutation::PutBound { table, row, .. } => {
                    plan.record_table(table, Some(row.place.as_slice()));
                }
                Mutation::Delete { table, place, .. } | Mutation::Retract { table, place, .. } => {
                    plan.record_table(table, Some(place.as_slice()));
                }
                Mutation::Add(add) => {
                    plan.record_table(&add.table, Some(add.place.as_slice()));
                }
                _ => {}
            }
        }
        plan
    }

    fn record_table(&mut self, table: &TableName, place: Option<&[u8]>) {
        if table.schema != "sys" {
            return;
        }
        let name = table.name.as_str();
        if name == "catalog" || name.starts_with("catalog_") || name.starts_with("catalog.") {
            self.catalog = true;
        } else if name.starts_with("program") {
            self.program = true;
        } else if name.starts_with("erasure") {
            self.erasure = true;
        } else if name.starts_with("grants") {
            match place {
                Some(place) if !place.is_empty() => {
                    self.grant_mask |= 1u64 << grant_bucket(place);
                }
                _ => {
                    self.grant_mask = u64::MAX;
                }
            }
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        !self.catalog && !self.program && !self.erasure && self.grant_mask == 0
    }

    /// Applies the bump plan to `tracker` atomically.
    pub fn apply(&self, tracker: &EpochTracker) {
        if self.is_empty() {
            return;
        }
        tracker.update(|next| {
            next.catalog = next.catalog.wrapping_add(u64::from(self.catalog));
            next.program = next.program.wrapping_add(u64::from(self.program));
            next.erasure = next.erasure.wrapping_add(u64::from(self.erasure));
            let mut mask = self.grant_mask;
            while mask != 0 {
                let slot = &mut next.grants[mask.trailing_zeros() as usize];
                *slot = slot.wrapping_add(1);
                mask &= mask - 1;
            }
        });
    }
}

/// Parsed client expectations from `x-rtdb-expect-epochs`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExpectedEpochs {
    pub catalog: Option<u64>,
    pub program: Option<u64>,
    pub erasure: Option<u64>,
    /// Sorted by bucket index (`0..64`), unique buckets.
    pub grants: Vec<(usize, u64)>,
    /// Read one grant counter without comparing it (exclusive with grant expectations).
    pub observe_grant: Option<usize>,
}

impl ExpectedEpochs {
    /// Parses a compact ASCII header value such as `c=3,p=1,e=0,g17=4`.
    pub fn parse(header: &str) -> Result<Self, &'static str> {
        let mut parsed = Self::default();
        let mut any = false;
        for part in header.split(',') {
            let part = part.trim();
            if part.is_empty() {
                return Err("empty entry in x-rtdb-expect-epochs");
            }
            let (key, raw_val) = part
                .split_once('=')
                .ok_or("x-rtdb-expect-epochs entry must be key=value")?;
            let key = key.trim();
            let value: u64 = raw_val
                .trim()
                .parse()
                .map_err(|_| "x-rtdb-expect-epochs value must be a u64")?;
            any = true;
            match key {
                "c" => {
                    if parsed.catalog.replace(value).is_some() {
                        return Err("duplicate catalog epoch expectation");
                    }
                }
                "p" => {
                    if parsed.program.replace(value).is_some() {
                        return Err("duplicate program epoch expectation");
                    }
                }
                "e" => {
                    if parsed.erasure.replace(value).is_some() {
                        return Err("duplicate erasure epoch expectation");
                    }
                }
                "gb" => {
                    if value >= GRANT_BUCKETS as u64 || parsed.observe_grant.replace(value as usize).is_some() {
                        return Err("invalid or duplicate grant observation bucket");
                    }
                }
                key if key.starts_with('g') => {
                    let bucket: usize = key[1..]
                        .parse()
                        .map_err(|_| "invalid grant bucket in x-rtdb-expect-epochs")?;
                    if bucket >= GRANT_BUCKETS {
                        return Err("grant bucket out of range (must be 0..64)");
                    }
                    if parsed.grants.iter().any(|(b, _)| *b == bucket) {
                        return Err("duplicate grant bucket expectation");
                    }
                    parsed.grants.push((bucket, value));
                }
                _ => return Err("unknown key in x-rtdb-expect-epochs"),
            }
        }
        if !any {
            return Err("empty x-rtdb-expect-epochs header");
        }
        if parsed.observe_grant.is_some() && !parsed.grants.is_empty() {
            return Err("a grant observation cannot accompany a grant expectation");
        }
        parsed.grants.sort_unstable_by_key(|(b, _)| *b);
        Ok(parsed)
    }

    /// Formats the expectation back into canonical compact wire form.
    pub fn to_header_value(&self) -> String {
        let mut parts = Vec::with_capacity(3 + self.grants.len());
        if let Some(c) = self.catalog {
            parts.push(format!("c={c}"));
        }
        if let Some(p) = self.program {
            parts.push(format!("p={p}"));
        }
        if let Some(e) = self.erasure {
            parts.push(format!("e={e}"));
        }
        for &(b, v) in &self.grants {
            parts.push(format!("g{b}={v}"));
        }
        if let Some(bucket) = self.observe_grant {
            parts.push(format!("gb={bucket}"));
        }
        parts.join(",")
    }
}

/// Server-observed epochs returned in `x-rtdb-observed-epochs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedEpochs {
    pub catalog: u64,
    pub program: u64,
    pub erasure: u64,
    /// Sorted by bucket index (`0..64`).
    pub grants: Vec<(usize, u64)>,
}

impl ObservedEpochs {
    /// Formats as `c=<u64>,p=<u64>,e=<u64>` plus `,g<bucket>=<u64>` for each observed grant bucket.
    pub fn to_header_value(&self) -> String {
        use std::fmt::Write as _;
        let mut out = format!("c={},p={},e={}", self.catalog, self.program, self.erasure);
        for &(bucket, epoch) in &self.grants {
            let _ = write!(out, ",g{bucket}={epoch}");
        }
        out
    }

    /// Parses an `x-rtdb-observed-epochs` header value.
    pub fn parse(header: &str) -> Result<Self, &'static str> {
        let expected = ExpectedEpochs::parse(header)?;
        if expected.observe_grant.is_some() {
            return Err("a response must supply the observed grant counter");
        }
        Ok(Self {
            catalog: expected.catalog.ok_or("missing catalog epoch")?,
            program: expected.program.ok_or("missing program epoch")?,
            erasure: expected.erasure.ok_or("missing erasure epoch")?,
            grants: expected.grants,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use rtdb_typed::{
        model::{TableDef, TableName},
        submit::{EraseUnits, Mutation, PutRow},
    };

    use super::*;

    fn put_sys(name: &str, place: &[u8]) -> Mutation {
        Mutation::Put {
            table: TableName::new("sys", name).unwrap(),
            row: PutRow {
                id: b"row-1".to_vec(),
                place: place.to_vec(),
                units: BTreeSet::new(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: BTreeMap::new(),
                bound_debits: Default::default(),
            },
        }
    }

    #[test]
    fn fnv1a_grant_bucket_is_deterministic_and_in_range() {
        let b_alice = grant_bucket(b"principal:alice");
        let b_bob = grant_bucket(b"principal:bob");
        assert!(b_alice < GRANT_BUCKETS);
        assert!(b_bob < GRANT_BUCKETS);
        assert_eq!(b_alice, grant_bucket(b"principal:alice"));
        // Verify exact FNV-1a 64-bit formula against known empty-input offset basis.
        assert_eq!(grant_bucket(b""), (0xcbf2_9ce4_8422_2325u64 % 64) as usize);
    }

    #[test]
    fn expected_and_observed_headers_round_trip_and_reject_malformed() {
        let expected = ExpectedEpochs::parse("c=4,p=2,e=1,g19=7,g3=0").unwrap();
        assert_eq!(expected.catalog, Some(4));
        assert_eq!(expected.program, Some(2));
        assert_eq!(expected.erasure, Some(1));
        assert_eq!(expected.grants, vec![(3, 0), (19, 7)]);
        assert_eq!(expected.to_header_value(), "c=4,p=2,e=1,g3=0,g19=7");

        let observed = ObservedEpochs {
            catalog: 4,
            program: 2,
            erasure: 1,
            grants: vec![(3, 0), (19, 7)],
        };
        let wire = observed.to_header_value();
        assert_eq!(wire, "c=4,p=2,e=1,g3=0,g19=7");
        assert_eq!(ObservedEpochs::parse(&wire).unwrap(), observed);

        for bad in [
            "",
            "c=abc",
            "g64=1",
            "g-1=0",
            "x=1",
            "c=1,c=2",
            "g5=1,g5=2",
            "c=1,",
            "noequals",
        ] {
            assert!(ExpectedEpochs::parse(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn observing_a_grant_bucket_does_not_assert_an_initial_counter() {
        let tracker = EpochTracker::new();
        let request = ExpectedEpochs::parse("gb=17").unwrap();
        assert_eq!(request.to_header_value(), "gb=17");
        assert_eq!(tracker.check(&request).unwrap().grants, vec![(17, 0)]);
        tracker.bump_grant_bucket(17);
        assert_eq!(tracker.check(&request).unwrap().grants, vec![(17, 1)]);
        for invalid in ["gb=64", "gb=3,gb=4", "gb=3,g3=1"] {
            assert!(ExpectedEpochs::parse(invalid).is_err());
        }
        assert!(ObservedEpochs::parse("c=0,p=0,e=0,gb=17").is_err());
    }

    #[test]
    fn individual_bumps_return_the_published_epoch_and_preserve_other_counters() {
        let tracker = EpochTracker::new();
        let key = b"tenant:alpha";
        let bucket = grant_bucket(key);
        assert_eq!(tracker.bump_catalog(), 1);
        assert_eq!(tracker.bump_program(), 1);
        assert_eq!(tracker.bump_erasure(), 1);
        assert_eq!(tracker.bump_grant_key(key), 1);
        tracker.bump_all_grants();
        assert_eq!(tracker.bump_grant_bucket(bucket), 3);
        assert_eq!(tracker.grant_for_key(key), 3);
        for slot in 0..GRANT_BUCKETS {
            assert_eq!(tracker.grant_at(slot), if slot == bucket { 3 } else { 1 });
        }
        let expected = ExpectedEpochs::parse(&format!("c=1,p=1,e=1,g{bucket}=3")).unwrap();
        assert!(tracker.check(&expected).is_ok());
    }

    #[test]
    fn concurrent_plans_publish_whole_epoch_snapshots() {
        let tracker = EpochTracker::new();
        let start = std::sync::Barrier::new(3);
        let plan = EpochBumpPlan {
            catalog: true,
            program: true,
            erasure: true,
            grant_mask: u64::MAX,
        };
        let expected = ExpectedEpochs::parse("c=0,p=0,e=0,g0=0,g63=0").unwrap();
        let coherent = |snapshot: ObservedEpochs| {
            assert_eq!(snapshot.catalog, snapshot.program);
            assert_eq!(snapshot.catalog, snapshot.erasure);
            assert_eq!(snapshot.grants, [(0, snapshot.catalog), (63, snapshot.catalog)]);
        };
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..1024 {
                        plan.apply(&tracker);
                    }
                });
            }
            start.wait();
            for _ in 0..2048 {
                coherent(tracker.observe(&[0, 63]));
                coherent(tracker.check(&expected).unwrap_or_else(|observed| observed));
            }
        });
        assert_eq!(tracker.catalog(), 2048);
        coherent(tracker.observe(&[0, 63]));
    }

    #[test]
    fn tracker_fast_path_hit_and_mismatch_with_grant_bucket_isolation() {
        let tracker = EpochTracker::new();

        // Pick two keys that hash to distinct grant buckets.
        let key_a = b"tenant:alpha";
        let bucket_a = grant_bucket(key_a);
        let key_b = (0u32..1000)
            .map(|n| format!("tenant:beta-{n}").into_bytes())
            .find(|k| grant_bucket(k) != bucket_a)
            .expect("distinct grant bucket");
        let bucket_b = grant_bucket(&key_b);
        assert_ne!(bucket_a, bucket_b);

        // Initial check passes at epoch 0.
        let expect_a = ExpectedEpochs::parse(&format!("c=0,p=0,e=0,g{bucket_a}=0")).unwrap();
        let hit = tracker.check(&expect_a).expect("initial fast-path hit");
        assert_eq!(hit.to_header_value(), format!("c=0,p=0,e=0,g{bucket_a}=0"));

        // Bump grant bucket A via a write to sys.grants_v1.
        tracker.record_mutations(&[put_sys("grants_v1", key_a)]);

        // Bucket A now mismatches and returns exact observed epochs inline.
        let miss_a = tracker.check(&expect_a).unwrap_err();
        assert_eq!(miss_a.to_header_value(), format!("c=0,p=0,e=0,g{bucket_a}=1"));

        // Bucket B is completely unaffected (isolated!).
        let expect_b = ExpectedEpochs::parse(&format!("c=0,p=0,e=0,g{bucket_b}=0")).unwrap();
        let hit_b = tracker.check(&expect_b).expect("bucket B stays unaffected");
        assert_eq!(hit_b.to_header_value(), format!("c=0,p=0,e=0,g{bucket_b}=0"));

        // Bump catalog, program, and erasure independently.
        tracker.record_mutations(&[
            Mutation::Define(TableDef {
                table: TableName::new("app", "orders").unwrap(),
                columns: Vec::new(),
                indexes: Vec::new(),
                valid_time: false,
                expires: false,
                place_by: None,
            }),
            put_sys("program_routes", b"global"),
            Mutation::Erase(EraseUnits {
                units: BTreeSet::from([b"unit-1234".to_vec()]),
                permit: [1; 32],
                hold: None,
            }),
        ]);
        assert_eq!(tracker.catalog(), 1);
        assert_eq!(tracker.program(), 1);
        assert_eq!(tracker.erasure(), 1);
        assert_eq!(tracker.grant_at(bucket_a), 1);
        assert_eq!(tracker.grant_at(bucket_b), 0);

        // Refreshing client's expectation hits again.
        let refreshed = ExpectedEpochs::parse(&format!("c=1,p=1,e=1,g{bucket_a}=1")).unwrap();
        assert!(tracker.check(&refreshed).is_ok());

        // Ordinary user-table puts do not bump any sys metadata epoch.
        tracker.record_mutations(&[Mutation::Put {
            table: TableName::new("app", "orders").unwrap(),
            row: PutRow {
                id: b"o1".to_vec(),
                place: b"p1".to_vec(),
                units: BTreeSet::new(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: BTreeMap::new(),
                bound_debits: Default::default(),
            },
        }]);
        assert_eq!(tracker.catalog(), 1);
        assert_eq!(tracker.program(), 1);
        assert_eq!(tracker.erasure(), 1);
        assert_eq!(tracker.grant_at(bucket_a), 1);
        assert_eq!(tracker.grant_at(bucket_b), 0);
    }
}
