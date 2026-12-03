use ::store::order::prefix_successor;
use rtdb_index::branches::store::{Projection, StoreEntry, StorePage, StoreRead,
    closure_fence::{SCANNED, SCAN_NATIVE_COMPLETION, SCAN_PROGRESS, SCAN_ROUTES}};

use super::{super::*, ADDRESS_CLOSE_ORDINAL_BASE, CLOSE_SOURCE_BYTES, ClosureRoute, QUEUE,
    marker::{ContributionKey, ContributionKind}, presence_fold::Corrections};

mod page;
pub(super) use page::admits_fact_followup;
use page::{SCAN_PAGE_ENTRIES, admits_marker_scan_page, admits_native_completion_observation, admits_partition_native_census, covers_native_contributor, preserves_native_coverage,
    publishes_native_completion, retires_native_dispatch};

const CANONICAL: &[u8] = b"\xffrtdb.store.closure-scan.v3\0";
const LEGACY_CANONICAL: &[u8] = b"\xffrtdb.store.closure-scan.v2\0";
const CUSTODY_OBSERVED: &[u8] = b"\x00\x04hostowned.closure-custody-observed.v2\0\x01";
type OrderedPosition = [u8; 24];

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Cursor {
    original: [u8; 16],
    closure: OrderedPosition,
    after: Option<OrderedPosition>,
    exhausted: bool,
    input_sha256: [u8; 32],
    native: Option<NativeCoverage>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct NativeCoverage {
    contributors: u64,
    transcript_sha256: [u8; 32],
}

impl NativeCoverage {
    fn start(original: [u8; 16], route: ClosureRoute, closure: OrderedPosition, input_sha256: [u8; 32]) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.store/closure-native-prefix/v1\0");
        hash.update(original);
        hash.update(route.queue_source());
        hash.update(closure);
        hash.update(input_sha256);
        Self { contributors: 0, transcript_sha256: hash.finalize().into() }
    }

    fn advance(self, count: usize, page: [u8; 32], retired: [u8; 32]) -> Result<Self> {
        let contributors = self.contributors.checked_add(u64::try_from(count).map_err(|_| invalid())?).ok_or_else(invalid)?;
        let mut hash = Sha256::new();
        hash.update(b"rtdb.store/closure-native-page/v1\0");
        hash.update(self.transcript_sha256);
        hash.update(contributors.to_be_bytes());
        hash.update(page);
        hash.update(retired);
        Ok(Self { contributors, transcript_sha256: hash.finalize().into() })
    }
}

/// A terminal native scan is evidence about the Store's exact inventoried
/// effects. Custody and any external derivatives settle separately.
#[derive(PartialEq, Eq, Serialize, Deserialize)]
struct NativeCompletion {
    published: Basis,
    input_sha256: [u8; 32],
    coverage: NativeCoverage,
}

/// A checked live Original's complete native route roster and installed
/// custody fence for one close. External survivors have separate evidence.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeClosureCoverage {
    pub observed_at: u64,
    pub commitment: [u8; 32],
    pub predecessors: EpochPredecessorRoster,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochPredecessorRoster {
    pub histories: u64,
    pub sha256: [u8; 32],
}

impl EpochPredecessorRoster {
    pub fn empty(original: [u8; 16]) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"bijection.owned.closure-predecessor-roster.v1\0");
        digest.update(original);
        Self { histories: 0, sha256: digest.finalize().into() }
    }

    fn from_fence(value: &[u8], original: [u8; 16]) -> Option<Self> {
        let value: &[u8; 72] = value.try_into().ok()?;
        let histories = u64::from_be_bytes(value[32..40].try_into().ok()?);
        let sha256 = value[40..].try_into().ok()?;
        (value[..32] != [0; 32] && sha256 != [0; 32]
            && ((histories == 0) == (sha256 == Self::empty(original).sha256)))
            .then_some(Self { histories, sha256 })
    }
}

#[derive(Serialize, Deserialize)]
struct ScanOrder {
    predecessor: Basis,
    route: ClosureRoute,
    writer: StoreWriterClaim,
    scanned: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct ScannedPage {
    original: Basis,
    before: Option<OrderedPosition>,
    through: Cursor,
    count: usize,
    digest: [u8; 32],
    retired: [u8; 32],
}

/// A bounded page and its exact tombstones prepared at the acknowledged
/// predecessor. Scans may advance through uncovered effects.
pub(in crate::transact) struct PreparedScan {
    route: ClosureRoute,
    predecessor: BranchCut,
    page: ScannedPage,
    marker_retirements: Vec<Vec<u8>>,
    presence_receipts: BTreeMap<Vec<u8>, Vec<u8>>,
    presence_updates: Vec<(Vec<u8>, Vec<u8>)>,
}

pub(in crate::transact) fn receipt_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb.store/closure-scan/receipt/v2").into()
}

pub(in crate::transact) fn is_scan(request: &CanonicalRequest) -> bool {
    let bytes = request.as_bytes();
    bytes.starts_with(CANONICAL) || bytes.starts_with(LEGACY_CANONICAL)
}

fn page(view: &BranchView<'_>, range: KeyRange, after: Option<Vec<u8>>, limit: usize) -> Result<StorePage> {
    view.store_page(&StoreRead { range, after, limit, projection: Projection::Values, filter: None, reverse: false })
}

fn next_queued_close(view: &BranchView<'_>, prefix: &[u8], after: Option<OrderedPosition>) -> Result<Option<StoreEntry>> {
    let range = KeyRange { start: prefix.to_vec(), end: prefix_successor(prefix) };
    Ok(page(view, range, after.map(|position| [prefix, &position].concat()), 1)?.entries.into_iter().next())
}

pub(in crate::transact) fn next_route(index: &BranchIndex, after: Option<ClosureRoute>) -> Result<Option<ClosureRoute>> {
    let head = index.head();
    let view = index.view(MAIN_BRANCH, At::Exactly(head.basis), Layer::Merged, head.system_time)?;
    let range = KeyRange { start: SCAN_ROUTES.to_vec(), end: prefix_successor(SCAN_ROUTES) };
    let first = page(&view, range.clone(), after.map(|route| route.scan_key(SCAN_ROUTES)), 1)?.entries.into_iter().next();
    let entry = if first.is_none() && after.is_some() {
        page(&view, range, None, 1)?.entries.into_iter().next()
    } else {
        first
    };
    let Some(entry) = entry else { return Ok(None); };
    let bytes = entry.key.strip_prefix(SCAN_ROUTES).ok_or_else(invalid)?;
    let (partition, rest) = bytes.split_at_checked(16).ok_or_else(invalid)?;
    let (world, relation) = rest.split_at_checked(16).ok_or_else(invalid)?;
    let route = ClosureRoute {
        partition: partition.try_into().map_err(|_| invalid())?,
        world: world.try_into().map_err(|_| invalid())?,
        relation: relation.try_into().map_err(|_| invalid())?,
    };
    if entry.value.as_deref() != Some(head.basis.incarnation().as_slice())
        || entry.written.incarnation() != head.basis.incarnation()
        || entry.written.position() == 0 || entry.written > head.basis
    {
        return Err(invalid());
    }
    Ok(Some(route))
}

fn point(key: &[u8]) -> KeyRange {
    KeyRange { start: key.to_vec(), end: Some([key, &[0]].concat()) }
}

fn completion_key(route: ClosureRoute, closure: OrderedPosition) -> Vec<u8> {
    let mut key = route.scan_key(SCAN_NATIVE_COMPLETION);
    key.extend_from_slice(&closure);
    key
}

pub(in crate::transact) fn custody_fence_point(
    original: [u8; 16], closure: OrderedPosition, input: &[u8], policy: [u8; 32], roster: [u8; 32],
    predecessors: EpochPredecessorRoster,
) -> Result<(Vec<u8>, [u8; 72])> {
    let subject_tag: u8 = match ContributionKind::from_input(input).ok_or_else(invalid)? {
        ContributionKind::Epoch => 0,
        ContributionKind::Fact => 1,
    };
    let key = [CUSTODY_OBSERVED, &original, &closure].concat();
    let mut hash = Sha256::new();
    hash.update(b"bijection.owned.observed-original-custody-fence.v2\0");
    hash.update(original);
    hash.update(closure);
    hash.update(&input[..CLOSE_SOURCE_BYTES]);
    hash.update([subject_tag]);
    hash.update(&input[CLOSE_SOURCE_BYTES..]);
    hash.update(policy);
    hash.update(roster);
    let histories = predecessors.histories.to_be_bytes();
    hash.update(histories);
    hash.update(predecessors.sha256);
    let mut value = [0; 72];
    value[..32].copy_from_slice(&hash.finalize());
    value[32..40].copy_from_slice(&histories);
    value[40..].copy_from_slice(&predecessors.sha256);
    Ok((key, value))
}

pub(in crate::transact) fn is_custody_observation_key(key: &[u8]) -> bool {
    key.starts_with(CUSTODY_OBSERVED)
}

pub(in crate::transact) fn has_custody_observation(append: &StoreAppend) -> bool {
    append.writes.iter().chain(append.alternative.iter().flat_map(|denial| &denial.writes))
        .any(|write| is_custody_observation_key(&write.key))
}

pub(in crate::transact) fn check_custody_observation(
    write: &StoreWrite, original: [u8; 16], guards: &[Guard],
) -> Result<()> {
    let invalid_observation = || Anomaly::incorrect("rtdb.store/custody-observation",
        "A custody observation needs its exact live Original custody point and deciding read");
    let tail: &[u8; 40] = write.key.strip_prefix(CUSTODY_OBSERVED).and_then(|tail| tail.try_into().ok())
        .ok_or_else(invalid_observation)?;
    if tail[..16] != original
        || write.key_stamp.is_some() || write.value_stamp.is_some()
        || write.value.as_deref().and_then(|value| EpochPredecessorRoster::from_fence(value, original)).is_none()
    {
        return Err(invalid_observation());
    }
    let version = u64::from_be_bytes(tail[24..32].try_into().expect("close version width"));
    let ordinal = u64::from_be_bytes(tail[32..].try_into().expect("close ordinal width"));
    let range = point(&write.key);
    if version == 0 || ordinal < ADDRESS_CLOSE_ORDINAL_BASE
        || !guards.iter().any(|guard| matches!(guard, Guard::Unwritten { range: watched, since }
            if watched == &range && since.incarnation() == original && since.position() >= version))
    {
        return Err(invalid_observation());
    }
    Ok(())
}

pub(super) struct NativeClose<'a> {
    pub stamp: StoreStamp,
    pub ordinal: u64,
    pub input: &'a [u8],
    pub routes: &'a [ClosureRoute],
    pub policy: [u8; 32],
    pub roster: [u8; 32],
}

impl NativeClose<'_> {
    fn position(&self) -> OrderedPosition {
        let mut closure = [0; 24];
        closure[..16].copy_from_slice(&self.stamp.encode());
        closure[16..].copy_from_slice(&self.ordinal.to_be_bytes());
        closure
    }
}

pub(super) fn authenticate_native_coverage(
    index: &BranchIndex, original: [u8; 16], close: NativeClose<'_>,
    first_custody: Option<NativeClose<'_>>, observed_at: u64, partition: Option<[u8; 16]>,
) -> Result<Option<NativeClosureCoverage>> {
    let head = index.head();
    let routes_in_scope = partition.is_none_or(|part| close.routes.iter().all(|route| route.partition == part));
    if original != head.basis.incarnation() || !admits_partition_native_census(!close.routes.is_empty(), routes_in_scope)
        || close.stamp.version >= observed_at || observed_at > head.basis.position()
    {
        return Ok(None);
    }
    index.require_local_custody()?;
    let view = index.view(MAIN_BRANCH, At::Exactly(Basis::new(original, observed_at)), Layer::Merged, head.system_time)?;
    let closure = close.position();
    let custody = first_custody.as_ref().unwrap_or(&close);
    if first_custody.is_some() && (custody.input != close.input
        || ContributionKind::from_input(close.input) != Some(ContributionKind::Fact)
        || !admits_fact_followup(custody.stamp.version, custody.stamp.micros, close.stamp.version, close.stamp.micros, observed_at))
    {
        return Ok(None);
    }
    let fence_key = [CUSTODY_OBSERVED, &original, &custody.position()].concat();
    let Some(fence) = page(&view, point(&fence_key), None, 1)?.entries.into_iter().next() else { return Ok(None); };
    let Some(predecessors) = fence.value.as_deref().and_then(|value| EpochPredecessorRoster::from_fence(value, original)) else { return Ok(None); };
    if predecessors.histories != 0 && ContributionKind::from_input(custody.input) != Some(ContributionKind::Epoch) {
        return Ok(None);
    }
    let (_, expected_fence) = custody_fence_point(original, custody.position(), custody.input, custody.policy, custody.roster, predecessors)?;
    let written = fence.written.position();
    let writer_at_fence = index.store_writer_claim_at(written).is_some_and(|writer| writer.generation < written);
    if !admits_native_completion_observation(
        fence.key == fence_key, fence.written.incarnation() == original && writer_at_fence,
        custody.stamp.version, written, observed_at, fence.value.as_deref() == Some(expected_fence.as_slice()),
    ) { return Ok(None); }
    let input_sha256: [u8; 32] = Sha256::digest(close.input).into();
    let mut hash = Sha256::new();
    if let Some(partition) = partition {
        hash.update(b"rtdb.store/closure-partition-native-roster/v2\0");
        hash.update(partition);
        hash.update(close.policy);
        hash.update(close.roster);
    } else {
        hash.update(b"rtdb.store/closure-native-roster/v3\0");
    }
    hash.update(original);
    hash.update(closure);
    hash.update(input_sha256);
    hash.update(fence.written.to_bytes());
    hash.update(expected_fence);
    for route in close.routes {
        let key = completion_key(*route, closure);
        let Some(entry) = page(&view, point(&key), None, 1)?.entries.into_iter().next() else { return Ok(None); };
        let raw = entry.value.as_deref().ok_or_else(invalid)?;
        let receipt = encoding::decode::<NativeCompletion>(raw).map_err(|_| invalid())?;
        if !admits_native_completion_observation(
            entry.key == key, entry.written == receipt.published && receipt.published.incarnation() == original,
            close.stamp.version, receipt.published.position(), observed_at,
            receipt.input_sha256 == input_sha256 && receipt.coverage.transcript_sha256 != [0; 32],
        ) { return Err(invalid()); }
        hash.update(route.queue_source());
        hash.update(receipt.published.to_bytes());
        hash.update(receipt.coverage.contributors.to_be_bytes());
        hash.update(receipt.coverage.transcript_sha256);
    }
    Ok(Some(NativeClosureCoverage { observed_at, commitment: hash.finalize().into(), predecessors }))
}

fn ordered_suffix(key: &[u8], prefix: &[u8]) -> Result<OrderedPosition> {
    key.strip_prefix(prefix).and_then(|bytes| bytes.try_into().ok()).ok_or_else(invalid)
}

fn version(position: OrderedPosition) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&position[8..16]);
    u64::from_be_bytes(bytes)
}

fn ordinal(position: OrderedPosition) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&position[16..]);
    u64::from_be_bytes(bytes)
}

fn original_entry(entry: &StoreEntry, position: OrderedPosition, cut: Basis) -> Result<()> {
    let version = version(position);
    if version == 0 || version > cut.position() || entry.written != Basis::new(cut.incarnation(), version) {
        return Err(invalid());
    }
    Ok(())
}

impl PreparedScan {
    pub(in crate::transact) fn take(index: &BranchIndex, route: ClosureRoute) -> Result<Option<Self>> {
        index.require_local_custody()?;
        let predecessor = index.head();
        let view = index.view(MAIN_BRANCH, At::Exactly(predecessor.basis), Layer::Merged, predecessor.system_time)?;
        let progress_key = route.scan_key(SCAN_PROGRESS);
        let progress = page(&view, point(&progress_key), None, 1)?.entries.into_iter().next();
        let cursor = progress.map(|entry| {
            let raw = entry.value.as_deref().ok_or_else(invalid)?;
            let saved: Cursor = encoding::decode(raw).map_err(|_| invalid())?;
            if entry.key != progress_key || saved.original != predecessor.basis.incarnation()
                || entry.written.incarnation() != saved.original || entry.written.position() > predecessor.basis.position()
                || version(saved.closure) == 0 || version(saved.closure) >= entry.written.position()
                || saved.after.is_some_and(|after| after >= saved.closure) || (!saved.exhausted && saved.after.is_none())
            {
                return Err(invalid());
            }
            if saved.exhausted {
                let key = completion_key(route, saved.closure);
                let completion = page(&view, point(&key), None, 1)?.entries.into_iter().next();
                match (saved.native, completion) {
                    (None, None) => (),
                    (Some(coverage), Some(receipt)) if receipt.key == key && receipt.written == entry.written => {
                        let raw = receipt.value.as_deref().ok_or_else(invalid)?;
                        let actual = encoding::decode::<NativeCompletion>(raw).map_err(|_| invalid())?;
                        if actual != (NativeCompletion { published: entry.written, input_sha256: saved.input_sha256, coverage }) {
                            return Err(invalid());
                        }
                    }
                    _ => return Err(invalid()),
                }
            }
            Ok(saved)
        }).transpose()?;

        let queue_prefix = route.namespace_at_relation(QUEUE);
        let queued = |position: OrderedPosition| [queue_prefix.as_slice(), &position].concat();
        let selected = match cursor {
            Some(saved) if !saved.exhausted => {
                let key = queued(saved.closure);
                let page = page(&view, point(&key), None, 1)?;
                Some(page.entries.into_iter().next().ok_or_else(invalid)?)
            }
            _ => next_queued_close(&view, &queue_prefix, cursor.map(|saved| saved.closure))?,
        };
        let Some(selected) = selected else { return Ok(None); };
        let closure = ordered_suffix(&selected.key, &queue_prefix)?;
        original_entry(&selected, closure, predecessor.basis)?;
        let input = selected.value.as_deref().ok_or_else(invalid)?;
        if ordinal(closure) < ADDRESS_CLOSE_ORDINAL_BASE {
            return Err(invalid());
        }
        let kind = ContributionKind::from_input(input).ok_or_else(invalid)?;
        let exact_fact = kind == ContributionKind::Fact;

        let prefix = [route.namespace_at_relation(kind.namespace()).as_slice(), input].concat();
        let on_inventory = |position: OrderedPosition| [prefix.as_slice(), &position].concat();
        let start = prefix.clone();
        let range = KeyRange { start, end: Some(on_inventory(closure)) };
        let input_sha256: [u8; 32] = Sha256::digest(input).into();
        let previous = cursor.filter(|saved| saved.closure == closure);
        if previous.is_some_and(|saved| saved.input_sha256 != input_sha256) { return Err(invalid()); }
        let prior = previous.and_then(|saved| saved.after);
        // Cursor and tombstone validation use the acknowledged predecessor.
        // The inventory itself remains fixed at the Original close.
        let close_cut = Basis::new(predecessor.basis.incarnation(), version(closure));
        let inventory_view = index.view(MAIN_BRANCH, At::Exactly(close_cut), Layer::Merged, predecessor.system_time)?;
        let inventory = page(&inventory_view, range, prior.map(on_inventory), SCAN_PAGE_ENTRIES)?;
        let mut after = prior;
        let mut carriers = Vec::new();
        let mut marker_retirements = BTreeSet::new();
        let mut presence_receipts = BTreeMap::new();
        let mut corrections = Corrections::default();
        let mut observed_complete = true;
        for entry in inventory.entries {
            let position = ordered_suffix(&entry.key, &prefix)?;
            original_entry(&entry, position, predecessor.basis)?;
            if position >= closure || ordinal(position) >= ADDRESS_CLOSE_ORDINAL_BASE
                || after.is_some_and(|last| position <= last)
            {
                return Err(invalid());
            }
            let pointer = ContributionKey::open(&entry.key).ok_or_else(invalid)?;
            let value = entry.value.ok_or_else(invalid)?;
            let carrier = pointer.carrier(&value).ok_or_else(invalid)?;
            let effects = pointer.retireable_markers(carrier, &view, entry.written, close_cut)?;
            observed_complete &= covers_native_contributor(effects.is_some(), value.starts_with(&[3]));
            match effects {
                Some(retirements) => {
                    marker_retirements.extend(retirements.markers);
                    for removal in retirements.folded_presence {
                        corrections.remove(removal)?;
                    }
                    for (key, value) in retirements.presence_receipts {
                        if presence_receipts.insert(key, value).is_some() { return Err(invalid()); }
                    }
                },
                None if exact_fact => return Ok(None),
                None => (),
            }
            after = Some(position);
            carriers.push((position, value));
        }
        let resume = inventory.resume.as_deref();
        if !admits_marker_scan_page(carriers.len(), resume.is_some(), resume == after.map(on_inventory).as_deref()) {
            return Err(invalid());
        }
        let frozen = encoding::encode(&(input, &carriers)).map_err(|_| invalid())?;
        let marker_retirements: Vec<_> = marker_retirements.into_iter().collect();
        let presence_updates = corrections.writes()?;
        let retired = if !presence_updates.is_empty() {
            encoding::encode(&(b"presence-fold-removals.v1", &marker_retirements, &presence_receipts, &presence_updates))
        } else if presence_receipts.is_empty() {
            encoding::encode(&marker_retirements)
        } else {
            encoding::encode(&(b"presence-receipts.v1", &marker_retirements, &presence_receipts))
        }.map_err(|_| invalid())?;
        let digest = Sha256::digest(&frozen).into();
        let retired = Sha256::digest(&retired).into();
        let original = predecessor.basis.incarnation();
        let prior_native = previous.and_then(|saved| saved.native);
        let native = if preserves_native_coverage(previous.is_some(), prior_native.is_some(), observed_complete) {
            let prefix = prior_native.unwrap_or_else(|| NativeCoverage::start(original, route, closure, input_sha256));
            Some(prefix.advance(carriers.len(), digest, retired)?)
        } else {
            None
        };
        let through = Cursor { original, closure, after, exhausted: inventory.resume.is_none(), input_sha256, native };
        let page = ScannedPage { original: predecessor.basis, before: prior, through, count: carriers.len(), digest, retired };
        Ok(Some(Self { route, predecessor, page, marker_retirements, presence_receipts, presence_updates }))
    }

    pub(in crate::transact) fn stage(self, index: &BranchIndex, writer: StoreWriterClaim, position: u64, now: Timestamp)
        -> Result<(ResolvedTransact, BranchIndex)>
    {
        self.stage_record(index, writer, position, now, CANONICAL)
    }

    fn stage_record(self, index: &BranchIndex, writer: StoreWriterClaim, position: u64, now: Timestamp, format: &[u8])
        -> Result<(ResolvedTransact, BranchIndex)>
    {
        index.require_local_custody()?;
        let predecessor = self.predecessor;
        if index.head() != predecessor || position <= predecessor.basis.position() {
            return Err(invalid());
        }
        require_writer(index, writer)?;
        let scan = encoding::encode(&self.page).map_err(|_| invalid())?;
        let order = ScanOrder { predecessor: predecessor.basis, route: self.route, writer, scanned: Sha256::digest(&scan).into() };
        let payload = encoding::encode(&order).map_err(|_| invalid())?;
        let request = CanonicalRequest([format, &payload].concat());
        let fingerprint: [u8; 32] = Sha256::digest(request.as_bytes()).into();
        let key = fingerprint.to_vec();
        let cut = BranchCut { basis: Basis::new(predecessor.basis.incarnation(), position), system_time: now.max(predecessor.system_time.next()?) };
        let mut after = index.clone();
        after.advance(cut)?;
        let progress = encoding::encode(&self.page.through).map_err(|_| invalid())?;
        let scanned = self.route.scan_key(SCANNED);
        let scanned_key = [scanned.as_slice(), &self.page.through.closure, &position.to_be_bytes()].concat();
        let rows = vec![store_row(EntityId::Binary(self.route.scan_key(SCAN_PROGRESS)), progress),
            store_row(EntityId::Binary(scanned_key), scan)];
        let mut candidate = Candidate::new(after, None);
        let mut ops = Vec::new();
        if !self.marker_retirements.is_empty() {
            ops.push(Op::Delete { branch: MAIN_BRANCH.into(), table: store_table(),
                ids: self.marker_retirements.into_iter().map(EntityId::Binary).collect(), valid: None });
        }
        ops.push(Op::Put { branch: MAIN_BRANCH.into(), table: store_table(), rows, if_absent: false });
        if !self.presence_updates.is_empty() {
            let rows = self.presence_updates.into_iter().map(|(key, value)| store_row(EntityId::Binary(key), value)).collect();
            ops.push(Op::Put { branch: MAIN_BRANCH.into(), table: store_table(), rows, if_absent: false });
        }
        if !self.presence_receipts.is_empty() {
            let rows = self.presence_receipts.into_iter().map(|(key, value)| store_row(EntityId::Binary(key), value)).collect();
            ops.push(Op::Put { branch: MAIN_BRANCH.into(), table: store_table(), rows, if_absent: true });
        }
        if publishes_native_completion(self.page.through.exhausted, self.page.through.native.is_some()) {
            let through = self.page.through;
            let coverage = through.native.ok_or_else(invalid)?;
            let completion = NativeCompletion { published: cut.basis, input_sha256: through.input_sha256, coverage };
            let raw = encoding::encode(&completion).map_err(|_| invalid())?;
            let row = store_row(EntityId::Binary(completion_key(self.route, through.closure)), raw);
            ops.push(Op::Put { branch: MAIN_BRANCH.into(), table: store_table(), rows: vec![row], if_absent: true });
        }
        if format == CANONICAL {
            let exhausted = self.page.through.exhausted;
            let later_close = if exhausted {
                let view = index.view(MAIN_BRANCH, At::Exactly(predecessor.basis), Layer::Merged, predecessor.system_time)?;
                let queue = self.route.namespace_at_relation(QUEUE);
                next_queued_close(&view, &queue, Some(self.page.through.closure))?.is_some()
            } else {
                false
            };
            if retires_native_dispatch(exhausted, later_close) {
                ops.push(Op::Delete { branch: MAIN_BRANCH.into(), table: store_table(),
                    ids: vec![EntityId::Binary(self.route.scan_key(SCAN_ROUTES))], valid: None });
            }
        }
        candidate.execute(&ops, &key, None)?;
        let receipt = Receipt { key, basis: cut.basis, system_time: cut.system_time, outcome: Outcome::Then,
            replayed: false, erasure: None, decision_clock: None, store_reading: None };
        let record = ResolvedTransact { fingerprint, receipt, effects: candidate.effects, admitted_at: now,
            request: Some(request), receipt_namespace: Some(receipt_namespace()), before: None, timed_store: None,
            workload: None, workload_digest: None };
        Ok((record, candidate.index))
    }
}

pub(in crate::transact) fn require_writer(index: &BranchIndex, writer: StoreWriterClaim) -> Result<()> {
    if writer.generation == 0 { return Err(invalid()); }
    index.require_store_writer(Some((index.head().basis.incarnation(), writer.fence, writer.generation, writer.claim)))
}

pub(in crate::transact) fn validate_journal_admission(tx: &ResolvedTransact) -> Result<()> {
    let request = tx.request.as_ref().filter(|request| is_scan(request)).ok_or_else(invalid)?;
    let identity: [u8; 32] = Sha256::digest(request.as_bytes()).into();
    if tx.receipt_namespace != Some(receipt_namespace()) || tx.receipt.key.as_slice() != identity
        || tx.fingerprint != identity || tx.before.is_some() || tx.timed_store.is_some()
        || tx.workload.is_some() || tx.workload_digest.is_some() || tx.admitted_at > tx.receipt.system_time
        || tx.receipt.decision_clock.is_some() || tx.receipt.erasure.is_some() || tx.receipt.store_reading.is_some()
        || tx.receipt.outcome != Outcome::Then
    {
        return Err(invalid());
    }
    Ok(())
}

pub(in crate::transact) fn verify_replay(index: &BranchIndex, position: u64, tx: &ResolvedTransact) -> Result<()> {
    validate_journal_admission(tx)?;
    let canonical = tx.request.as_ref().ok_or_else(invalid)?;
    let bytes = canonical.as_bytes();
    let (format, request) = if let Some(request) = bytes.strip_prefix(CANONICAL) {
        (CANONICAL, request)
    } else {
        (LEGACY_CANONICAL, bytes.strip_prefix(LEGACY_CANONICAL).ok_or_else(invalid)?)
    };
    let order: ScanOrder = encoding::decode(request).map_err(|_| invalid())?;
    if order.predecessor != index.head().basis { return Err(invalid()); }
    let scan = PreparedScan::take(index, order.route)?.ok_or_else(invalid)?;
    let (expected, _) = scan.stage_record(index, order.writer, position, tx.admitted_at, format)?;
    if expected.request != tx.request || expected.effects != tx.effects || expected.receipt != tx.receipt {
        return Err(invalid());
    }
    Ok(())
}

fn invalid() -> Anomaly {
    Anomaly::fault("rtdb.store/closure-scan", "Invalid closure inventory progress")
}

#[cfg(test)]
pub(in crate::transact) fn scanned_count(tx: &ResolvedTransact) -> usize {
    let page = tx.effects.iter().find_map(|effect| match effect {
        BranchEffect::Write { event, .. } if matches!(&event.id, EntityId::Binary(key) if key.starts_with(SCANNED)) =>
            event.image.as_ref()?.cells.get(VALUE_COLUMN),
        _ => None,
    });
    let Some(Value::Binary(bytes)) = page else { panic!("expected scan page"); };
    encoding::decode::<ScannedPage>(bytes).unwrap().count
}

#[cfg(test)]
pub(in crate::transact) fn native_completed_count(tx: &ResolvedTransact) -> Option<u64> {
    let receipt = tx.effects.iter().find_map(|effect| match effect {
        BranchEffect::Write { event, .. } if matches!(&event.id, EntityId::Binary(key) if key.starts_with(SCAN_NATIVE_COMPLETION)) =>
            event.image.as_ref()?.cells.get(VALUE_COLUMN),
        _ => None,
    })?;
    let Value::Binary(bytes) = receipt else { panic!("expected native completion"); };
    let receipt = encoding::decode::<NativeCompletion>(bytes).unwrap();
    assert_eq!(receipt.published, tx.receipt.basis);
    Some(receipt.coverage.contributors)
}
