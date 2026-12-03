use ::store::order::prefix_successor;
use rtdb_index::branches::store::{Projection, StoreEntry, StorePage, StoreRead, closure_fence::{SCANNED, SCAN_PROGRESS, SCAN_ROUTES}};

use super::{super::*, ADDRESS_CLOSE_ORDINAL_BASE, CLOSE_SOURCE_BYTES, ClosureRoute, QUEUE,
    marker::{ContributionKey, ContributionKind}};

const CANONICAL: &[u8] = b"\xffrtdb.store.closure-scan.v1\0";
const PAGE_ENTRIES: usize = 32;
type OrderedPosition = [u8; 24];

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Cursor {
    original: [u8; 16],
    closure: OrderedPosition,
    after: Option<OrderedPosition>,
    exhausted: bool,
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

/// A bounded page and any exact marker tombstones prepared at the writer's
/// acknowledged predecessor. Cursor progress never certifies route coverage.
pub(in crate::transact) struct PreparedScan {
    route: ClosureRoute,
    predecessor: BranchCut,
    page: ScannedPage,
    marker_retirements: Vec<Vec<u8>>,
}

pub(in crate::transact) fn receipt_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb.store/closure-scan/receipt/v1").into()
}

pub(in crate::transact) fn is_scan(request: &CanonicalRequest) -> bool {
    request.as_bytes().starts_with(CANONICAL)
}

fn page(view: &BranchView<'_>, range: KeyRange, after: Option<Vec<u8>>, limit: usize) -> Result<StorePage> {
    view.store_page(&StoreRead { range, after, limit, projection: Projection::Values, filter: None, reverse: false })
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
            _ => {
                let range = KeyRange { start: queue_prefix.clone(), end: prefix_successor(&queue_prefix) };
                page(&view, range, cursor.map(|saved| queued(saved.closure)), 1)?.entries.into_iter().next()
            }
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
        if exact_fact && &input[..CLOSE_SOURCE_BYTES] != route.queue_source().as_slice() {
            return Ok(None);
        }

        let prefix = [route.namespace_at_relation(kind.namespace()).as_slice(), input].concat();
        let on_inventory = |position: OrderedPosition| [prefix.as_slice(), &position].concat();
        let start = prefix.clone();
        let range = KeyRange { start, end: Some(on_inventory(closure)) };
        let prior = cursor.filter(|saved| saved.closure == closure).and_then(|saved| saved.after);
        let inventory = page(&view, range, prior.map(on_inventory), PAGE_ENTRIES)?;
        // Empty by-ID inventory has no generation enrollment to attest.
        if exact_fact && inventory.entries.is_empty() { return Ok(None); }
        let mut after = prior;
        let mut carriers = Vec::new();
        let mut marker_retirements = BTreeSet::new();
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
            match pointer.retireable_markers(carrier, &view, entry.written)? {
                Some(markers) => marker_retirements.extend(markers),
                None if exact_fact => return Ok(None),
                None => (),
            }
            after = Some(position);
            carriers.push((position, value));
        }
        if inventory.resume.as_deref().is_some_and(|resume| {
            carriers.len() != PAGE_ENTRIES || Some(resume) != after.map(on_inventory).as_deref()
        }) {
            return Err(invalid());
        }
        let through = Cursor { original: predecessor.basis.incarnation(), closure, after, exhausted: inventory.resume.is_none() };
        let frozen = encoding::encode(&(input, &carriers)).map_err(|_| invalid())?;
        let marker_retirements: Vec<_> = marker_retirements.into_iter().collect();
        let retired = encoding::encode(&marker_retirements).map_err(|_| invalid())?;
        let page = ScannedPage { original: predecessor.basis, before: prior, through,
            count: carriers.len(), digest: Sha256::digest(&frozen).into(), retired: Sha256::digest(&retired).into() };
        Ok(Some(Self { route, predecessor, page, marker_retirements }))
    }

    pub(in crate::transact) fn stage(self, index: &BranchIndex, writer: StoreWriterClaim, position: u64, now: Timestamp)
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
        let request = CanonicalRequest([CANONICAL, &payload].concat());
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
    let request = canonical.as_bytes().strip_prefix(CANONICAL).ok_or_else(invalid)?;
    let order: ScanOrder = encoding::decode(request).map_err(|_| invalid())?;
    if order.predecessor != index.head().basis { return Err(invalid()); }
    let scan = PreparedScan::take(index, order.route)?.ok_or_else(invalid)?;
    let (expected, _) = scan.stage(index, order.writer, position, tx.admitted_at)?;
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
