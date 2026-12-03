use ::store::{layout::{Place, ROOT_WORLD, stored}, order::prefix_successor, segment::segment};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Result, rtdb_v1::{At, Basis, Layer, MAIN_BRANCH}};

use super::{BranchEffect, BranchEvent, BranchIndex, BranchView, KeyRange, Projection, StoreRead, StoreStamp, store_table, value_of};
use sha2::{Digest, Sha256};

mod admission;

pub const EPOCH: &[u8] = b"owned.address-epoch.v1";
pub const EPOCH_SEED: &[u8] = b"owned.address-epoch-seed.v1";
pub const CLOSED: &[u8] = b"owned.address-closure.v1";
pub const EPOCH_CLOSE_WINDOW: &[u8] = b"owned.address-close-window.v1";
pub const EPOCH_CLOSE_ROUTES: &[u8] = b"owned.address-close-routes.v1";
pub const FACT_CLOSED: &[u8] = b"owned.fact-closure.v1";
pub const FACT_CLOSE_POLICY: &[u8] = b"owned.fact-closure-policy.v1";
pub const FACT_CLOSE_ROUTES: &[u8] = b"owned.fact-close-routes.v1";
pub const FACT_CLOSE_JOURNAL: &[u8] = b"owned.fact-close-journal.v1";
pub const QUEUE: &[u8] = b"owned.closure-step.v1";
pub const CONTRIBUTION: &[u8] = b"owned.closure-contribution.v1";
pub const FACT_CONTRIBUTION: &[u8] = b"owned.fact-closure-contribution.v1";
pub const MARKER_PUBLICATION: &[u8] = b"owned.closure-marker-publication.v3";
pub const SCAN_ROUTES: &[u8] = b"\x00\x04hostowned.closure-scan-route.v1\x00\x01";
pub const SCAN_PROGRESS: &[u8] = b"\x00\x04hostowned.closure-scan-progress.v2\x00\x01";
pub const SCANNED: &[u8] = b"\x00\x04hostowned.closure-scan-page.v2\x00\x01";
pub const SCAN_NATIVE_COMPLETION: &[u8] = b"\x00\x04hostowned.closure-scan-native-completion.v1\x00\x01";
pub const COMPACT_OWNER: &[u8] = b"\x00\x04hostowned.closure-compact-owner.v1\0\x01";
pub const PRESENCE_RETIRED: &[u8] = b"\x00\x04hostowned.closure-presence-retired.v1\0\x01";
pub const PRESENCE_FOLD_REQUEST: &[u8] = b"\x00\x04hostowned.presence-fold-request.v1\0\x01";
pub const PRESENCE_FOLD_HEAD: &[u8] = b"\x00\x04hostowned.presence-fold-head.v1\0\x01";
pub const PRESENCE_FOLD_MEMBER: &[u8] = b"\x00\x04hostowned.presence-fold-member.v1\0\x01";
pub const EPOCH_PRESENCE_OWNER: &[u8] = b"\x00\x04hostowned.epoch-presence-owner.v1\0\x01";
pub const ORIGINAL_EPOCH_EVENT: &[u8] = b"\x00\x04hostowned.original-epoch-event.v1\0\x01";
pub const EPOCH_INDEX_BACKFILL: &[u8] = b"\x00\x04hostowned.epoch-index-backfill.v1\0\x01";
const RECEIPT: &[u8] = b"owned.receipt";
const JOURNAL: &[u8] = b"owned.journal";
const RELATION: &[u8] = b"owned.relation";
const PATH: &[u8] = b"owned.path";
const READMISSION: &[u8] = b"owned.readmission";
const PARTITIONS: &[u8] = &[0, 16];
const PARTITIONS_END: &[u8] = &[0, 17];
const STORE: u8 = 32;
const PENDING: &[u8] = b"\x00\x04hostowned.closure-pending.v1\x00\x01";
const READY_FROM: &[u8] = b"\x00\x04hostowned.closure-ready-from.v1\x00\x01";
const SURVIVOR_SELECTION: &[u8] = b"\x00\x04hostowned.closure-selection.v1\0\x01";
pub const SURVIVOR_REPORT: &[u8] = b"\x00\x04hostowned.closure-settlement.v2\0\x01";
const PRIVATE_ROWS: &[&[u8]] = &[PENDING, READY_FROM, SURVIVOR_SELECTION, SCAN_ROUTES, SCAN_PROGRESS, SCANNED, SCAN_NATIVE_COMPLETION, COMPACT_OWNER, PRESENCE_RETIRED,
    PRESENCE_FOLD_REQUEST, PRESENCE_FOLD_HEAD, PRESENCE_FOLD_MEMBER, EPOCH_PRESENCE_OWNER, ORIGINAL_EPOCH_EVENT, EPOCH_INDEX_BACKFILL];
const ORDERS: &[&[u8]] = &[EPOCH, EPOCH_SEED, CLOSED, EPOCH_CLOSE_WINDOW, EPOCH_CLOSE_ROUTES, FACT_CLOSED, FACT_CLOSE_POLICY, FACT_CLOSE_ROUTES, FACT_CLOSE_JOURNAL, QUEUE, MARKER_PUBLICATION];
const INVENTORY: &[&[u8]] = &[CONTRIBUTION, FACT_CONTRIBUTION];

/// A durable input to closure progress. It contains no claim of completion.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PendingClosure {
    pub partition: [u8; 16],
    pub required: Basis,
    pub stamp: StoreStamp,
    pub ordinal: u64,
}

impl PendingClosure {
    pub fn bytes(self) -> (Vec<u8>, Vec<u8>) {
        let stamp = self.stamp.encode();
        let ordinal = self.ordinal.to_be_bytes();
        let key = [PENDING, &self.partition, &stamp, &ordinal].concat();
        let value = [self.required.incarnation().as_slice(), &stamp, &ordinal].concat();
        (key, value)
    }
}

/// A settlement writes this point at its deciding version. Older raw reads
/// cannot claim the survivor state at that partition.
pub fn closure_ready_from_key(partition: [u8; 16]) -> Vec<u8> {
    [READY_FROM, &partition].concat()
}

/// A durable point for one close, even after later settlements advance the
/// partition's mutable raw-read floor.
pub fn survivor_selection_key(original: [u8; 16], stamp: StoreStamp, ordinal: u64, partition: [u8; 16]) -> Vec<u8> {
    [SURVIVOR_SELECTION, &original, &stamp.encode(), &ordinal.to_be_bytes(), &partition].concat()
}

pub fn epoch_presence_owner_key(manifest: &[u8]) -> Vec<u8> {
    let digest: [u8; 32] = Sha256::digest(manifest).into();
    [EPOCH_PRESENCE_OWNER, &digest].concat()
}

pub fn original_epoch_event_key(event: &[u8]) -> Vec<u8> {
    let digest: [u8; 32] = Sha256::digest(event).into();
    [ORIGINAL_EPOCH_EVENT, &digest].concat()
}

fn control_prefix<'k>(key: &'k [u8], namespaces: &[&[u8]]) -> Option<&'k [u8]> {
    if !key.starts_with(PARTITIONS) || key.get(18) != Some(&STORE) {
        return None;
    }
    let tail = &key[19..];
    let world_end = ::store::derive::segment_end(tail, 0)?;
    let namespace = &tail[world_end..];
    for &name in namespaces {
        if namespace.strip_prefix(name).is_some_and(|rest| rest.starts_with(&[0, 1])) {
            return key.get(..19 + world_end + name.len() + 2);
        }
    }
    None
}

pub fn owns_address_key(key: &[u8]) -> bool {
    PRIVATE_ROWS.iter().any(|prefix| key.starts_with(prefix)) || control_prefix(key, ORDERS).is_some()
}

pub fn is_contribution_key(key: &[u8]) -> bool {
    control_prefix(key, INVENTORY).is_some()
}

fn is_closure_state(key: &[u8]) -> bool {
    owns_address_key(key) || is_contribution_key(key)
}

fn intersects_closure_state(prefix: &[u8]) -> bool {
    if PRIVATE_ROWS.iter().any(|row| row.starts_with(prefix) || prefix.starts_with(row)) { return true; }
    if prefix.len() < 19 {
        return PARTITIONS.starts_with(prefix) || prefix.starts_with(PARTITIONS);
    }
    if !prefix.starts_with(PARTITIONS) || prefix.get(18) != Some(&STORE) { return false; }
    let tail = &prefix[19..];
    let Some(world_end) = ::store::derive::segment_end(tail, 0) else { return true; };
    let tail = &tail[world_end..];
    ORDERS.iter().chain(INVENTORY).any(|name| {
        if let Some(suffix) = tail.strip_prefix(*name) {
            suffix.starts_with(&[0, 1]) || [0, 1].starts_with(suffix)
        } else {
            name.starts_with(tail)
        }
    })
}

pub(super) fn derives_closure_state(derive: &::store::derive::Derive) -> bool {
    use ::store::derive::{BaseLayout, DeriveMode};

    intersects_closure_state(&derive.manifest_prefix)
        || derive.levels.iter().any(|level| intersects_closure_state(&level.prefix))
        || match &derive.mode {
            DeriveMode::Replace { entries, .. } => entries.iter().any(|entry| intersects_closure_state(&entry.identity)),
            DeriveMode::Backfill { writes } => writes.iter().any(|(key, _)| is_closure_state(key)),
            DeriveMode::Purge { bases } | DeriveMode::Close { bases } => bases.iter().any(|base| {
                intersects_closure_state(&base.records) || match &base.layout {
                    BaseLayout::Edged { floor } => is_closure_state(floor),
                    BaseLayout::Latest { prefix } => intersects_closure_state(prefix),
                }
            }),
        }
}

fn control_read(range: &KeyRange) -> bool {
    readmission_point(range) || control_prefix(&range.start, &[EPOCH, EPOCH_SEED, CLOSED, EPOCH_CLOSE_WINDOW, EPOCH_CLOSE_ROUTES, FACT_CLOSED, FACT_CLOSE_POLICY, FACT_CLOSE_ROUTES, FACT_CLOSE_JOURNAL, QUEUE, CONTRIBUTION, FACT_CONTRIBUTION, MARKER_PUBLICATION, RECEIPT, JOURNAL, RELATION, PATH]).is_some_and(|prefix| {
        prefix_successor(prefix).is_some_and(|upper| range.end.as_ref().is_some_and(|end| *end <= upper))
    })
}

/// Admit the marker point used to distinguish the Original from a readmitted
/// partition. Its value is control evidence even while derivative bytes are fenced.
fn readmission_point(range: &KeyRange) -> bool {
    let Some(prefix) = control_prefix(&range.start, &[READMISSION]) else { return false; };
    let Some(partition) = prefix[PARTITIONS.len()..].first_chunk::<16>() else { return false; };
    let expected = stored(Place { partition: *partition, world: ROOT_WORLD }, STORE, &segment(READMISSION));
    admission::admits_readmission_control(
        range.start == expected,
        range.end.as_deref().and_then(|end| end.strip_suffix(&[0])) == Some(expected.as_slice()),
    )
}

fn partition_points(range: &KeyRange, namespace: &[u8]) -> Option<KeyRange> {
    if !needs_closure_check(range) {
        return None;
    }
    let start = range.start.strip_prefix(PARTITIONS).unwrap_or_default();
    let lower = [namespace, &start[..start.len().min(16)]].concat();
    let upper = match range.end.as_deref().and_then(|end| end.strip_prefix(PARTITIONS)) {
        Some(end) if end.len() <= 16 => [namespace, end].concat(),
        Some(end) => prefix_successor(&[namespace, &end[..16]].concat()).expect("The closure partition has an upper bound"),
        None => prefix_successor(namespace).expect("The closure namespace has an upper bound"),
    };
    Some(KeyRange { start: lower, end: Some(upper) })
}

#[test]
fn pending_ranges_cover_every_close_in_the_exact_partition() {
    let partition = [2; 16];
    let stamp = StoreStamp { micros: 20, version: 5 };
    let pending = PendingClosure { partition, required: Basis::new([1; 16], stamp.version), stamp, ordinal: 1 << 63 };
    let (first, _) = pending.bytes();
    let (next, _) = PendingClosure { ordinal: pending.ordinal + 1, ..pending }.bytes();
    let (neighbor, _) = PendingClosure { partition: [3; 16], ..pending }.bytes();
    let start = [PARTITIONS, &partition, &[17, 7]].concat();
    let end = [start.as_slice(), &[0]].concat();
    let exact = partition_points(&KeyRange { start, end: Some(end) }, PENDING).expect("A data range needs its closure fence");
    assert!(exact.contains(&first) && exact.contains(&next) && !exact.contains(&neighbor));
    let ends_before = partition_points(&KeyRange { start: PARTITIONS.to_vec(), end: Some([PARTITIONS, &partition].concat()) }, PENDING).unwrap();
    assert!(!ends_before.contains(&first));
    assert_ne!(first, next);
}

#[test]
fn readmission_control_leaves_raw_prefixes_and_branches_fenced() {
    let root = Place { partition: [3; 16], world: ROOT_WORLD };
    let marker = stored(root, STORE, &segment(READMISSION));
    let branch = stored(Place { world: [4; 16], ..root }, STORE, &segment(READMISSION));
    let mask = stored(root, STORE, &segment(b"owned.readmission-epoch-mask"));
    let point = |start: Vec<u8>| KeyRange { end: Some([start.as_slice(), &[0]].concat()), start };
    assert!(!needs_closure_check(&point(marker.clone())));
    assert!(needs_closure_check(&KeyRange { start: marker.clone(), end: prefix_successor(&marker) }));
    assert!(needs_closure_check(&point([marker, vec![7]].concat())));
    assert!(needs_closure_check(&point(branch)));
    assert!(needs_closure_check(&point(mask)));
}

fn building() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.store/derivative-building", "The derivative is building")
}

pub fn needs_closure_check(range: &KeyRange) -> bool {
    !control_read(range) && range.start.as_slice() < PARTITIONS_END
        && range.end.as_deref().is_none_or(|end| end > PARTITIONS)
}

/// A follower can observe a close in the journal before applying that record.
pub fn check_unapplied_closures(effects: &[BranchEffect], ranges: &[KeyRange]) -> Result<()> {
    let table = store_table();
    let mut keys = effects.iter().filter_map(|effect| match effect {
        BranchEffect::Write { branch, table: written, event } if branch == MAIN_BRANCH && *written == table => {
            let EntityId::Binary(key) = &event.id else { return None; };
            (key.starts_with(PENDING) || key.starts_with(READY_FROM)).then_some(key.as_slice())
        }
        _ => None,
    }).peekable();
    if keys.peek().is_none() { return Ok(()); }
    let protected: Vec<_> = ranges.iter().flat_map(|range| {
        [PENDING, READY_FROM].into_iter().filter_map(|namespace| partition_points(range, namespace))
    }).collect();
    if keys.any(|key| protected.iter().any(|range| range.contains(key))) { return Err(building()); }
    Ok(())
}

impl BranchIndex {
    pub fn require_store_closure_ready(&self, ranges: &[KeyRange]) -> Result<()> {
        self.require_store_closure_ready_at(ranges, self.head().basis)
    }

    pub fn require_store_closure_ready_at(&self, ranges: &[KeyRange], served: Basis) -> Result<()> {
        for range in ranges { range.check()?; }
        let mut pending = ranges.iter().filter_map(|range| partition_points(range, PENDING)).peekable();
        if pending.peek().is_none() { return Ok(()); }
        // A retained byte cut can predate the current Original's closure.
        let head = self.head();
        if !admission::admits_raw_basis(served.incarnation() == head.basis.incarnation(), served.position(), head.basis.position()) {
            return Err(building());
        }
        let view = self.view(MAIN_BRANCH, At::Exactly(head.basis), Layer::Merged, head.system_time)?;
        for range in pending {
            let read = StoreRead { range, after: None, limit: 1, projection: Projection::Keys, filter: None, reverse: false };
            if !view.store_page_unchecked(&read).map_err(|_| building())?.entries.is_empty() {
                return Err(building());
            }
        }
        let mut floors: Vec<_> = ranges.iter().filter_map(|range| partition_points(range, READY_FROM)).collect();
        floors.sort_unstable_by(|left, right| (&left.start, &left.end).cmp(&(&right.start, &right.end)));
        floors.dedup();
        for range in &floors {
            view.require_closed_store_prefix(range, served)?;
        }
        Ok(())
    }
}

impl BranchView<'_> {
    fn require_closed_store_prefix(&self, range: &KeyRange, served: Basis) -> Result<()> {
        let table = store_table();
        let Some(rows) = self.data.tables.get(&table) else { return Ok(()); };
        for (id, _) in rows.events.range(range.ids(None, false)) {
            let EntityId::Binary(floor) = id else { return Err(building()); };
            let partition = floor.strip_prefix(READY_FROM).filter(|bytes| bytes.len() == 16).ok_or_else(building)?;
            let now = self.cut().system_time;
            let floor = self.row(&table, id, now).ok_or_else(building)?;
            let written = floor.written_basis().ok_or_else(building)?;
            if !admission::covers_closure_floor(written.incarnation() == served.incarnation(), written.position(), served.position()) {
                return Err(building());
            }
            let pointer = receipt_value(floor)?;
            let suffix: &[u8; 56] = pointer.strip_prefix(SURVIVOR_SELECTION)
                .and_then(|suffix| suffix.try_into().ok()).ok_or_else(building)?;
            if suffix[..16] != written.incarnation() || &suffix[40..] != partition {
                return Err(building());
            }
            if !self.matches_survivor_selection(pointer, suffix, written)? { return Err(building()); }
        }
        Ok(())
    }

    fn matches_survivor_selection(&self, pointer: &[u8], suffix: &[u8; 56], written: Basis) -> Result<bool> {
        let table = store_table();
        let now = self.cut().system_time;
        let key = EntityId::Binary(pointer.to_vec());
        let Some(selected) = self.row(&table, &key, now) else { return Ok(false); };
        let receipt = EntityId::Binary([SURVIVOR_REPORT, suffix.as_slice()].concat());
        let Some(receipt) = self.row(&table, &receipt, now) else { return Ok(false); };
        let (observed, digest) = receipt_value(selected)?.split_first_chunk::<8>().ok_or_else(building)?;
        let close = u64::from_be_bytes(suffix[24..32].try_into().expect("Store close version"));
        let hash: [u8; 32] = Sha256::digest(receipt_value(receipt)?).into();
        Ok(admission::authenticates_selected_floor(close, u64::from_be_bytes(*observed), written.position(),
            selected.written_basis() == Some(written), receipt.written_basis() == Some(written), digest == hash.as_slice()))
    }

    pub(super) fn has_exact_survivor_selection(&self, stamp: StoreStamp, ordinal: u64, partition: [u8; 16]) -> Result<bool> {
        let served = self.cut().basis;
        let pointer = survivor_selection_key(served.incarnation(), stamp, ordinal, partition);
        let suffix = pointer.strip_prefix(SURVIVOR_SELECTION).and_then(|bytes| bytes.try_into().ok()).expect("selected receipt suffix");
        let key = EntityId::Binary(pointer.clone());
        let Some(written) = self.row(&store_table(), &key, self.cut().system_time).and_then(|row| row.written_basis()) else {
            return Ok(false);
        };
        Ok(written.incarnation() == served.incarnation() && written <= served
            && self.matches_survivor_selection(&pointer, suffix, written)?)
    }

    pub fn require_closure_ready_for_key(&self, key: &[u8]) -> Result<()> {
        self.require_closure_ready(&KeyRange { start: key.to_vec(), end: Some([key, &[0]].concat()) })
    }

    pub fn require_store_claims_ready(&self, derives: &[::store::derive::Derive]) -> Result<()> {
        use ::store::derive::{DeriveMode, EntryKind};

        for derive in derives {
            if let DeriveMode::Replace { entries, .. } = &derive.mode {
                for entry in entries.iter().filter(|entry| entry.kind == EntryKind::Claim) {
                    self.require_closure_ready_for_key(&entry.identity)?;
                }
            }
        }
        Ok(())
    }

    pub fn require_closure_ready(&self, range: &KeyRange) -> Result<()> {
        self.index.require_store_closure_ready_at(std::slice::from_ref(range), self.cut().basis)
    }
}

fn receipt_value(event: &BranchEvent) -> Result<&[u8]> {
    let image = event.image.as_ref().ok_or_else(building)?;
    if event.valid.lower() != event.cut.system_time || event.valid.upper() != rtdb_types::Timestamp::MAX
        || image.expires_at.is_some() || image.custody_group.is_some() || image.custody_payload.is_some()
    {
        return Err(building());
    }
    value_of(event).map_err(|_| building())
}
