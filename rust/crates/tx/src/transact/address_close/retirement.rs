use ::store::order::prefix_successor;
use rtdb_index::branches::{
    BranchIndex, BranchView,
    store::{KeyRange, Projection, StoreEntry, StoreRead},
};
use rtdb_types::{
    Result,
    rtdb_v1::{At, Basis, Layer, MAIN_BRANCH},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    ADDRESS_CLOSE_ORDINAL_BASE, CLOSED, EPOCH_CLOSE_ROUTES, EPOCH_CLOSE_WINDOW, ClosureRoute, FactClosePolicy,
    LogicalFactId, NativeClosureCoverage, OriginalNativeReadiness, QUEUE, ROOT, StoreStamp, append_position,
    scan::{self, NativeClose, admits_fact_followup}, survivor::partition_routes,
};

mod clock;
use clock::hold_cutoff_ns;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactCloseRetirementRequest {
    pub original: [u8; 16],
    pub source: ClosureRoute,
    pub id: LogicalFactId,
    pub first_micros: i64,
    pub first_version: u64,
    pub first_ordinal: u64,
    pub at: u64,
    pub retire_ns: u64,
}

impl FactCloseRetirementRequest {
    pub fn hold_cutoff_ns(&self, hold_window_micros: i64) -> Option<u64> {
        if self.original == [0; 16] || self.source.world != ROOT || self.first_version == 0
            || self.first_version > self.at || self.first_ordinal < ADDRESS_CLOSE_ORDINAL_BASE
        {
            return None;
        }
        hold_cutoff_ns(self.first_micros, hold_window_micros, self.retire_ns)
    }
}

/// A separate serving settlement for a repeated close of the same Original row.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactCloseFollowup {
    pub first: FactCloseRetirementRequest,
    pub close_micros: i64,
    pub close_version: u64,
    pub close_ordinal: u64,
}

impl FactCloseFollowup {
    pub(super) fn native_readiness(&self, index: &BranchIndex, observed_at: u64, partition: [u8; 16]) -> Result<Option<OriginalNativeReadiness>> {
        let close = &self.first;
        if self.close_ordinal < ADDRESS_CLOSE_ORDINAL_BASE
            || !admits_fact_followup(close.first_version, close.first_micros, self.close_version, self.close_micros, close.at)
        {
            return Ok(None);
        }
        let Some(first) = OriginalFactClose::authenticate_scoped(index, close.clone(), CloseQueues::Custody)? else { return Ok(None); };
        let head = index.head();
        let stamp = StoreStamp { micros: self.close_micros, version: self.close_version };
        let view = index.view(MAIN_BRANCH, At::Exactly(Basis::new(close.original, close.at)), Layer::Merged, head.system_time)?;
        let written = Basis::new(close.original, self.close_version);
        let mut marker = close.source.fact_marker_prefix(&close.id);
        append_position(&mut marker, stamp, self.close_ordinal);
        if exact(&view, marker, written)?.as_deref() != Some(&[][..]) {
            return Ok(None);
        }
        let input = first.input();
        let Some((routes, policy)) = read_fact_occurrence(&view, close, stamp, self.close_ordinal, &input, CloseQueues::Partition(partition))? else { return Ok(None); };
        let roster = OriginalFactClose::route_commitment(&routes);
        let routes = partition_routes(&routes, partition);
        let coverage = scan::authenticate_native_coverage(index, close.original, NativeClose {
            stamp, ordinal: self.close_ordinal, input: &input, routes: &routes, policy: policy.sha256, roster,
        }, Some(first.native_close(&input, first.routes())), observed_at, Some(partition))?;
        Ok(coverage.map(|coverage| OriginalNativeReadiness {
            routes, policy_sha256: policy.sha256, routes_sha256: roster, coverage,
        }))
    }
}

/// The immutable Original control rows as seen at the caller's exact retained cut.
#[derive(Clone, PartialEq, Eq)]
pub struct OriginalFactClose {
    request: FactCloseRetirementRequest,
    policy_sha256: [u8; 32],
    routes: Vec<ClosureRoute>,
    routes_sha256: [u8; 32],
    hold_cutoff_ns: u64,
}

impl OriginalFactClose {
    pub fn request(&self) -> &FactCloseRetirementRequest {
        &self.request
    }

    pub fn policy_sha256(&self) -> [u8; 32] {
        self.policy_sha256
    }

    pub fn hold_cutoff_ns(&self) -> u64 {
        self.hold_cutoff_ns
    }

    pub fn routes(&self) -> &[ClosureRoute] {
        &self.routes
    }

    pub fn routes_sha256(&self) -> [u8; 32] {
        self.routes_sha256
    }

    pub fn native_coverage(&self, index: &BranchIndex) -> Result<Option<NativeClosureCoverage>> {
        self.native_coverage_at(index, index.head().basis.position())
    }

    pub(super) fn native_coverage_at(&self, index: &BranchIndex, observed_at: u64) -> Result<Option<NativeClosureCoverage>> {
        scan::authenticate_native_coverage(index, self.request.original, self.native_close(&self.input(), &self.routes), None, observed_at, None)
    }

    pub(super) fn native_partition_coverage(&self, index: &BranchIndex, observed_at: u64, partition: [u8; 16], routes: &[ClosureRoute]) -> Result<Option<NativeClosureCoverage>> {
        scan::authenticate_native_coverage(index, self.request.original, self.native_close(&self.input(), routes), None, observed_at, Some(partition))
    }

    fn input(&self) -> Vec<u8> {
        [self.request.source.queue_source().as_slice(), self.request.id.0.as_bytes()].concat()
    }

    fn native_close<'a>(&self, input: &'a [u8], routes: &'a [ClosureRoute]) -> NativeClose<'a> {
        NativeClose {
            stamp: StoreStamp { micros: self.request.first_micros, version: self.request.first_version },
            ordinal: self.request.first_ordinal, input, routes,
            policy: self.policy_sha256, roster: self.routes_sha256,
        }
    }

    /// The caller validates the canonical route order before hashing it.
    pub fn route_commitment(routes: &[ClosureRoute]) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"bijection.owned.fact-close-routes.v1\0");
        for route in routes {
            hash.update(route.queue_source());
        }
        hash.finalize().into()
    }

    pub fn authenticate(
        index: &BranchIndex,
        request: FactCloseRetirementRequest,
    ) -> Result<Option<Self>> {
        Self::authenticate_scoped(index, request, CloseQueues::All)
    }

    pub(super) fn authenticate_scoped(
        index: &BranchIndex, request: FactCloseRetirementRequest, queues: CloseQueues,
    ) -> Result<Option<Self>> {
        let head = index.head();
        if request.original != head.basis.incarnation()
            || request.source.world != ROOT
            || request.first_version == 0
            || request.first_version > request.at
            || request.at > head.basis.position()
            || request.first_ordinal < ADDRESS_CLOSE_ORDINAL_BASE
        {
            return Ok(None);
        }
        index.require_local_custody()?;
        let basis = Basis::new(request.original, request.at);
        let written = Basis::new(request.original, request.first_version);
        let view = index.view(
            MAIN_BRANCH,
            At::Exactly(basis),
            Layer::Merged,
            head.system_time,
        )?;
        let stamp = StoreStamp {
            micros: request.first_micros,
            version: request.first_version,
        };
        let ordinal = request.first_ordinal;
        let marker_prefix = request.source.fact_marker_prefix(&request.id);
        let mut marker_key = marker_prefix.clone();
        append_position(&mut marker_key, stamp, ordinal);
        let Some(marker) = first(
            &view,
            KeyRange {
                end: prefix_successor(&marker_prefix),
                start: marker_prefix,
            },
        )?
        else {
            return Ok(None);
        };
        if marker.key != marker_key
            || marker.written != written
            || marker.value.as_deref() != Some(&[][..])
        {
            return Ok(None);
        }

        let input = [
            request.source.queue_source().as_slice(),
            request.id.0.as_bytes(),
        ].concat();
        let Some((routes, policy)) = read_fact_occurrence(&view, &request, stamp, ordinal, &input, queues)? else { return Ok(None); };
        let Some(hold_cutoff_ns) = hold_cutoff_ns(stamp.micros, policy.hold_window_micros, request.retire_ns)
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            request,
            policy_sha256: policy.sha256,
            routes_sha256: Self::route_commitment(&routes),
            routes,
            hold_cutoff_ns,
        }))
    }
}

struct ReadFactPolicy {
    hold_window_micros: i64,
    sha256: [u8; 32],
}

fn read_fact_occurrence(
    view: &BranchView<'_>, request: &FactCloseRetirementRequest, stamp: StoreStamp, ordinal: u64, input: &[u8],
    queues: CloseQueues,
) -> Result<Option<(Vec<ClosureRoute>, ReadFactPolicy)>> {
    let written = Basis::new(request.original, stamp.version);
    let mut roster_key = request.source.fact_routes_prefix(&request.id);
    append_position(&mut roster_key, stamp, ordinal);
    let Some(roster_bytes) = exact(view, roster_key, written)? else { return Ok(None); };
    let Some(routes) = request.source.decode_route_vector(&roster_bytes) else { return Ok(None); };
    if !queues.authenticates(view, written, stamp, ordinal, input, &routes)? { return Ok(None); }
    let mut policy_key = request.source.fact_policy_prefix(&request.id);
    append_position(&mut policy_key, stamp, ordinal);
    let Some(policy_bytes) = exact(view, policy_key, written)? else { return Ok(None); };
    let policy = FactClosePolicy::decode(&policy_bytes)?;
    if policy.audit.is_none() {
        return Ok(None);
    }
    let mut hash = Sha256::new();
    hash.update(b"bijection.owned.fact-close-policy.v1\0");
    hash.update(policy_bytes);
    Ok(Some((routes, ReadFactPolicy { hold_window_micros: policy.hold_window_micros, sha256: hash.finalize().into() })))
}

#[derive(Clone, Copy)]
pub(super) enum CloseQueues {
    All,
    Partition([u8; 16]),
    Custody,
}

impl CloseQueues {
    fn authenticates(self, view: &BranchView<'_>, written: Basis, stamp: StoreStamp, ordinal: u64,
        input: &[u8], routes: &[ClosureRoute],
    ) -> Result<bool> {
        if matches!(self, Self::Custody) { return Ok(true); }
        let mut selected = false;
        for route in routes {
            if matches!(self, Self::Partition(partition) if route.partition != partition) { continue; }
            selected = true;
            let mut queue_key = route.namespace_at_relation(QUEUE);
            append_position(&mut queue_key, stamp, ordinal);
            if exact(view, queue_key, written)?.as_deref() != Some(input) { return Ok(false); }
        }
        Ok(selected)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochCloseRetirementRequest {
    pub original: [u8; 16],
    pub source: ClosureRoute,
    pub family_token: [u8; 32],
    pub epoch: u64,
    pub close_micros: i64,
    pub close_version: u64,
    pub close_ordinal: u64,
    pub hold_window_micros: i64,
    pub at: u64,
    pub retire_ns: u64,
}

/// Commitments the Original close must have ordered. These describe the
/// requested profile. A Store read or the enrolled provider authenticates it.
pub struct EpochRetirementProfile {
    pub policy_sha256: [u8; 32],
    pub routes_sha256: [u8; 32],
    pub hold_cutoff_ns: u64,
}

impl EpochCloseRetirementRequest {
    fn window_value(&self, stamp: StoreStamp) -> Vec<u8> {
        [stamp.encode().as_slice(), &self.close_ordinal.to_be_bytes(),
            &self.source.relation, &self.hold_window_micros.to_be_bytes()].concat()
    }

    fn commitments(window: &[u8], routes: &[u8], hold_cutoff_ns: u64) -> EpochRetirementProfile {
        let mut policy = Sha256::new();
        policy.update(b"bijection.owned.address-close-window.v1\0");
        policy.update(window);
        let mut roster = Sha256::new();
        roster.update(b"bijection.owned.address-close-routes.v1\0");
        roster.update(routes);
        EpochRetirementProfile { policy_sha256: policy.finalize().into(), routes_sha256: roster.finalize().into(), hold_cutoff_ns }
    }

    pub fn describe_retirement(&self, routes: &[ClosureRoute]) -> Option<EpochRetirementProfile> {
        if self.original == [0; 16] || self.source.world != ROOT || self.close_version == 0
            || self.close_version > self.at || self.close_ordinal < ADDRESS_CLOSE_ORDINAL_BASE
            || routes.len() > 256 || routes.windows(2).any(|pair| pair[0] >= pair[1])
            || routes.binary_search(&self.source).is_err()
        {
            return None;
        }
        let cutoff = hold_cutoff_ns(self.close_micros, self.hold_window_micros, self.retire_ns)?;
        let stamp = StoreStamp { micros: self.close_micros, version: self.close_version };
        let window = self.window_value(stamp);
        let roster = self.source.encode_close_routes(stamp, self.close_ordinal, routes);
        Some(Self::commitments(&window, &roster, cutoff))
    }
}

/// The mask, source queue and hold window of one ordered Original epoch.
#[derive(Clone, PartialEq, Eq)]
pub struct OriginalEpochClose {
    request: EpochCloseRetirementRequest,
    policy_sha256: [u8; 32],
    hold_cutoff_ns: u64,
    routes: Vec<ClosureRoute>,
    routes_sha256: [u8; 32],
}

impl OriginalEpochClose {
    pub fn request(&self) -> &EpochCloseRetirementRequest {
        &self.request
    }

    pub fn policy_sha256(&self) -> [u8; 32] {
        self.policy_sha256
    }

    pub fn hold_cutoff_ns(&self) -> u64 {
        self.hold_cutoff_ns
    }

    pub fn routes(&self) -> &[ClosureRoute] {
        &self.routes
    }

    pub fn routes_sha256(&self) -> [u8; 32] {
        self.routes_sha256
    }

    pub fn native_coverage(&self, index: &BranchIndex) -> Result<Option<NativeClosureCoverage>> {
        self.native_coverage_at(index, index.head().basis.position())
    }

    pub(super) fn native_coverage_at(&self, index: &BranchIndex, observed_at: u64) -> Result<Option<NativeClosureCoverage>> {
        self.coverage(index, observed_at, &self.routes, None)
    }

    pub(super) fn native_partition_coverage(&self, index: &BranchIndex, observed_at: u64, partition: [u8; 16], routes: &[ClosureRoute]) -> Result<Option<NativeClosureCoverage>> {
        self.coverage(index, observed_at, routes, Some(partition))
    }

    fn coverage(&self, index: &BranchIndex, observed_at: u64, routes: &[ClosureRoute], partition: Option<[u8; 16]>) -> Result<Option<NativeClosureCoverage>> {
        let close = &self.request;
        let stamp = StoreStamp { micros: close.close_micros, version: close.close_version };
        let input = [close.source.queue_source().as_slice(), &close.family_token, &close.epoch.to_be_bytes()].concat();
        scan::authenticate_native_coverage(index, close.original, NativeClose {
            stamp, ordinal: close.close_ordinal, input: &input, routes,
            policy: self.policy_sha256, roster: self.routes_sha256,
        }, None, observed_at, partition)
    }

    pub fn authenticate(index: &BranchIndex, request: EpochCloseRetirementRequest) -> Result<Option<Self>> {
        Self::authenticate_scoped(index, request, CloseQueues::All)
    }

    pub(super) fn authenticate_scoped(index: &BranchIndex, request: EpochCloseRetirementRequest, queues: CloseQueues) -> Result<Option<Self>> {
        let head = index.head();
        if request.original != head.basis.incarnation()
            || request.source.world != ROOT
            || request.close_version == 0
            || request.close_version > request.at
            || request.at > head.basis.position()
            || request.close_ordinal < ADDRESS_CLOSE_ORDINAL_BASE
        {
            return Ok(None);
        }
        let Some(hold_cutoff_ns) = hold_cutoff_ns(request.close_micros, request.hold_window_micros, request.retire_ns) else {
            return Ok(None);
        };
        index.require_local_custody()?;
        let basis = Basis::new(request.original, request.at);
        let written = Basis::new(request.original, request.close_version);
        let view = index.view(MAIN_BRANCH, At::Exactly(basis), Layer::Merged, head.system_time)?;
        let stamp = StoreStamp { micros: request.close_micros, version: request.close_version };
        let position = stamp.encode();
        let epoch = request.epoch.to_be_bytes();

        let mask_key = request.source.address_key(CLOSED, &request.family_token, &epoch);
        if exact(&view, mask_key, written)?.as_deref() != Some(position.as_slice()) {
            return Ok(None);
        }
        let route_key = request.source.address_key(EPOCH_CLOSE_ROUTES, &request.family_token, &epoch);
        let Some(route_bytes) = exact(&view, route_key, written)? else { return Ok(None); };
        let Some(routes) = request.source.decode_close_routes(stamp, request.close_ordinal, &route_bytes) else {
            return Ok(None);
        };
        let input = [request.source.queue_source().as_slice(), &request.family_token, &epoch].concat();
        if !queues.authenticates(&view, written, stamp, request.close_ordinal, &input, &routes)? { return Ok(None); }
        let window_key = request.source.address_key(EPOCH_CLOSE_WINDOW, &request.family_token, &epoch);
        let window = request.window_value(stamp);
        if exact(&view, window_key, written)?.as_deref() != Some(window.as_slice()) {
            return Ok(None);
        }
        let profile = EpochCloseRetirementRequest::commitments(&window, &route_bytes, hold_cutoff_ns);
        Ok(Some(Self { request, policy_sha256: profile.policy_sha256, hold_cutoff_ns, routes, routes_sha256: profile.routes_sha256 }))
    }
}

fn first(view: &BranchView<'_>, range: KeyRange) -> Result<Option<StoreEntry>> {
    Ok(view
        .store_page(&StoreRead {
            range,
            after: None,
            limit: 1,
            projection: Projection::Values,
            filter: None,
            reverse: false,
        })?
        .entries
        .into_iter()
        .next())
}

fn exact(view: &BranchView<'_>, key: Vec<u8>, written: Basis) -> Result<Option<Vec<u8>>> {
    let range = KeyRange {
        start: key.clone(),
        end: Some([key.as_slice(), &[0]].concat()),
    };
    Ok(first(view, range)?
        .filter(|entry| entry.key == key && entry.written == written)
        .and_then(|entry| entry.value))
}
