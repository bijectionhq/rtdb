//! The R79 placed verifier of a reply's cut evidence (R79 §3.3, §3.5, §5): what a client checks, from the reply alone, with no
//! writer epoch and without asking any node.
//!
//! **Where it lives.** Only here: the shard runtime certifies its own cuts with [`verify`], and every wire client reaches it
//! through the installed cut verifier ([`crate::PlacedCutVerifier`]). Base crates hold a certificate opaque
//! ([`PlacedEvidence`]) and never open it; the single-log and embedded judge stays in `rtdb_history::certificate`.
//!
//! **What it checks** (R79 §3.3, step by step; any failure is [`Invalid`], answered as `rtdb.shard/certificate-invalid`):
//! 1. The judge `J`: a home Mark frame of `D` under its Exact seal, `CONTROL/Mark` over the fold's digest, its version the
//!    fold's `w`, and `v ≤ w`.
//! 2. Tenure and incarnation: `J`'s home epoch at or above the client's floor, its incarnation the client's, `v` in no
//!    undone interval, and a known declared loss respected.
//! 3. Membership (CR1): the trail entry `E_v` in force at `v`, each selected table classified under `E_v`, the placement
//!    range proof tiling every cell window, and the owners exactly `{home}` ∪ the shards that meet a window.
//! 4. Completeness (CR2, by lemma L-V5) and identity (CR3): each owner sealed at `u` with `min(last_grant, v) ≤ u ≤ J.w`,
//!    or fenced at or past that bound; a non-home owner's epoch and database judged by the row in force at `u`, its
//!    segment at its log position under `J`'s segment index, and its home epoch by the tenure table at `u` (CR4). Home is
//!    judged against no epoch and no segment index.
//!    A committed judge time covers every opened owner's committed time (R87 §2.13.1).
//! 5. By kind: a head read at or above the client's head watermark; a feed page crossing no trail leaf affecting its selection; an
//!    acknowledgement's commit frame among the verified owners (an `Xact` control opening for a cross-owner commit).
//! 6. Only then are the client's monotone floor, watermark and known loss raised.
//!
//! Single-log evidence (CR5) is the anchor frame at `v` under its Exact seal, which must not carry `PLACED`: a placed
//! database's answer never reaches a client as single-log evidence.

use crate::XactOpening;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_adapter_api::evidence::certificate::AckVerdict;
use rtdb_history::certificate::{
    AckCommit, CachedPage, ClientState, Invalid, KnownLoss, OwnerIdentity, PageSequence, ReadKind,
    SINGLE_LOG_TILE, Selection, Verified, VerifiedBoundary, VerifiedOwnerPage,
};
use rtdb_history::evidence::{CarriedVersionCut, EvidenceTag, PlacedEvidence};
use rtdb_history::frame_header::{ControlKind, FrameStream};
use rtdb_history::mark_fold::{FoldLeaf, MarkFold, OwnerRow, PlacementLeaf, TenureRow, TrailKind, TrailLeaf, UndoneLeaf, tree_of};
use crate::SegmentEntry;
use rtdb_history::merkle::TreeRoot;
use rtdb_value::{cell::CellRange, coord::Lsn as HomeLsn, timestamp::Timestamp};

use crate::frame::{AdmittedFrame, admit_continuing};
use crate::mark::HomeProof;
use crate::proof::{
    OwnerEvidence, OwnerProof, PlacementProof, ProvenRow, SealedOwner, SegmentProof, TableClass, TimeWitness, TrailProof,
};

/// The certificate of a cut on a placed database (R79 §3.3), as the wire's `CutCertificate` decodes.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Certificate {
    pub version: u64,
    pub judge: HomeProof,
    pub at_version: TrailProof,
    pub tables: Vec<TableClass>,
    /// `None` exactly where no selected table is placed under `E_v`.
    pub placement: Option<PlacementProof>,
    /// One per owner, by shard, home first.
    pub owners: Vec<OwnerProof>,
    /// Every retained undone interval, which the verifier hashes to the fold's `undone` root.
    pub undone: Vec<UndoneLeaf>,
}

impl Certificate {
    /// The one constructor of the opaque carrier of a certificate: its JSON encoding, the bytes every persisted slot already
    /// holds.
    pub fn evidence(&self) -> Result<PlacedEvidence, Invalid> {
        Ok(PlacedEvidence::framed(EvidenceTag::CUT_CERTIFICATE, serde_json::to_vec(self).map_err(|_| Invalid::Malformed)?))
    }

    /// The one opener of a carried certificate, used only where a placed field is inspected. A carrier that is not a
    /// certificate, or does not decode as one, is [`Invalid::Malformed`] (SHARD decision 1: refused at admission).
    pub fn open(evidence: &PlacedEvidence) -> Result<Self, Invalid> {
        if evidence.tag() != EvidenceTag::CUT_CERTIFICATE { return Err(Invalid::Malformed); }
        serde_json::from_slice(evidence.bytes()).map_err(|_| Invalid::Malformed)
    }
}

/// The roster shipped only on an evidenced, zero-query head refresh.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AckRoster {
    pub owners: Vec<OwnerRow>,
    pub segments: Vec<SegmentEntry>,
    pub tenures: Vec<TenureRow>,
    pub trail: TrailProof,
    pub historical: Vec<Vec<OwnerRow>>,
}

/// A roster authenticated under its certificate's Mark: the cache an Exact acknowledgement is judged under.
#[derive(Clone, Debug)]
pub struct VerifiedAckRoster {
    database: [u8; 16],
    fold: MarkFold,
    roster: AckRoster,
    undone: Vec<UndoneLeaf>,
}

impl AckRoster {
    /// The opaque carrier of a roster, constructed only beside its verifier.
    pub fn evidence(&self) -> Result<PlacedEvidence, Invalid> {
        Ok(PlacedEvidence::framed(EvidenceTag::ACK_ROSTER, serde_json::to_vec(self).map_err(|_| Invalid::Malformed)?))
    }

    pub fn open(evidence: &PlacedEvidence) -> Result<Self, Invalid> {
        if evidence.tag() != EvidenceTag::ACK_ROSTER { return Err(Invalid::Malformed); }
        serde_json::from_slice(evidence.bytes()).map_err(|_| Invalid::Malformed)
    }

    pub fn verify(
        self, certificate: &Certificate, database: [u8; 16], v: u64, state: &mut ClientState,
    ) -> Result<VerifiedAckRoster, Invalid> {
        let fold = &certificate.judge.fold;
        let trail_hashes: Vec<_> = self.trail.leaves.iter().map(FoldLeaf::leaf).collect();
        if self.trail.leaves.len() != self.historical.len()
            || self.trail.proof.first.checked_add(trail_hashes.len() as u64) != Some(fold.trail.size())
            || !self.trail.proof.verifies(&trail_hashes, &fold.trail.tree_root())
            || self.trail.leaves.windows(2).any(|pair| pair[0].version >= pair[1].version)
            || self.trail.leaves.iter().zip(&self.historical).any(|(step, rows)| tree_of(rows) != step.owners)
            || tree_of(&self.owners) != fold.owners || tree_of(&self.segments) != fold.segments
            || tree_of(&self.tenures) != fold.tenures
        {
            return Err(Invalid::Ack);
        }
        verify(certificate, database, v, &Selection::default(), &ReadKind::Head, state)?;
        Ok(VerifiedAckRoster { database, fold: fold.clone(), roster: self, undone: certificate.undone.clone() })
    }
}

/// Checks a placed Exact acknowledgement's actual frame under a verified roster. Lack of coverage is provisional.
pub(crate) fn verify_placed_ack(
    database: [u8; 16], v: u64, frame: &AdmittedFrame, cache: Option<&VerifiedAckRoster>, state: &mut ClientState,
) -> Result<AckVerdict, Invalid> {
    let Some(cache) = cache.filter(|cache| cache.database == database && cache.fold.w >= frame.version
        && cache.fold.w >= state.w_cache && cache.fold.home_epoch >= state.home_epoch_floor
        && cache.fold.incarnation.marker_position() == state.incarnation_lsn)
    else { return Ok(AckVerdict::Provisional) };
    if !frame.placed() || v < cache.fold.placed_from {
        return Err(Invalid::Downgrade);
    }
    if cache.undone.iter().any(|interval| interval.holds(v)) { return Err(Invalid::Undone); }
    if state.known_loss.is_some_and(|loss| v > loss.c0 && cache.fold.w < loss.declared_at) {
        return Err(Invalid::Loss);
    }
    match frame.stream() {
        FrameStream::Control => return Err(Invalid::Ack),
        FrameStream::Home => {
            if frame.database != database { return Err(Invalid::Identity); }
        }
        FrameStream::Shard { shard, epoch, home_epoch } => {
            let shard = shard.get();
            let current = cache.roster.owners.iter().find(|row| row.shard == shard);
            let row = match current {
                Some(row) if frame.version >= row.epoch_from => Some(row),
                _ => cache.roster.trail.leaves.iter().zip(&cache.roster.historical).rev()
                    .find(|(step, _)| step.version <= frame.version)
                    .and_then(|(_, rows)| rows.iter().find(|row| row.shard == shard)),
            };
            let Some(row) = row else { return Ok(AckVerdict::Provisional) };
            if (row.epoch, row.database) != (epoch, frame.database) {
                return Ok(AckVerdict::Contradiction(Invalid::Identity));
            }
            let segments = &cache.roster.segments;
            let index = segments.partition_point(|entry| entry.key() <= (shard, epoch, frame.at));
            let Some(entry) = index.checked_sub(1).map(|index| &segments[index])
                .filter(|entry| (entry.shard, entry.epoch) == (shard, epoch))
            else { return Ok(AckVerdict::Provisional) };
            if entry.segment != frame.segment || entry.genesis_digest != frame.genesis_digest {
                return Ok(AckVerdict::Contradiction(Invalid::Segment));
            }
            if !cache.roster.tenures.iter().any(|row| row.admits(home_epoch, frame.version)) {
                return Err(Invalid::HomeEpoch);
            }
        }
    }
    state.head_watermark = state.head_watermark.max(v);
    Ok(AckVerdict::Verified)
}

/// The certificate of the page an adjacent page cites by digest, opened from the client's opaque page cache.
pub fn reuse_page(
    state: &ClientState, digest: [u8; 32], database: [u8; 16], version: u64, kind: &ReadKind,
) -> Result<Certificate, Invalid> {
    let cached = state.page_certificate.as_deref().ok_or(Invalid::Reuse)?;
    let prior = Certificate::open(&cached.certificate)?;
    let adjacent = match (&cached.sequence, kind) {
        (PageSequence::Scan(window), ReadKind::ScanPage { covered_from }) =>
            version == prior.version && window.end == Some(*covered_from),
        (PageSequence::Feed, ReadKind::Feed { after }) => *after == prior.version && *after <= version,
        (PageSequence::OwnerFeed(ship), ReadKind::PlacedOwnerPage { after, owner, .. }) =>
            ship == owner && *after == prior.version && *after < version,
        _ => false,
    };
    if cached.digest != digest || cached.database != database || !adjacent || !prior.same_page_leaf(version) {
        return Err(Invalid::Reuse);
    }
    Ok(prior)
}

impl Certificate {
    /// Whether this opening proves the same indexed trail leaf at both cuts.
    pub fn same_page_leaf(&self, version: u64) -> bool {
        if version > self.judge.fold.w {
            return false;
        }
        let run = &self.at_version;
        let at = run.leaves.partition_point(|entry| entry.version <= self.version);
        if at == 0 || at != run.leaves.partition_point(|entry| entry.version <= version) {
            return false;
        }
        run.leaves.get(at).is_some() || run.proof.end(run.leaves.len()) == Some(self.judge.fold.trail.size())
    }
}

/// Verifies a page, then makes its authenticated opening available to the following page.
pub fn verify_and_remember_page(
    certificate: Certificate, digest: [u8; 32], database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind,
    state: &mut ClientState,
) -> Result<Verified, Invalid> {
    let sequence = match kind {
        ReadKind::ScanPage { .. } => Some(PageSequence::Scan(selection.windows[0])),
        ReadKind::Feed { .. } => Some(PageSequence::Feed),
        ReadKind::PlacedOwnerPage { owner, .. } => Some(PageSequence::OwnerFeed(*owner)),
        _ => None,
    };
    // Carried before verifying, so the client state is raised only once every step has succeeded.
    let cached = sequence.map(|sequence| certificate.evidence().map(|certificate| CachedPage { digest, database, sequence, certificate }))
        .transpose()?;
    let verified = verify(&certificate, database, v, selection, kind, state)?;
    state.page_certificate = cached.map(Arc::new);
    Ok(verified)
}

/// A full-coverage certificate naming a database version independently of every owner log position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CertifiedVersionCut {
    basis: rtdb_value::coord::Cut,
    certificate: Box<Certificate>,
}

impl CertifiedVersionCut {
    /// Checks the proof in its stated incarnation. An operation must still authenticate the Mark against
    /// the parent's log and check the cut in the parent's current incarnation before acting on it.
    pub fn admit(basis: rtdb_value::coord::Cut, certificate: Certificate) -> Result<Self, Invalid> {
        let selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
        let mut state = ClientState { incarnation_lsn: certificate.judge.fold.incarnation.marker_position(), ..Default::default() };
        verify(&certificate, basis.database_id(), basis.version().0, &selection, &ReadKind::Coverage, &mut state)?;
        Ok(Self { basis, certificate: Box::new(certificate) })
    }

    pub fn basis(&self) -> rtdb_value::coord::Cut { self.basis }

    pub fn certificate(&self) -> &Certificate { &self.certificate }

    pub fn incarnation_lsn(&self) -> HomeLsn {
        self.certificate.judge.fold.incarnation.marker_position()
    }

    /// The base carrier of this admitted cut, encoded byte for byte as the cut itself.
    pub fn carried(&self) -> Result<CarriedVersionCut, Invalid> {
        Ok(CarriedVersionCut::carried(self.basis, self.certificate.evidence()?))
    }
}

/// The version and incarnation a carried certificate names, read where base asks the placed runtime (SHARD decision 3:
/// base never opens a placed certificate). Malformed content is refused typed (SHARD decision 1).
pub fn certified_cut(evidence: &PlacedEvidence) -> Result<(u64, HomeLsn), Invalid> {
    let certificate = Certificate::open(evidence)?;
    Ok((certificate.version, certificate.judge.fold.incarnation.marker_position()))
}

/// Verifies `certificate` for a reply at `v` on `database` (R79 §3.3), raising `state` only on success.
pub fn verify(
    certificate: &Certificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Verified, Invalid> {
    // 1. The judge.
    let fold = &certificate.judge.fold;
    let judge_time = certificate.judge.authenticated_mark(database)?.time();
    if certificate.version != v || v > fold.w {
        return Err(Invalid::Judge);
    }

    // 2. Tenure, incarnation, undone intervals and a known loss.
    if state.single_log_high >= fold.placed_from {
        return Err(Invalid::Downgrade);
    }
    if state.placed_from.is_some_and(|first| first != fold.placed_from) {
        return Err(Invalid::Membership);
    }
    if fold.home_epoch < state.home_epoch_floor {
        return Err(Invalid::Tenure);
    }
    if fold.incarnation.marker_position() != state.incarnation_lsn {
        return Err(Invalid::Incarnation);
    }
    if tree_of(&certificate.undone) != fold.undone || certificate.undone.iter().any(|interval| interval.holds(v)) {
        return Err(Invalid::Undone);
    }
    if state.known_loss.is_some_and(|loss| v > loss.c0 && fold.w < loss.declared_at) {
        return Err(Invalid::Loss);
    }

    // 3. Membership.
    let trail = fold.trail.tree_root();
    if v < fold.placed_from {
        return Err(Invalid::Membership);
    }
    let e_v = match kind {
        ReadKind::Feed { after } | ReadKind::PlacedOwnerPage { after, .. } =>
            feed_entry(&certificate.at_version, &trail, v, *after)?,
        _ => in_force(&certificate.at_version, &trail, v).ok_or(Invalid::Membership)?,
    };
    match kind {
        ReadKind::Feed { after } | ReadKind::PlacedOwnerPage { after, .. }
            if *after < fold.placed_from => return Err(Invalid::Feed),
        ReadKind::FeedBoundary { after } if *after < fold.placed_from
            && (v != fold.placed_from || e_v.kind != TrailKind::Place) => return Err(Invalid::Feed),
        _ => {}
    }
    let selected = selection.tables.iter().copied().collect::<BTreeSet<_>>();
    if certificate.tables.len() != selected.len() {
        return Err(Invalid::Tables);
    }
    let covers_all = matches!(kind, ReadKind::Coverage);
    if covers_all && (!selection.tables.is_empty() || selection.windows != [CellRange::ALL]) {
        return Err(Invalid::Placement);
    }
    let mut placed_any = covers_all;
    for oid in &selected {
        let class = certificate.tables.iter().find(|class| class.oid == *oid).ok_or(Invalid::Tables)?;
        placed_any |= classify(class, &e_v.tables).ok_or(Invalid::Tables)?;
    }
    let (mut owners, mut owner_windows) = match (&certificate.placement, placed_any) {
        (None, false) => (BTreeSet::new(), Vec::new()),
        (Some(placement), true) => tile(placement, &e_v.placement, &selection.windows).ok_or(Invalid::Placement)?,
        _ => return Err(Invalid::Placement),
    };
    if let ReadKind::ScanPage { covered_from } = kind {
        let [window] = selection.windows.as_slice() else { return Err(Invalid::ScanWindow) };
        if selected.len() != 1 || window.start != *covered_from || u128::from(window.start) >= window.end_wide() {
            return Err(Invalid::ScanWindow);
        }
        if !placed_any {
            owner_windows.push(PlacementLeaf { start: window.start, end: window.end, shard: SINGLE_LOG_TILE.shard });
        }
    }
    if let ReadKind::PlacedOwnerPage { owner, .. } = kind
        && (selected.len() != 1 || selection.windows.len() != 1 || owners.len() != 1 || !owners.contains(owner))
    {
        return Err(Invalid::Owners);
    }
    owners.insert(0);
    let shards = certificate.owners.iter().map(|owner| owner.at_v.row.shard).collect::<Vec<_>>();
    if shards != owners.iter().copied().collect::<Vec<_>>() {
        return Err(Invalid::Owners);
    }
    // Home's identity is its genesis naming `D` (step 4's carve-out), not its row's database field, which the placement
    // fold does not know.
    for owner in &certificate.owners {
        let shard = owner.at_v.row.shard;
        if owner.at_j.row.shard != shard || !proves(&owner.at_v, &e_v.owners) || !proves(&owner.at_j, &fold.owners) {
            return Err(Invalid::Owners);
        }
    }

    // 4. Completeness (L-V5) and identity.
    let mut frames = BTreeMap::new();
    for owner in &certificate.owners {
        let row = owner.at_j.row;
        let owed = row.last_grant.min(v);
        match &owner.evidence {
            OwnerEvidence::Fenced => {
                // R87 X.36, X.36.1: the judge's rows answer only through its certified cut, so a fence the fold reached above
                // `w` (where a holder's terminal may still be owed) proves nothing.
                if row.fenced_through < owed || row.fenced_through > fold.w {
                    return Err(Invalid::Incomplete);
                }
            }
            OwnerEvidence::Sealed(sealed) => {
                let frame = admit_continuing(&sealed.frame)?;
                if frame.version < owed || frame.version > fold.w {
                    return Err(Invalid::Incomplete);
                }
                if judge_time.zip(frame.time()).is_some_and(|(judge, owner)| judge < owner) {
                    return Err(Invalid::Judge);
                }
                if row.shard == 0 {
                    home_frame(&frame, sealed, database)?;
                } else {
                    owner_frame(&frame, sealed, &row, fold, &trail)?;
                }
                frames.insert(row.shard, frame);
            }
        }
    }

    // 5. By kind.
    let mut owner_page = None;
    match kind {
        ReadKind::OwnerPage { .. } => return Err(Invalid::Downgrade),
        ReadKind::Head if v < state.head_watermark => return Err(Invalid::Head),
        ReadKind::FeedBoundary { after } if after.checked_add(1) != Some(v) || e_v.version != v => return Err(Invalid::Feed),
        ReadKind::FeedBoundary { after } if v == fold.placed_from && certificate.undone.iter().any(|interval| interval.holds(*after)) =>
            return Err(Invalid::Undone),
        ReadKind::PlacedOwnerPage { after, owner, witness } => {
            if *after > v {
                return Err(Invalid::Feed);
            }
            let proof = certificate.owners.iter().find(|proof| proof.at_v.row.shard == *owner).ok_or(Invalid::Owners)?;
            let witness = witness.as_ref().map(TimeWitness::open).transpose()?;
            let time = verify_placed_time_witness(certificate, proof, frames.get(owner), judge_time, database, v, witness.as_ref())?;
            owner_page = Some(VerifiedOwnerPage { owner: *owner, epoch: proof.at_v.row.epoch, time });
        }
        ReadKind::Exact if !frames.values().any(|frame| frame.version == v) => return Err(Invalid::Incomplete),
        ReadKind::Ack(AckCommit::Single { shard }) if frames.get(shard).is_none_or(|frame| frame.version != v) => return Err(Invalid::Ack),
        ReadKind::Ack(AckCommit::Cross { coordinator, participants }) => {
            let opening = XactOpening { version: v, coordinator: *coordinator, participants: participants.clone() };
            if !frames.get(coordinator).is_some_and(|frame| frame.opens_xact(&opening, v)) {
                return Err(Invalid::Ack);
            }
        }
        ReadKind::Head | ReadKind::Pinned | ReadKind::Exact | ReadKind::Coverage | ReadKind::ScanPage { .. } | ReadKind::Feed { .. } | ReadKind::FeedBoundary { .. }
            | ReadKind::Ack(AckCommit::Single { .. }) => {}
    }

    // 6. Only now raise what the client keeps.
    state.home_epoch_floor = state.home_epoch_floor.max(fold.home_epoch);
    if matches!(kind, ReadKind::Head | ReadKind::Ack(_)) {
        state.head_watermark = state.head_watermark.max(v);
    }
    if let Some(restoring) = fold.restoring
        && state.known_loss.is_none_or(|known| restoring.c0 < known.c0)
    {
        state.known_loss = Some(KnownLoss { c0: restoring.c0, declared_at: restoring.declared_at });
    }
    state.w_cache = state.w_cache.max(fold.w);
    state.placed_from = Some(fold.placed_from);
    let (feed_after, boundary) = match kind {
        ReadKind::FeedBoundary { after } =>
            (Some(*after), Some(VerifiedBoundary {
                version: e_v.version,
                kind: e_v.kind,
                first_placement: e_v.version == fold.placed_from && e_v.kind == TrailKind::Place,
            })),
        ReadKind::Feed { after } | ReadKind::PlacedOwnerPage { after, .. } => (Some(*after), None),
        _ => (None, None),
    };
    let rows = certificate.owners.iter().map(|proof| {
        let row = proof.at_v.row;
        OwnerIdentity {
            shard: row.shard,
            database: if row.shard == 0 { database } else { row.database },
            epoch: row.epoch,
            epoch_from: row.epoch_from,
            fenced_through: row.fenced_through,
        }
    }).collect();
    let owner_leaves = certificate.placement.iter().flat_map(|proof| &proof.leaves).copied().filter(|leaf| {
        let cells = CellRange { start: leaf.start, end: leaf.end };
        selection.windows.iter().any(|window| cells.overlaps(window))
    }).collect();
    Ok(Verified {
        database, version: v, placed_from: fold.placed_from, incarnation_lsn: fold.incarnation.marker_position(),
        undone: certificate.undone.clone(), feed_after, boundary, rows,
        w: fold.w, home_epoch: fold.home_epoch, judge_time, owners: owners.into_iter().collect(), owner_windows, owner_leaves, owner_page,
    })
}

fn verify_placed_time_witness(
    certificate: &Certificate, proof: &OwnerProof, complete: Option<&AdmittedFrame>, judge_time: Option<Timestamp>,
    database: [u8; 16], through: u64, witness: Option<&TimeWitness>,
) -> Result<Option<Timestamp>, Invalid> {
    let fold = &certificate.judge.fold;
    let row = &proof.at_j.row;
    match witness {
        None => Ok(None),
        Some(TimeWitness::Judge) => {
            if through != fold.w || !complete.is_some_and(|frame| frame.version >= row.last_grant) {
                return Err(Invalid::Judge);
            }
            judge_time.map(Some).ok_or(Invalid::Judge)
        }
        Some(TimeWitness::OwnerFrame(sealed)) => {
            let frame = admit_continuing(&sealed.frame)?;
            if frame.version > through {
                return Err(Invalid::Feed);
            }
            if certificate.undone.iter().any(|interval| interval.holds(frame.version)) {
                return Err(Invalid::Undone);
            }
            if frame.version <= fold.incarnation.marker_version {
                return Err(Invalid::Incarnation);
            }
            if row.shard == 0 {
                home_frame(&frame, sealed, database)?;
            } else {
                owner_frame(&frame, sealed, row, fold, &fold.trail.tree_root())?;
            }
            let time = frame.time().ok_or(Invalid::Judge)?;
            if judge_time.is_some_and(|judge| judge < time) {
                return Err(Invalid::Judge);
            }
            Ok(Some(time))
        }
    }
}

/// Step 5′ opens a consecutive trail run spanning the page, including its predecessor and successor when they exist.
fn feed_entry(proof: &TrailProof, trail: &TreeRoot, v: u64, after: u64) -> Result<TrailLeaf, Invalid> {
    let hashes: Vec<_> = proof.leaves.iter().map(FoldLeaf::leaf).collect();
    if after > v || !proof.proof.verifies(&hashes, trail)
        || proof.leaves.windows(2).any(|pair| pair[0].version >= pair[1].version)
    {
        return Err(Invalid::Membership);
    }
    let first = proof.leaves.first().ok_or(Invalid::Membership)?;
    let through = proof.leaves.partition_point(|entry| entry.version <= v);
    let at = through.checked_sub(1).ok_or(Invalid::Membership)?;
    if proof.leaves[..through].iter().any(|entry| entry.version > after) {
        return Err(Invalid::Feed);
    }
    if (first.version > after && proof.proof.first != 0)
        || (through == proof.leaves.len() && proof.proof.end(through) != Some(trail.size))
    {
        return Err(Invalid::Membership);
    }
    Ok(proof.leaves[at])
}

/// Home's carve-out (R79 §12.2): its genesis names `D` and the frame is no Mark, on home's own stream. Home is judged
/// against no epoch and no segment index.
fn home_frame(frame: &AdmittedFrame, sealed: &SealedOwner, database: [u8; 16]) -> Result<(), Invalid> {
    let is_mark = frame.control().is_some_and(|control| control.kind == ControlKind::Mark);
    if frame.database != database || frame.stream() != FrameStream::Home || is_mark
        || sealed.row_at_u.is_some() || sealed.segment.is_some() || sealed.tenure.is_some()
    {
        return Err(Invalid::Identity);
    }
    Ok(())
}

/// A non-home owner's identity (CR3, CR4): the row in force at `u`, its segment at `L` under `J`, its tenure at `u`.
fn owner_frame(frame: &AdmittedFrame, sealed: &SealedOwner, current: &OwnerRow, fold: &MarkFold, trail: &TreeRoot) -> Result<(), Invalid> {
    let FrameStream::Shard { shard, epoch, home_epoch } = frame.stream() else { return Err(Invalid::Identity) };
    if shard.get() != current.shard {
        return Err(Invalid::Identity);
    }
    let retired = current.database == [0; 16];
    if retired && frame.version > current.fenced_through {
        return Err(Invalid::Identity);
    }
    let row = if !retired && frame.version >= current.epoch_from {
        *current
    } else {
        let at_u = sealed.row_at_u.as_ref().ok_or(Invalid::Identity)?;
        let e_u = in_force(&at_u.trail, trail, frame.version).ok_or(Invalid::Identity)?;
        if at_u.row.row.shard != current.shard || !proves(&at_u.row, &e_u.owners) {
            return Err(Invalid::Identity);
        }
        at_u.row.row
    };
    if row.epoch != epoch || row.database != frame.database {
        return Err(Invalid::Identity);
    }
    let segment = sealed.segment.as_ref().ok_or(Invalid::Segment)?;
    if !holds_segment(segment, &fold.segments, current.shard, epoch, frame) {
        return Err(Invalid::Segment);
    }
    let tenure = sealed.tenure.as_ref().ok_or(Invalid::HomeEpoch)?;
    if !tenure.proof.verifies(&[tenure.row.leaf()], &fold.tenures) || !tenure.row.admits(home_epoch, frame.version) {
        return Err(Invalid::HomeEpoch);
    }
    Ok(())
}

/// S1: the index entry for `(shard, epoch)` with the greatest base at or below `L` names the frame's segment and genesis.
fn holds_segment(proof: &SegmentProof, tree: &TreeRoot, shard: u32, epoch: u64, frame: &AdmittedFrame) -> bool {
    let leaves = proof.entries.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
    let Some(entry) = proof.entries.first() else { return false };
    let next_ok = match proof.entries.get(1) {
        None => proof.entries.len() == 1 && proof.proof.first.checked_add(1) == Some(tree.size),
        Some(next) => proof.entries.len() == 2 && next.key() > entry.key()
            && ((next.shard, next.epoch) != (shard, epoch) || frame.at < next.base_lsn),
    };
    proof.proof.verifies(&leaves, tree) && next_ok
        && (entry.shard, entry.epoch) == (shard, epoch) && entry.base_lsn <= frame.at
        && entry.segment == frame.segment && entry.genesis_digest == frame.genesis_digest
}

/// The trail entry in force at `at`: proven under `trail`, at or below `at`, and either the last or followed by one above.
fn in_force(proof: &TrailProof, trail: &TreeRoot, at: u64) -> Option<TrailLeaf> {
    let leaves = proof.leaves.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
    let entry = *proof.leaves.first()?;
    let adjacent = match proof.leaves.get(1) {
        None => proof.leaves.len() == 1 && proof.proof.first.checked_add(1) == Some(trail.size),
        Some(next) => proof.leaves.len() == 2 && next.version > at && next.version > entry.version,
    };
    (proof.proof.verifies(&leaves, trail) && adjacent && entry.version <= at).then_some(entry)
}

/// Whether a table is placed under `tables`: `Some(true)` for its own leaf, `Some(false)` for the adjacent leaves around
/// it or the edge leaf past it, `None` for anything else.
fn classify(class: &TableClass, tables: &TreeRoot) -> Option<bool> {
    let oid = class.oid;
    let Some(proof) = &class.proof else {
        return (tables.size == 0 && class.run.is_empty()).then_some(false);
    };
    let leaves = class.run.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
    if !proof.verifies(&leaves, tables) {
        return None;
    }
    let last = proof.first.checked_add(1) == Some(tables.size);
    match class.run.as_slice() {
        [leaf] if leaf.oid == oid => Some(true),
        [below, above] if below.oid < oid && oid < above.oid => Some(false),
        [leaf] if proof.first == 0 && oid < leaf.oid => Some(false),
        [leaf] if last && leaf.oid < oid => Some(false),
        _ => None,
    }
}

/// The shards that meet a window, once the run is proven, contiguous, and tiles every window (CR1). `None` otherwise.
fn tile(
    proof: &PlacementProof, placement: &TreeRoot, windows: &[CellRange],
) -> Option<(BTreeSet<u32>, Vec<PlacementLeaf>)> {
    let leaves = proof.leaves.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
    if windows.is_empty() || windows.iter().any(|window| window.end_wide() <= u128::from(window.start))
        || !proof.proof.verifies(&leaves, placement)
        || proof.leaves.windows(2).any(|pair| pair[0].end_wide() != u128::from(pair[1].start))
    {
        return None;
    }
    let mut shards = BTreeSet::new();
    let mut clipped: Vec<PlacementLeaf> = Vec::new();
    for window in CellRange::coalesce(windows.to_vec()) {
        let mut parts = Vec::new();
        for leaf in &proof.leaves {
            if let Some(part) = (CellRange { start: leaf.start, end: leaf.end }).intersect(&window) {
                parts.push(part);
                shards.insert(leaf.shard);
                if let Some(last) = clipped.last_mut()
                    && last.shard == leaf.shard && last.end == Some(part.start)
                {
                    last.end = part.end;
                } else {
                    clipped.push(PlacementLeaf { start: part.start, end: part.end, shard: leaf.shard });
                }
            }
        }
        CellRange::tiles(&parts, &window).ok()?;
    }
    Some((shards, clipped))
}

fn proves(row: &ProvenRow, tree: &TreeRoot) -> bool {
    row.proof.verifies(&[row.row.leaf()], tree)
}

#[cfg(test)]
mod tests;
