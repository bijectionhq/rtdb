//! A placed database `D` (home, and shard 2 in its own database) and the certificate a reply at `v` carries, built with
//! real writer seals and the fold's own provers; each test forges, stales or drops one piece.

use logkeeper_contract::{
    CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PlainBatch, PoolId, Predecessor, Signer, Zone, chain_base,
    plain_root,
};

use super::*;
use crate::frame_header::{ContinuingHeader, ContinuingTime, ControlCommitment, FrameCoordinates, HeaderCommitment};
use crate::mark_fold::{Incarnation, Restoring, TrailKind};
use crate::merkle::Peaks;

const HOME: u128 = 1;
const TOP: u64 = 1 << 63;

fn database(id: u128) -> [u8; 16] { id.to_be_bytes() }

fn genesis(signer: &Signer, db: u128) -> SegmentGenesis {
    SegmentGenesis {
        format: LOG_FORMAT,
        db: DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_contract::PoolId::new(logkeeper_contract::DomainId::new("domain").unwrap(), logkeeper_contract::PoolName::new("pool").unwrap()), db: DbId(db) },
        feed_key: FeedKey::for_database(DbId(db)),
        writer: [1; 32],
        writer_node: NodeId(1),
        segment_key: signer.public_key(),
        base: Lsn(1),
        predecessor: Predecessor::Empty,
        members: (1..=3).map(|n| Member { keeper: KeeperId(n), zone: Zone::new(format!("euw1-az{n}")).unwrap() }).collect(),
        masking_base: Lsn(0),
        nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor: 0,
    }
}

/// The frame at log position `at` of `db`, alone in its batch, under `signer`'s Exact seal.
fn sealed(signer: &Signer, db: u128, at: u64, header: ContinuingHeader) -> SealedFrame {
    let genesis = genesis(signer, db);
    let opening = FrameOpening { header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), ..header }), record_leaf: [at as u8; 32] };
    let commit = opening.commitment().unwrap();
    let root = plain_root(Lsn(at), [commit].into_iter()).unwrap();
    let chain = chain_base(genesis.id());
    let seal = BatchSeal::sign_batch(signer, genesis.id(), Lsn(at), Lsn(at - 1), chain, chain, root, Lsn(at));
    let path = PlainBatch { seal, commits: vec![commit] }.path(Lsn(at)).unwrap();
    SealedFrame { genesis, seal, opening, path }
}

fn header(version: u64, at: u64, stream: FrameStream, placed: bool, commitment: Option<HeaderCommitment>) -> ContinuingHeader {
    ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
        tenancy: None,
        time: ContinuingTime::Untimed,
        coordinates: FrameCoordinates { stream, offset: version as i64 - at as i64, ordinal: 0 },
        digest: [version as u8; 32],
        placed,
        commitment,
    }
}

fn shard(shard: u32, epoch: u64, home_epoch: u64) -> FrameStream {
    FrameStream::Shard { shard: std::num::NonZeroU32::new(shard).unwrap(), epoch, home_epoch }
}

fn prove<L: FoldLeaf>(leaves: &[L], first: usize, n: usize) -> RangeProof {
    RangeProof::prove(&leaves.iter().map(FoldLeaf::leaf).collect::<Vec<_>>(), first as u64, n as u64).unwrap()
}

/// Knobs of the world a certificate is built from.
struct World {
    home: Signer,
    owner: Signer,
    w: u64,
    home_epoch: u64,
    rows: Vec<OwnerRow>,
    tiling: Vec<PlacementLeaf>,
    tables: Vec<TableLeaf>,
    tenures: Vec<TenureRow>,
    undone: Vec<UndoneLeaf>,
    restoring: Option<Restoring>,
    /// Extra index entries beside the owner's own.
    segments: Vec<SegmentEntry>,
    /// Whether the owner's own segment is indexed.
    indexed: bool,
    owner_db: u128,
    owner_at: u64,
    owner_version: u64,
    owner_epoch: u64,
    owner_control: Option<HeaderCommitment>,
    owner_time: ContinuingTime,
    home_version: u64,
    home_time: ContinuingTime,
    judge_time: ContinuingTime,
    tenancy_trail: Vec<TrailLeaf>,
}

impl World {
    fn new() -> Self {
        Self {
            home: Signer::from_seed(&[1; 32]),
            owner: Signer::from_seed(&[2; 32]),
            w: 60,
            home_epoch: 4,
            rows: vec![
                OwnerRow { shard: 0, database: database(HOME), epoch: 0, epoch_from: 0, fenced_through: 0, last_grant: 50 },
                OwnerRow { shard: 2, database: database(2), epoch: 3, epoch_from: 20, fenced_through: 0, last_grant: 55 },
            ],
            tiling: vec![PlacementLeaf { start: 0, end: Some(TOP), shard: 0 }, PlacementLeaf { start: TOP, end: None, shard: 2 }],
            tables: vec![TableLeaf { oid: 7 }],
            tenures: vec![TenureRow { home_epoch: 4, first_version: 1, lease_v_at_end: None }],
            undone: Vec::new(),
            restoring: None,
            segments: Vec::new(),
            indexed: true,
            owner_db: 2,
            owner_at: 5,
            owner_version: 55,
            owner_epoch: 3,
            owner_control: None,
            owner_time: ContinuingTime::Untimed,
            home_version: 50,
            home_time: ContinuingTime::Untimed,
            judge_time: ContinuingTime::Untimed,
            tenancy_trail: Vec::new(),
        }
    }

    fn owner_entry(&self) -> SegmentEntry {
        let genesis = genesis(&self.owner, self.owner_db);
        SegmentEntry {
            shard: 2, epoch: self.rows[1].epoch, base_lsn: 1,
            segment: genesis.id().0.to_be_bytes(), genesis_digest: segment_genesis_digest(&genesis.bytes()),
        }
    }

    fn segments(&self) -> Vec<SegmentEntry> {
        let mut segments = self.segments.clone();
        if self.indexed {
            segments.push(self.owner_entry());
        }
        segments.sort_by_key(SegmentEntry::key);
        segments
    }

    fn trail(&self) -> Vec<TrailLeaf> {
        let first = TrailLeaf {
            version: 10, kind: TrailKind::Place, placement: tree_of(&self.tiling),
            tables: tree_of(&self.tables), owners: tree_of(&self.rows), tenancy: None,
        };
        std::iter::once(first).chain(self.tenancy_trail.iter().copied()).collect()
    }

    fn fold(&self) -> MarkFold {
        MarkFold {
            w: self.w, lease_v: 90, lease_t: 0, home_epoch: self.home_epoch, placed_from: 10,
            tenures: tree_of(&self.tenures),
            trail: Peaks::of(&self.trail().iter().map(FoldLeaf::leaf).collect::<Vec<_>>()),
            owners: tree_of(&self.rows),
            segments: tree_of(&self.segments()),
            tables: tree_of(&self.tables),
            incarnation: Incarnation::default(),
            undone: tree_of(&self.undone),
            restoring: self.restoring,
        }
    }

    fn judge(&self) -> HomeProof {
        let fold = self.fold();
        let control = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold.digest() });
        HomeProof { frame: sealed(&self.home, HOME, self.w, header(self.w, self.w, FrameStream::Home, true, Some(control))), fold }
    }

    fn timed_control_judge(&self) -> HomeProof {
        let fold = self.fold();
        let control = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold.digest() });
        let header = ContinuingHeader { time: self.judge_time, ..header(self.w, self.w, FrameStream::Control, true, Some(control)) };
        HomeProof { frame: sealed(&self.home, HOME, self.w, header), fold }
    }

    fn owner_proof(&self, index: usize, evidence: OwnerEvidence) -> OwnerProof {
        let row = ProvenRow { row: self.rows[index], proof: prove(&self.rows, index, 1) };
        OwnerProof { at_v: row.clone(), at_j: row, evidence }
    }

    fn owner_frame(&self) -> SealedFrame {
        let stream = shard(2, self.owner_epoch, self.home_epoch);
        let header = ContinuingHeader { time: self.owner_time,
            ..header(self.owner_version, self.owner_at, stream, true, self.owner_control.clone()) };
        sealed(&self.owner, self.owner_db, self.owner_at, header)
    }

    fn segment_proof(&self) -> SegmentProof {
        let segments = self.segments();
        let index = segments.iter().rposition(|entry| (entry.shard, entry.epoch) == (2, self.owner_epoch) && entry.base_lsn <= self.owner_at)
            .unwrap_or(0);
        let n = if index + 1 < segments.len() { 2 } else { 1 };
        SegmentProof { entries: segments[index..index + n].to_vec(), proof: prove(&segments, index, n) }
    }

    fn sealed_owner(&self, frame: SealedFrame) -> OwnerEvidence {
        OwnerEvidence::Sealed(Box::new(SealedOwner {
            frame, row_at_u: None,
            segment: Some(self.segment_proof()),
            tenure: Some(TenureProof { row: self.tenures[0], proof: prove(&self.tenures, 0, 1) }),
        }))
    }

    fn home_evidence(&self) -> OwnerEvidence {
        let header = ContinuingHeader { time: self.home_time, ..header(self.home_version, self.home_version, FrameStream::Home, true, None) };
        let frame = sealed(&self.home, HOME, self.home_version, header);
        OwnerEvidence::Sealed(Box::new(SealedOwner { frame, row_at_u: None, segment: None, tenure: None }))
    }

    fn certificate(&self, v: u64) -> Certificate {
        let trail = self.trail();
        Certificate {
            version: v,
            judge: self.judge(),
            at_version: TrailProof { leaves: trail.clone(), proof: prove(&trail, 0, trail.len()) },
            tables: vec![TableClass { oid: 7, run: vec![TableLeaf { oid: 7 }], proof: Some(prove(&self.tables, 0, 1)) }],
            placement: Some(PlacementProof { leaves: self.tiling.clone(), proof: prove(&self.tiling, 0, self.tiling.len()) }),
            owners: vec![self.owner_proof(0, self.home_evidence()), self.owner_proof(1, self.sealed_owner(self.owner_frame()))],
            undone: self.undone.clone(), tenancy: None,
        }
    }
}

fn whole_table() -> Selection {
    Selection { tables: vec![7], windows: vec![CellRange { start: 0, end: None }] }
}

fn check(certificate: &Certificate, v: u64, kind: &ReadKind, state: &mut ClientState) -> Result<Verified, Invalid> {
    verify(certificate, database(HOME), v, &whole_table(), kind, state)
}

fn refused(world: &World, v: u64, state: &mut ClientState) -> Invalid {
    let before = state.clone();
    let error = check(&world.certificate(v), v, &ReadKind::Pinned, state).unwrap_err();
    assert_eq!(*state, before, "nothing the client keeps rises before a verification succeeds");
    error
}

#[test]
fn the_feed_crosses_a_roster_leaf_only_as_a_single_version_boundary_page() {
    let world = World::new();
    let version = world.trail()[0].version;
    let proof = world.certificate(version);
    let at = |kind| check(&proof, version, &kind, &mut ClientState::default());
    assert_eq!(at(ReadKind::Feed { after: version - 1 }), Err(Invalid::Feed));
    assert_eq!(at(ReadKind::FeedBoundary { after: version - 2 }), Err(Invalid::Feed));
    let verified = at(ReadKind::FeedBoundary { after: version - 1 }).unwrap();
    assert_eq!(verified.boundary, Some(VerifiedBoundary { version, kind: TrailKind::Place, first_placement: true }));
    assert_eq!(verified.feed_after, Some(version - 1));
    assert_eq!(verified.rows[1], OwnerIdentity {
        shard: 2, database: database(2), epoch: 3, epoch_from: 20, fenced_through: 0,
    });
}

#[test]
fn a_coverage_certificate_proves_the_whole_database_without_a_synthetic_table() {
    let world = World::new();
    let mut proof = world.certificate(58);
    proof.tables.clear();
    let mut selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
    let mut state = ClientState::default();
    let verified = verify(&proof, database(HOME), 58, &selection, &ReadKind::Coverage, &mut state).unwrap();
    assert_eq!(verified.owners, [0, 2]);
    selection.windows[0].start = 1;
    assert_eq!(verify(&proof, database(HOME), 58, &selection, &ReadKind::Coverage, &mut state), Err(Invalid::Placement));
}

#[test]
fn a_placed_cut_returns_clipped_windows_and_authenticated_whole_leaves() {
    let world = World::new();
    let selection = Selection {
        tables: vec![7],
        windows: vec![CellRange { start: TOP - 1, end: Some(TOP + 1) }],
    };
    let verified = verify(
        &world.certificate(58), database(HOME), 58, &selection, &ReadKind::Pinned, &mut ClientState::default(),
    ).unwrap();
    assert_eq!(verified.owner_windows, [
        PlacementLeaf { start: TOP - 1, end: Some(TOP), shard: 0 },
        PlacementLeaf { start: TOP, end: Some(TOP + 1), shard: 2 },
    ]);
    assert_eq!(verified.owner_leaves, world.tiling);
}

#[test]
fn scan_page_proves_its_scoped_owners_and_rejects_a_gap() {
    let world = World::new();
    let requested = Selection { tables: vec![7], windows: vec![CellRange::ALL] };
    let left = CellRange { start: 0, end: Some(TOP) };
    let right = CellRange { start: TOP, end: None };
    let kind = ReadKind::ScanPage { covered_from: 0 };
    let selection = scan_page_selection(&requested, left, 0).unwrap();
    let mut left_cert = world.certificate(58);
    left_cert.owners.truncate(1);
    left_cert.placement = Some(PlacementProof { leaves: vec![world.tiling[0]], proof: prove(&world.tiling, 0, 1) });
    let mut state = ClientState::default();
    let verified = verify_and_remember_page(left_cert, [1; 32], database(HOME), 58, &selection, &kind, &mut state).unwrap();
    assert_eq!(verified.owners, [0]);
    assert_eq!(scan_page_selection(&requested, right, TOP - 1), Err(Invalid::ScanWindow));
    assert_eq!(scan_page_selection(&requested, right, TOP + 1), Err(Invalid::ScanWindow));
    let kind = ReadKind::ScanPage { covered_from: TOP };
    assert!(state.reuse_page([1; 32], database(HOME), 58, &kind).is_ok());
    assert_eq!(state.reuse_page([1; 32], database(HOME), 59, &kind), Err(Invalid::Reuse));
    let selection = scan_page_selection(&requested, right, TOP).unwrap();
    let mut right_cert = world.certificate(58);
    right_cert.placement = Some(PlacementProof { leaves: vec![world.tiling[1]], proof: prove(&world.tiling, 1, 1) });
    assert_eq!(verify(&right_cert, database(HOME), 58, &selection, &kind, &mut state).unwrap().owners, [0, 2]);
}

#[test]
fn certificate_reuse_stops_at_even_an_unselected_trail_leaf() {
    let mut world = World::new();
    world.tenancy_trail.push(TrailLeaf {
        version: 59,
        kind: TrailKind::Tenancy { changed: CellRange { start: 0, end: Some(TOP) } },
        ..world.trail()[0]
    });
    let selection = owner_selection();
    let mut cert = world.certificate(57);
    cert.placement = Some(PlacementProof { leaves: vec![world.tiling[1]], proof: prove(&world.tiling, 1, 1) });
    let mut state = ClientState::default();
    verify_and_remember_page(cert.clone(), [4; 32], database(HOME), 57, &selection, &ReadKind::Feed { after: 56 }, &mut state).unwrap();
    let next = ReadKind::Feed { after: 57 };
    assert_eq!(state.reuse_page([4; 32], database(HOME), 58, &next), Ok(&cert));
    assert_eq!(state.reuse_page([0; 32], database(HOME), 58, &next), Err(Invalid::Reuse));
    assert_eq!(state.reuse_page([4; 32], database(2), 58, &next), Err(Invalid::Reuse));
    assert_eq!(state.reuse_page([4; 32], database(HOME), 59, &next), Err(Invalid::Reuse));
    cert.version = 59;
    assert!(verify(&cert, database(HOME), 59, &selection, &next, &mut state).is_ok());
}

#[test]
fn a_whole_table_read_answers_for_home_and_every_shard_its_window_meets() {
    let world = World::new();
    let mut state = ClientState::default();
    let verified = check(&world.certificate(58), 58, &ReadKind::Pinned, &mut state).unwrap();
    assert_eq!(verified.w, 60);
    assert_eq!(verified.home_epoch, 4);
    assert_eq!(verified.owners, [0, 2]);
    assert_eq!(verified.boundary, None);
    assert_eq!(verified.feed_after, None);
    assert_eq!(verified.rows[0].database, database(HOME));
    assert_eq!(state, ClientState { home_epoch_floor: 4, w_cache: 60, placed_from: Some(10), ..ClientState::default() }, "a pinned read raises no head watermark");
    assert_eq!(verified, check(&world.certificate(58), 58, &ReadKind::Pinned, &mut state).unwrap(), "any later Mark judges as well (L-V5)");
}

fn owner_selection() -> Selection {
    Selection { tables: vec![7], windows: vec![CellRange { start: TOP, end: None }] }
}

fn owner_time_witness(world: &World, version: u64, time: ContinuingTime) -> TimeWitness {
    let at = world.owner_at - 1;
    let header = ContinuingHeader { time, ..header(version, at, shard(2, world.owner_epoch, world.home_epoch), true, None) };
    let OwnerEvidence::Sealed(opening) = world.sealed_owner(sealed(&world.owner, world.owner_db, at, header)) else { unreachable!() };
    TimeWitness::OwnerFrame(opening)
}

#[test]
fn owner_page_time_uses_only_a_complete_mark_or_a_timed_frame_of_that_owner() {
    let mut world = World::new();
    world.judge_time = ContinuingTime::Committed(Timestamp(80));
    let check = |version, witness| {
        let mut proof = world.certificate(version);
        proof.judge = world.timed_control_judge();
        let kind = ReadKind::PlacedOwnerPage { after: 50, owner: 2, witness, tenancy: None };
        let mut state = ClientState::default();
        let result = verify(&proof, database(HOME), version, &owner_selection(), &kind, &mut state);
        if result.is_err() { assert_eq!(state, ClientState::default()); }
        result.map(|verified| verified.owner_page.unwrap().time)
    };
    assert_eq!(check(60, Some(TimeWitness::Judge)), Ok(Some(Timestamp(80))));
    assert_eq!(check(59, Some(TimeWitness::Judge)), Err(Invalid::Judge));
    assert_eq!(check(59, None), Ok(None));
    for (version, time, expected) in [
        (54, ContinuingTime::Committed(Timestamp(72)), Ok(Some(Timestamp(72)))),
        (54, ContinuingTime::Untimed, Err(Invalid::Judge)),
        (54, ContinuingTime::Committed(Timestamp(81)), Err(Invalid::Judge)),
        (60, ContinuingTime::Committed(Timestamp(72)), Err(Invalid::Feed)),
    ] {
        assert_eq!(check(59, Some(owner_time_witness(&world, version, time))), expected);
    }
}

#[test]
fn owner_page_time_refuses_an_undone_frame_and_a_frame_at_the_incarnation_marker() {
    let mut world = World::new();
    world.undone.push(UndoneLeaf { cap_version: 51, marker_version: 53 });
    let mut proof = world.certificate(59);
    let mut fold = world.fold();
    fold.incarnation = Incarnation { marker_lsn: 12, cap_version: 54, marker_version: 54 };
    let control = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold.digest() });
    proof.judge = HomeProof { frame: sealed(&world.home, HOME, world.w, header(world.w, world.w, FrameStream::Control, true, Some(control))), fold };
    for (version, expected) in [(54, Invalid::Incarnation), (53, Invalid::Undone)] {
        let witness = owner_time_witness(&world, version, ContinuingTime::Committed(Timestamp(72)));
        let kind = ReadKind::PlacedOwnerPage { after: 55, owner: 2, witness: Some(witness), tenancy: None };
        let mut state = ClientState { incarnation_lsn: HomeLsn(12), ..Default::default() };
        assert_eq!(verify(&proof, database(HOME), 59, &owner_selection(), &kind, &mut state), Err(expected));
    }
}

#[test]
fn owner_page_certifies_the_giver_before_the_handoff_and_the_boundary_certifies_the_receiver() {
    let mut world = World::new();
    world.w = 61;
    world.home_time = ContinuingTime::Committed(Timestamp(71));
    let receiver = [PlacementLeaf { start: 0, end: None, shard: 0 }];
    let mut trail = world.trail();
    trail.push(TrailLeaf { version: 60, placement: tree_of(&receiver), ..trail[0] });
    let mut fold = world.fold();
    fold.trail = Peaks::of(&trail.iter().map(FoldLeaf::leaf).collect::<Vec<_>>());
    let control = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold.digest() });
    let judge = HomeProof { frame: sealed(&world.home, HOME, world.w, header(world.w, world.w, FrameStream::Control, true, Some(control))), fold };
    let mut giver = world.certificate(59);
    giver.judge = judge.clone();
    giver.at_version = TrailProof { leaves: trail.clone(), proof: prove(&trail, 0, 2) };
    let timed = owner_time_witness(&world, 54, ContinuingTime::Committed(Timestamp(72)));
    let mut state = ClientState::default();
    let selection = owner_selection();
    let verified = verify(&giver, database(HOME), 59, &selection,
        &ReadKind::PlacedOwnerPage { after: 55, owner: 2, witness: Some(timed), tenancy: None }, &mut state).unwrap();
    assert_eq!(verified.owner_page, Some(VerifiedOwnerPage { owner: 2, epoch: 3, time: Some(Timestamp(72)) }));
    let OwnerEvidence::Sealed(receiver_time) = world.home_evidence() else { unreachable!() };
    assert_eq!(verify(&giver, database(HOME), 59, &selection,
        &ReadKind::PlacedOwnerPage { after: 55, owner: 2, witness: Some(TimeWitness::OwnerFrame(receiver_time)), tenancy: None }, &mut state), Err(Invalid::Identity));

    let mut boundary = world.certificate(60);
    boundary.judge = judge;
    boundary.at_version = TrailProof { leaves: trail[1..].to_vec(), proof: prove(&trail, 1, 1) };
    boundary.placement = Some(PlacementProof { leaves: receiver.to_vec(), proof: prove(&receiver, 0, 1) });
    boundary.owners.truncate(1);
    assert_eq!(verify(&boundary, database(HOME), 60, &selection,
        &ReadKind::PlacedOwnerPage { after: 59, owner: 2, witness: None, tenancy: None }, &mut state), Err(Invalid::Feed));
    assert_eq!(verify(&boundary, database(HOME), 60, &selection,
        &ReadKind::PlacedOwnerPage { after: 59, owner: 0, witness: None, tenancy: None }, &mut state), Err(Invalid::Feed));
    let verified = verify(&boundary, database(HOME), 60, &selection, &ReadKind::FeedBoundary { after: 59 }, &mut state).unwrap();
    assert_eq!(verified.owners, [0]);
}

#[test]
fn a_merged_givers_time_is_checked_under_its_historical_row_and_terminal_fence() {
    let world = World::new();
    let giver = world.rows[1];
    let mut retired = world.rows.clone();
    retired[1] = OwnerRow { database: [0; 16], epoch: 0, epoch_from: 0, fenced_through: 55, ..giver };
    let mut trail = world.trail();
    let receiver = [PlacementLeaf { start: 0, end: None, shard: 0 }];
    trail.push(TrailLeaf { version: 59, placement: tree_of(&receiver), owners: tree_of(&retired), ..trail[0] });
    let mut fold = world.fold();
    fold.trail = Peaks::of(&trail.iter().map(FoldLeaf::leaf).collect::<Vec<_>>());
    fold.owners = tree_of(&retired);
    let control = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold.digest() });
    let mut proof = world.certificate(58);
    proof.judge = HomeProof { frame: sealed(&world.home, HOME, world.w, header(world.w, world.w, FrameStream::Control, true, Some(control))), fold };
    proof.at_version = TrailProof { proof: prove(&trail, 0, 2), leaves: trail };
    for (index, owner) in proof.owners.iter_mut().enumerate() {
        owner.at_j = ProvenRow { row: retired[index], proof: prove(&retired, index, 1) };
    }
    proof.owners[1].evidence = OwnerEvidence::Fenced;
    let at = |version| {
        let TimeWitness::OwnerFrame(mut frame) = owner_time_witness(&world, version, ContinuingTime::Committed(Timestamp(72))) else { unreachable!() };
        frame.row_at_u = Some(RowAtU { trail: proof.at_version.clone(), row: proof.owners[1].at_v.clone() });
        ReadKind::PlacedOwnerPage { after: 54, owner: 2, witness: Some(TimeWitness::OwnerFrame(frame)), tenancy: None }
    };
    let selection = owner_selection();
    let accepted = verify(&proof, database(HOME), 58, &selection, &at(55), &mut ClientState::default()).unwrap();
    assert_eq!(accepted.version, 58);
    assert_eq!(accepted.owner_page.unwrap().time, Some(Timestamp(72)));
    assert_eq!(accepted.rows[1], OwnerIdentity {
        shard: giver.shard, database: giver.database, epoch: giver.epoch,
        epoch_from: giver.epoch_from, fenced_through: giver.fenced_through,
    });
    assert_eq!(verify(&proof, database(HOME), 58, &selection, &at(56), &mut ClientState::default()), Err(Invalid::Identity));
}

#[test]
fn an_old_owner_page_keeps_its_generation_under_a_successors_judge() {
    let world = World::new();
    let giver = world.rows[1];
    let mut current = world.rows.clone();
    current[1] = OwnerRow {
        database: database(9), epoch: 4, epoch_from: 59, fenced_through: 58, ..giver
    };
    let mut trail = world.trail();
    trail.push(TrailLeaf { version: 59, kind: TrailKind::ShardSuccession, owners: tree_of(&current), ..trail[0] });
    let mut fold = world.fold();
    fold.trail = Peaks::of(&trail.iter().map(FoldLeaf::leaf).collect::<Vec<_>>());
    fold.owners = tree_of(&current);
    let control = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold.digest() });
    let mut proof = world.certificate(58);
    proof.judge = HomeProof { frame: sealed(&world.home, HOME, world.w, header(world.w, world.w, FrameStream::Control, true, Some(control))), fold };
    proof.at_version = TrailProof { proof: prove(&trail, 0, 2), leaves: trail };
    for (index, owner) in proof.owners.iter_mut().enumerate() {
        owner.at_j = ProvenRow { row: current[index], proof: prove(&current, index, 1) };
    }
    proof.owners[1].evidence = OwnerEvidence::Fenced;
    let kind = ReadKind::PlacedOwnerPage { after: 57, owner: giver.shard, witness: None, tenancy: None };
    let verified = verify(&proof, database(HOME), 58, &owner_selection(), &kind, &mut ClientState::default()).unwrap();
    assert_eq!(verified.version, 58);
    assert_eq!(verified.rows[1], OwnerIdentity {
        shard: giver.shard, database: giver.database, epoch: giver.epoch,
        epoch_from: giver.epoch_from, fenced_through: giver.fenced_through,
    });
    assert_eq!(verified.owner_windows, [PlacementLeaf { start: TOP, end: None, shard: giver.shard }]);
}

#[test]
fn owner_page_judge_time_comes_from_the_sealed_header_and_accepts_a_tie() {
    let mut world = World::new();
    world.judge_time = ContinuingTime::Committed(Timestamp(80));
    world.owner_time = ContinuingTime::Committed(Timestamp(80));
    world.home_time = ContinuingTime::Committed(Timestamp(70));
    let mut proof = world.certificate(58);
    proof.judge = world.timed_control_judge();
    let frame = &proof.judge.frame;
    let header = frame.opening.header.encode().unwrap();
    assert_eq!(FrameHeader::decode(&header).unwrap(), frame.opening.header);

    let verified = check(&proof, 58, &ReadKind::Pinned, &mut ClientState::default()).unwrap();
    assert_eq!(verified.judge_time, Some(Timestamp(80)));
    assert_eq!(check(&world.certificate(58), 58, &ReadKind::Pinned, &mut ClientState::default()).unwrap().judge_time, None);
}

#[test]
fn owner_page_judge_time_refuses_a_later_owner_or_home_time_before_raising_client_state() {
    for (home_time, owner_time) in [(81, 79), (79, 81)] {
        let mut world = World::new();
        world.judge_time = ContinuingTime::Committed(Timestamp(80));
        world.home_time = ContinuingTime::Committed(Timestamp(home_time));
        world.owner_time = ContinuingTime::Committed(Timestamp(owner_time));
        let mut proof = world.certificate(58);
        proof.judge = world.timed_control_judge();
        let mut state = ClientState::default();
        assert_eq!(check(&proof, 58, &ReadKind::Head, &mut state), Err(Invalid::Judge));
        assert_eq!(state, ClientState::default());
    }
}

#[test]
fn a_selection_of_unplaced_tables_answers_for_home_alone() {
    let world = World::new();
    let mut certificate = world.certificate(58);
    certificate.tables = vec![TableClass { oid: 8, run: vec![TableLeaf { oid: 7 }], proof: Some(prove(&world.tables, 0, 1)) }];
    certificate.placement = None;
    certificate.owners.truncate(1);
    let selection = Selection { tables: vec![8], windows: vec![CellRange { start: 0, end: None }] };
    let verified = verify(&certificate, database(HOME), 58, &selection, &ReadKind::Pinned, &mut ClientState::default()).unwrap();
    assert_eq!(verified.owners, vec![0]);
    let mut placed = certificate.clone();
    placed.tables[0].oid = 7;
    let selection = Selection { tables: vec![7], ..selection };
    assert_eq!(verify(&placed, database(HOME), 58, &selection, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Placement),
        "a placed table read as home's");
}

#[test]
fn a_missing_extra_or_overlapping_owner_is_refused() {
    let world = World::new();
    let mut missing = world.certificate(58);
    missing.owners.truncate(1);
    assert_eq!(check(&missing, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Owners));
    let mut extra = world.certificate(58);
    let mut stranger = extra.owners[1].clone();
    stranger.at_v.row.shard = 5;
    extra.owners.push(stranger);
    assert_eq!(check(&extra, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Owners));
    let mut overlapping = World::new();
    overlapping.tiling[1].start = TOP - 1;
    assert_eq!(refused(&overlapping, 58, &mut ClientState::default()), Invalid::Placement);
    let mut gap = World::new();
    gap.tiling[1].start = TOP + 1;
    assert_eq!(refused(&gap, 58, &mut ClientState::default()), Invalid::Placement);
}

#[test]
fn a_forged_owner_genesis_or_a_segment_the_index_does_not_hold_is_refused() {
    let world = World::new();
    let mut forged = world.certificate(58);
    let impostor = Signer::from_seed(&[9; 32]);
    let frame = sealed(&impostor, 2, world.owner_at, header(55, world.owner_at, shard(2, 3, 4), true, None));
    forged.owners[1].evidence = world.sealed_owner(frame);
    assert_eq!(check(&forged, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Segment), "an unauthorized genesis");
    let mut zombie = World::new();
    zombie.indexed = false;
    zombie.segments = vec![SegmentEntry { shard: 2, epoch: 3, base_lsn: 1, segment: [0xee; 16], genesis_digest: [0xee; 32] }];
    assert_eq!(refused(&zombie, 58, &mut ClientState::default()), Invalid::Segment, "a lost CAS or a zombie seat is never registered");
    let mut superseded = World::new();
    superseded.segments = vec![SegmentEntry { shard: 2, epoch: 3, base_lsn: 4, segment: [0xee; 16], genesis_digest: [0xee; 32] }];
    assert_eq!(refused(&superseded, 58, &mut ClientState::default()), Invalid::Segment, "a later registration at or below L supersedes");
}

#[test]
fn an_owner_of_another_database_or_epoch_at_its_version_is_refused() {
    let mut elsewhere = World::new();
    elsewhere.owner_db = 9;
    assert_eq!(refused(&elsewhere, 58, &mut ClientState::default()), Invalid::Identity, "the database in the row at u");
    let mut stale_seat = World::new();
    stale_seat.owner_epoch = 2;
    assert_eq!(refused(&stale_seat, 58, &mut ClientState::default()), Invalid::Identity, "a failed-over seat's epoch");
}

#[test]
fn a_frame_newer_than_the_judge_or_short_of_what_is_owed_is_refused() {
    let mut newer = World::new();
    newer.owner_version = 61;
    assert_eq!(refused(&newer, 58, &mut ClientState::default()), Invalid::Incomplete, "u ≤ J.w");
    let mut short = World::new();
    short.owner_version = 54;
    assert_eq!(refused(&short, 58, &mut ClientState::default()), Invalid::Incomplete, "min(last_grant, v) ≤ u");
    let world = World::new();
    let mut unfenced = world.certificate(58);
    unfenced.owners[1].evidence = OwnerEvidence::Fenced;
    assert_eq!(check(&unfenced, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Incomplete), "an unframed grant is never fenced");
    let mut fenced = World::new();
    fenced.rows[1].fenced_through = 55;
    let mut certificate = fenced.certificate(58);
    certificate.owners[1].evidence = OwnerEvidence::Fenced;
    assert!(check(&certificate, 58, &ReadKind::Pinned, &mut ClientState::default()).is_ok(), "a merged giver fenced at its final version");
}

#[test]
fn x36_a_control_judge_certifies_below_its_position_and_its_rows_answer_only_through_w() {
    let world = World::new();
    let fold = world.fold();
    let control = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold.digest() });
    let judge = |version: u64, stream, time| HomeProof {
        frame: sealed(&world.home, HOME, version, ContinuingHeader { time, ..header(version, version, stream, true, Some(control.clone())) }),
        fold: fold.clone(),
    };
    let at = |proof: HomeProof| {
        let mut certificate = world.certificate(58);
        certificate.judge = proof;
        check(&certificate, 58, &ReadKind::Pinned, &mut ClientState::default())
    };
    let verified = at(judge(64, FrameStream::Control, ContinuingTime::Untimed)).unwrap();
    assert_eq!(verified.w, world.w, "the certified cut is the fold's w, not the judge frame's position");
    assert_eq!(at(judge(59, FrameStream::Control, ContinuingTime::Untimed)).unwrap_err(), Invalid::Judge,
        "a Mark never certifies past its own position");
    assert_eq!(at(judge(64, FrameStream::Home, ContinuingTime::Untimed)).unwrap_err(), Invalid::Judge,
        "only a Control Mark may stand below its position");
    assert_eq!(at(judge(64, FrameStream::Control, ContinuingTime::Committed(Timestamp(80)))).unwrap_err(), Invalid::Judge,
        "a Mark below its position carries no line time");
    assert_eq!(refused(&world, world.w + 1, &mut ClientState::default()), Invalid::Judge, "v ≤ fold.w");

    // A holder fenced above the certified cut may still owe its terminal: the fence proves nothing there.
    let mut fenced = World::new();
    fenced.rows[1].fenced_through = fenced.w + 1;
    let mut certificate = fenced.certificate(58);
    certificate.owners[1].evidence = OwnerEvidence::Fenced;
    assert_eq!(check(&certificate, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Incomplete));
    fenced.rows[1].fenced_through = fenced.w;
    let mut certificate = fenced.certificate(58);
    certificate.owners[1].evidence = OwnerEvidence::Fenced;
    assert!(check(&certificate, 58, &ReadKind::Pinned, &mut ClientState::default()).is_ok(), "a fence at the cut stands");
}

#[test]
fn a_zombie_home_mark_and_a_grant_above_its_tenure_s_lease_are_refused() {
    let world = World::new();
    let mut state = ClientState { home_epoch_floor: 5, ..ClientState::default() };
    assert_eq!(refused(&world, 58, &mut state), Invalid::Tenure);
    let mut leased = World::new();
    leased.tenures[0].lease_v_at_end = Some(54);
    assert_eq!(refused(&leased, 58, &mut ClientState::default()), Invalid::HomeEpoch);
}

#[test]
fn a_cut_in_another_incarnation_an_undone_interval_or_above_a_known_loss_is_refused() {
    let world = World::new();
    assert_eq!(refused(&world, 58, &mut ClientState { incarnation_lsn: HomeLsn(9), ..ClientState::default() }), Invalid::Incarnation);
    let mut undone = World::new();
    undone.undone = vec![UndoneLeaf { cap_version: 57, marker_version: 59 }];
    assert_eq!(refused(&undone, 58, &mut ClientState::default()), Invalid::Undone);
    let mut hidden = undone.certificate(58);
    hidden.undone.clear();
    assert_eq!(check(&hidden, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Undone), "the intervals are the fold's");
    let loss = ClientState { known_loss: Some(KnownLoss { c0: 50, declared_at: 70 }), ..ClientState::default() };
    assert_eq!(refused(&world, 58, &mut loss.clone()), Invalid::Loss, "a pre-declaration Mark above c0");
    let mut restoring = World::new();
    restoring.restoring = Some(Restoring { c0: 52, declared_at: 59 });
    let mut state = ClientState::default();
    check(&restoring.certificate(58), 58, &ReadKind::Pinned, &mut state).unwrap();
    assert_eq!(state.known_loss, Some(KnownLoss { c0: 52, declared_at: 59 }));
}

#[test]
fn a_control_mark_judges_the_same_cut_as_a_legacy_home_mark() {
    let world = World::new();
    let mut certificate = world.certificate(58);
    let kind = ReadKind::Pinned;
    let legacy = check(&certificate, 58, &kind, &mut ClientState::default()).unwrap();
    let control = certificate.judge.frame.opening.header.control().map(HeaderCommitment::Control);
    certificate.judge.frame = sealed(&world.home, HOME, 63, header(60, 63, FrameStream::Control, true, control.clone()));
    assert_eq!(check(&certificate, 58, &kind, &mut ClientState::default()).unwrap(), legacy);
    assert_eq!(single_log(&certificate.judge.frame, database(HOME), 60), Err(Invalid::SingleLog));

    certificate.judge.frame = sealed(&world.home, HOME, 63, header(61, 63, FrameStream::Control, true, control));
    assert_eq!(check(&certificate, 58, &kind, &mut ClientState::default()), Err(Invalid::Judge));
}

#[test]
fn the_judge_is_a_home_mark_over_its_fold_at_or_above_the_cut() {
    let world = World::new();
    let mut unmarked = world.certificate(58);
    unmarked.judge.frame = sealed(&world.home, HOME, 60, header(60, 60, FrameStream::Home, true, None));
    assert_eq!(check(&unmarked, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Judge));
    let mut refolded = world.certificate(58);
    refolded.judge.fold.lease_v += 1;
    assert_eq!(check(&refolded, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Judge), "a fold the Mark does not name");
    assert_eq!(check(&world.certificate(61), 61, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Judge), "v ≤ w");
    let mut elsewhere = world.certificate(58);
    let control = world.judge().frame.opening.header.control().map(HeaderCommitment::Control);
    elsewhere.judge.frame = sealed(&world.home, 9, 60, header(60, 60, FrameStream::Home, true, control));
    assert_eq!(check(&elsewhere, 58, &ReadKind::Pinned, &mut ClientState::default()), Err(Invalid::Judge), "another database's Mark");
}

#[test]
fn a_head_read_below_the_watermark_is_refused_and_a_verified_one_raises_it() {
    let world = World::new();
    let mut state = ClientState { head_watermark: 59, ..ClientState::default() };
    let before = state.clone();
    assert_eq!(check(&world.certificate(58), 58, &ReadKind::Head, &mut state), Err(Invalid::Head));
    assert_eq!(state, before);
    let mut state = ClientState { head_watermark: 40, ..ClientState::default() };
    check(&world.certificate(58), 58, &ReadKind::Head, &mut state).unwrap();
    assert_eq!(state.head_watermark, 58);
}

#[test]
fn a_feed_page_never_crosses_a_trail_leaf() {
    let world = World::new();
    assert_eq!(check(&world.certificate(58), 58, &ReadKind::Feed { after: 5 }, &mut ClientState::default()), Err(Invalid::Feed));
    assert!(check(&world.certificate(58), 58, &ReadKind::Feed { after: 10 }, &mut ClientState::default()).is_ok());
}

#[test]
fn an_acknowledgement_is_its_commit_frame_and_a_cross_owner_one_its_xact_opening() {
    let world = World::new();
    assert!(check(&world.certificate(55), 55, &ReadKind::Ack(AckCommit::Single { shard: 2 }), &mut ClientState::default()).is_ok());
    assert_eq!(check(&world.certificate(58), 58, &ReadKind::Ack(AckCommit::Single { shard: 2 }), &mut ClientState::default()), Err(Invalid::Ack));
    let mut cross = World::new();
    cross.owner_version = 56;
    cross.owner_control = Some(HeaderCommitment::Control(ControlCommitment {
        kind: ControlKind::Xact, digest: xact_control_digest(Version(55), 2, &[0, 2]),
    }));
    let ack = |participants: Vec<u32>| ReadKind::Ack(AckCommit::Cross { coordinator: 2, participants });
    assert!(check(&cross.certificate(55), 55, &ack(vec![0, 2]), &mut ClientState::default()).is_ok());
    assert_eq!(check(&cross.certificate(55), 55, &ack(vec![2]), &mut ClientState::default()), Err(Invalid::Ack), "another participant set");
}

#[test]
fn single_log_evidence_is_home_s_unplaced_frame_and_the_embedded_database_has_none() {
    let home = Signer::from_seed(&[1; 32]);
    let unplaced = sealed(&home, HOME, 30, header(30, 30, FrameStream::Home, false, None));
    let mut state = ClientState::default();
    let judged = |evidence: CutEvidence, state: &mut ClientState| judge(&evidence, database(HOME), 30, &Selection::default(), &ReadKind::Head, state, None);
    assert_eq!(judged(CutEvidence::SingleLog { frame: Box::new(unplaced.clone()), tenancy: None }, &mut state), Ok(Verdict::SingleLog { at: 30 }));
    let placed = sealed(&home, HOME, 30, header(30, 30, FrameStream::Home, true, None));
    assert_eq!(judged(CutEvidence::SingleLog { frame: Box::new(placed), tenancy: None }, &mut state), Err(Invalid::Downgrade), "a dropped certificate");
    let other = sealed(&home, HOME, 31, header(31, 31, FrameStream::Home, false, None));
    assert_eq!(judged(CutEvidence::SingleLog { frame: Box::new(other), tenancy: None }, &mut state), Err(Invalid::SingleLog));
    assert_eq!(judged(CutEvidence::Embedded, &mut state), Ok(Verdict::Embedded));
    assert_eq!(state, ClientState { single_log_high: 30, ..ClientState::default() },
        "Only the admitted single-log frame raises the single-log high-water mark");
}

#[test]
fn an_exact_seal_cannot_rebind_an_opening_from_another_segment() {
    let signer = Signer::from_seed(&[4; 32]);
    let frame = sealed(&signer, HOME, 1, header(1, 1, FrameStream::Home, false, None));
    assert!(frame.open().is_ok());
    let mut successor = frame.genesis.clone();
    successor.nonce += 1;
    let at = Lsn(1);
    let same_leaf = frame.opening.commitment().unwrap();
    let root = plain_root(at, [same_leaf].into_iter()).unwrap();
    let chain = chain_base(successor.id());
    let seal = BatchSeal::sign_batch(&signer, successor.id(), at, Lsn(0), chain, chain, root, at);
    let rebound = SealedFrame { genesis: successor, seal, ..frame };
    assert_eq!(rebound.open(), Err(Invalid::Seal));
}

#[test]
fn a_sealed_frame_decodes_from_its_wire_fields_and_a_tampered_one_does_not_open() {
    let home = Signer::from_seed(&[1; 32]);
    let frame = sealed(&home, HOME, 30, header(30, 30, FrameStream::Home, false, None));
    let mut seal = Vec::new();
    frame.seal.put(&mut seal);
    let decoded = SealedFrame::decode(
        &frame.genesis.id().0.to_be_bytes(), &frame.genesis.bytes(), &seal, &frame.opening.header.encode().unwrap(),
        &frame.opening.record_leaf, frame.path.index, &frame.path.siblings,
    ).unwrap();
    assert_eq!(decoded, frame);
    assert_eq!(decoded.authenticate(), Ok(Lsn(30)));
    assert_eq!(SealedFrame::decode(&[0; 16], &frame.genesis.bytes(), &seal, &[], &[], 0, &frame.path.siblings), Err(Invalid::Malformed));
    let mut tampered = frame;
    tampered.opening.record_leaf[0] ^= 1;
    assert_eq!(tampered.authenticate(), Err(Invalid::Seal));
    assert_eq!(tampered.open(), Err(Invalid::Seal));
}

#[test]
fn an_exact_acknowledgement_is_provisional_until_the_actual_frame_is_judged() {
    let world = World::new();
    let database = database(HOME);
    let frame = world.owner_frame().open().unwrap();
    let mut state = ClientState::default();
    assert_eq!(verify_placed_ack(database, 55, &frame, None, &mut state), Ok(AckVerdict::Provisional));
    assert_eq!(state.head_watermark, 0);

    let trail = world.trail();
    let roster = AckRoster {
        owners: world.rows.clone(), segments: world.segments(), tenures: world.tenures.clone(),
        trail: TrailProof { proof: prove(&trail, 0, trail.len()), leaves: trail },
        historical: vec![world.rows.clone()],
    };
    let mut certificate = world.certificate(50);
    certificate.tables.clear();
    certificate.placement = None;
    certificate.owners.truncate(1);
    let cache = roster.verify(&certificate, database, 50, &mut state).unwrap();
    let mut newer = frame.clone();
    newer.version = cache.fold.w + 1;
    assert_eq!(verify_placed_ack(database, 55, &newer, Some(&cache), &mut state), Ok(AckVerdict::Provisional));
    assert_eq!(state.head_watermark, 50);

    let mut wrong_segment = frame.clone();
    wrong_segment.segment = [33; 16];
    assert_eq!(verify_placed_ack(database, 55, &wrong_segment, Some(&cache), &mut state),
        Ok(AckVerdict::Contradiction(Invalid::Segment)));
    assert_eq!(state.head_watermark, 50);
    assert_eq!(verify_placed_ack(database, 55, &frame, Some(&cache), &mut state), Ok(AckVerdict::Verified));
    assert_eq!(state.head_watermark, 55);
}

#[test]
fn a_lifecycle_receipt_round_trips_the_authenticated_cut() {
    let world = World::new();
    let proof = world.certificate(58);
    let bytes = serde_json::to_vec(&proof).unwrap();
    let decoded: Certificate = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(decoded, proof);
    assert!(check(&decoded, 58, &ReadKind::Pinned, &mut ClientState::default()).is_ok());
}

#[test]
fn the_opaque_carrier_holds_todays_certificate_bytes() {
    let world = World::new();
    let proof = world.certificate(58);
    let evidence = proof.evidence().unwrap();
    assert_eq!(evidence.bytes(), serde_json::to_vec(&proof).unwrap().as_slice(), "the carrier's bytes are today's encoding");
    assert_eq!(Certificate::open(&evidence), Ok(proof.clone()));
    let opening = CutOpening::CriticalPlaced(evidence.clone());
    let legacy = serde_json::to_vec(&serde_json::json!({ "CriticalPlaced": proof })).unwrap();
    assert_eq!(serde_json::to_vec(&opening).unwrap(), legacy, "the restore receipt's bytes are unchanged");
    assert_eq!(serde_json::from_slice::<CutOpening>(&legacy).unwrap(), opening);
    let roster = crate::evidence::PlacedEvidence::framed(crate::evidence::EvidenceTag::ACK_ROSTER, evidence.bytes().to_vec());
    assert_eq!(Certificate::open(&roster), Err(Invalid::Malformed), "a carrier of another tag never opens as a certificate");
    let malformed = crate::evidence::PlacedEvidence::framed(crate::evidence::EvidenceTag::CUT_CERTIFICATE, b"{}".to_vec());
    assert_eq!(Certificate::open(&malformed), Err(Invalid::Malformed), "malformed content is refused at admission");
}

#[test]
fn a_placement_mark_authenticates_the_boundary_from_its_own_home() {
    let world = World::new();
    let mark = world.judge();
    assert_eq!(mark.authenticates(database(HOME)), Ok(()));
    assert_eq!(mark.authenticates(database(2)), Err(Invalid::Judge));
    let mut changed = mark.clone();
    changed.fold.placed_from += 1;
    assert_eq!(changed.authenticates(database(HOME)), Err(Invalid::Judge));
}


fn span(world: &World, cells: CellRange) -> TenancyLeaf {
    TenancyLeaf {
        cells, family: FamilyId([1; 32]), participant: [1; 32], tenure: 40, decision: [2; 32],
        seated_database: world.rows[0].database, seated_marker: 0, claims_required: true,
    }
}

#[test]
fn tenancy_certificate_clips_one_span_to_two_owners_and_checks_the_incarnation() {
    let mut world = World::new();
    let split = TOP + 5;
    world.tiling[0].end = Some(split);
    world.tiling[1].start = split;
    let cells = CellRange { start: TOP, end: Some(TOP + 10) };
    let span = span(&world, cells);
    let inherited = TenancyLeaf {
        cells: CellRange { start: TOP + 11, end: Some(TOP + 20) },
        seated_database: database(9),
        ..span
    };
    let leaves = vec![span, inherited];
    let base = world.trail()[0];
    world.tenancy_trail.push(TrailLeaf {
        version: 40, kind: TrailKind::Tenancy { changed: cells }, tenancy: Some(tree_of(&leaves)), ..base
    });
    let mut cert = world.certificate(55);
    cert.at_version.leaves.remove(0);
    cert.at_version.proof = prove(&world.trail(), 1, 1);
    let selected = Selection { tables: vec![7], windows: vec![CellRange { start: TOP + 4, end: Some(TOP + 15) }] };
    let check = |cert: &Certificate| verify(cert, database(HOME), 55, &selected, &ReadKind::Tenancy { family: span.family }, &mut ClientState::default());
    assert_eq!(check(&cert), Err(Invalid::Tenancy));

    cert.tenancy = Some(TenancyProof { proof: prove(&leaves, 0, 1), leaves: vec![span] });
    assert_eq!(check(&cert), Err(Invalid::Tenancy));

    cert.tenancy = Some(TenancyProof { proof: prove(&leaves, 0, 2), leaves });
    let verified = check(&cert).unwrap();
    assert_eq!(verified.tenancy, vec![
        VerifiedTenancy { span, seated: true, owners: vec![
            TenancyOwner { shard: 0, epoch: 0, cells: vec![CellRange { start: TOP + 4, end: Some(split) }] },
            TenancyOwner { shard: 2, epoch: 3, cells: vec![CellRange { start: split, end: Some(TOP + 10) }] },
        ] },
        VerifiedTenancy { span: inherited, seated: false, owners: vec![
            TenancyOwner { shard: 2, epoch: 3, cells: vec![CellRange { start: TOP + 11, end: Some(TOP + 15) }] },
        ] },
    ]);
}

#[test]
fn tenancy_proofs_accept_overlapping_neighbours_and_return_only_the_requested_family() {
    let world = World::new();
    let window = CellRange { start: 5, end: Some(12) };
    let seat = span(&world, CellRange { start: 4, end: Some(15) });
    let earlier = TenancyLeaf { family: FamilyId([0; 32]), cells: CellRange { start: 7, end: Some(20) }, ..seat };
    let later = TenancyLeaf { family: FamilyId([2; 32]), cells: CellRange { start: 0, end: Some(18) }, ..seat };
    let leaves = [earlier, seat, later];
    let encoded = seat.encode();
    assert_eq!(encoded.len(), 146);
    assert_eq!(&encoded[17..49], &seat.family.0);
    assert_eq!(TenancyLeaf::decode(&encoded), Some(seat));
    let old: Vec<_> = encoded[..17].iter().chain(&encoded[49..]).copied().collect();
    assert!(TenancyLeaf::decode(&old).is_none());
    let placement = PlacementProof { proof: prove(&world.tiling, 0, 1), leaves: world.tiling[..1].to_vec() };
    let epochs = [(0, 0)].into();
    let check = |leaves: &[TenancyLeaf], first, count, family| {
        let run = TenancyProof { proof: prove(leaves, first, count), leaves: leaves[first..first + count].to_vec() };
        tenancy_at(Some(&run), Some(tree_of(leaves)), &placement.leaves, &epochs, &[window], family, 55, database(HOME), 0)
    };
    assert_eq!(check(&leaves, 0, 3, seat.family).unwrap()[0].span, seat);
    assert_eq!(check(&leaves, 0, 3, seat.family).unwrap().len(), 1);
    assert!(check(&leaves, 0, 1, seat.family).is_none());
    assert!(check(&[earlier, later], 0, 2, seat.family).unwrap().is_empty());
    assert!(check(&[seat, earlier, later], 0, 3, seat.family).is_none());
    assert!(check(&[seat, TenancyLeaf { family: seat.family, ..earlier }], 0, 2, seat.family).is_none());
}

#[test]
fn tenancy_feed_proves_all_crossed_steps_before_ignoring_nonintersecting_edits() {
    let mut world = World::new();
    let base = world.trail()[0];
    let far = CellRange { start: 5, end: Some(10) };
    let near = CellRange { start: TOP, end: Some(TOP + 10) };
    let root = tree_of(&[span(&world, far), span(&world, near)]);
    world.tenancy_trail.extend([
        TrailLeaf { version: 40, kind: TrailKind::Tenancy { changed: near }, tenancy: Some(root), ..base },
        TrailLeaf { version: 45, kind: TrailKind::Tenancy { changed: far }, tenancy: Some(root), ..base },
    ]);
    let selected = Selection { tables: vec![7], windows: vec![near] };
    let check = |proof: &Certificate, after| verify(
        proof, database(HOME), 55, &selected, &ReadKind::Feed { after }, &mut ClientState::default(),
    );
    let mut proof = world.certificate(55);
    assert_eq!(check(&proof, 39), Err(Invalid::Feed));
    assert!(check(&proof, 40).is_ok());

    proof.at_version.leaves = world.trail()[2..].to_vec();
    proof.at_version.proof = prove(&world.trail(), 2, 1);
    assert_eq!(check(&proof, 39), Err(Invalid::Membership));
}

#[test]
fn owner_tenancy_pages_prove_a_clipped_seat_across_only_unrelated_edits() {
    let mut world = World::new();
    let other = CellRange { start: 5, end: Some(10) };
    let seated = span(&world, CellRange { start: TOP, end: Some(TOP + 10) });
    let spans = [span(&world, other), seated];
    let root = tree_of(&spans);
    let base = world.trail()[0];
    world.tenancy_trail.extend([
        TrailLeaf { version: 40, kind: TrailKind::Tenancy { changed: seated.cells }, tenancy: Some(root), ..base },
        TrailLeaf { version: 45, kind: TrailKind::Tenancy { changed: other }, tenancy: Some(root), ..base },
    ]);
    let select = |end| Selection { tables: vec![7], windows: vec![CellRange { start: TOP, end: Some(end) }] };
    let expected = OwnerTenancy { family: seated.family, participant: seated.participant, tenure: seated.tenure };
    let check = |proof: &Certificate, after, end, tenancy| verify(
        proof, database(HOME), 55, &select(end), &ReadKind::PlacedOwnerPage { after, owner: 2, witness: None, tenancy: Some(tenancy) },
        &mut ClientState::default(),
    );
    let mut proof = world.certificate(55);
    assert_eq!(check(&proof, 40, TOP + 10, expected), Err(Invalid::Tenancy));
    proof.tenancy = Some(TenancyProof { proof: prove(&spans, 0, 2), leaves: spans.to_vec() });
    let verified = check(&proof, 40, TOP + 10, expected).unwrap();
    assert_eq!(verified.owner_page.unwrap().epoch, 3);
    assert_eq!(check(&proof, 40, TOP + 11, expected), Err(Invalid::Tenancy));
    assert_eq!(check(&proof, 40, TOP + 10, OwnerTenancy { tenure: expected.tenure + 1, ..expected }), Err(Invalid::Tenancy));
    assert_eq!(check(&proof, 39, TOP + 10, expected), Err(Invalid::Feed));
    proof.at_version.leaves = world.trail()[2..].to_vec();
    proof.at_version.proof = prove(&world.trail(), 2, 1);
    assert_eq!(check(&proof, 39, TOP + 10, expected), Err(Invalid::Membership));
}

#[test]
fn a_tenancy_boundary_proves_the_intersecting_edit_at_its_version() {
    let mut world = World::new();
    let base = world.trail()[0];
    let far = CellRange { start: TOP + 20, end: Some(TOP + 30) };
    let near = CellRange { start: TOP, end: Some(TOP + 10) };
    let spans = [span(&world, near), span(&world, far)];
    world.tenancy_trail.push(TrailLeaf {
        version: 40, kind: TrailKind::Tenancy { changed: near }, tenancy: Some(tree_of(&spans)), ..base
    });
    let trail = world.trail();
    let mut proof = world.certificate(40);
    proof.at_version = TrailProof { leaves: trail[1..].to_vec(), proof: prove(&trail, 1, 1) };
    let check = |page, at, after, window| verify(page, database(HOME), at, &Selection { tables: vec![7], windows: vec![window] },
        &ReadKind::TenancyBoundary { after }, &mut ClientState::default());
    assert_eq!(check(&proof, 40, 39, near).unwrap().boundary,
        Some(VerifiedBoundary { version: 40, kind: TrailKind::Tenancy { changed: near }, first_placement: false }));
    assert_eq!(check(&proof, 40, 39, far), Err(Invalid::Tenancy));
    assert_eq!(check(&proof, 40, 38, near), Err(Invalid::Tenancy));

    let mut placement = world.certificate(base.version);
    placement.at_version = TrailProof { leaves: trail.clone(), proof: prove(&trail, 0, 2) };
    assert_eq!(check(&placement, base.version, base.version - 1, near), Err(Invalid::Feed));
}

#[test]
fn first_placement_junction_refuses_a_previously_admitted_single_log_cut_at_place() {
    let world = World::new();
    let database = database(HOME);
    let at = |v| sealed(&world.home, HOME, v, header(v, v, FrameStream::Home, false, None));
    let cut = |v| CutEvidence::SingleLog { frame: Box::new(at(v)), tenancy: None };
    let mut state = ClientState::default();
    let selection = Selection { tables: vec![], windows: vec![CellRange::ALL] };
    assert!(matches!(judge(&cut(9), database, 9, &selection, &ReadKind::Exact, &mut state, None),
        Ok(Verdict::SingleLog { .. })));
    assert_eq!(state.single_log_high, 9);
    check(&world.certificate(58), 58, &ReadKind::Pinned, &mut state).unwrap();
    assert_eq!(judge(&cut(10), database, 10, &selection, &ReadKind::Exact, &mut state, None), Err(Invalid::Downgrade));
    assert!(verify_single_log_owner_cut(&at(9), None, database, 9, &selection, &ReadKind::Coverage, &mut state, None).is_ok());

    let mut unknown = ClientState::default();
    judge(&cut(10), database, 10, &selection, &ReadKind::Exact, &mut unknown, None).unwrap();
    let before = unknown.clone();
    assert_eq!(check(&world.certificate(58), 58, &ReadKind::Pinned, &mut unknown), Err(Invalid::Downgrade));
    assert_eq!(unknown, before);
    assert!(judge(&cut(9), database, 8, &selection, &ReadKind::Exact, &mut unknown, None).is_err());
    assert_eq!(unknown, before);
}

#[test]
fn first_placement_junction_accepts_a_home_subwindow_below_the_boundary() {
    let world = World::new();
    let frame = sealed(&world.home, HOME, 9, header(9, 9, FrameStream::Home, false, None));
    let mut state = ClientState { placed_from: Some(10), ..ClientState::default() };
    let window = CellRange { start: 5, end: Some(12) };
    let selection = Selection { tables: vec![7], windows: vec![window] };
    let kind = ReadKind::OwnerPage { after: 7, owner: 0, witness: None, tenancy: None };
    let verified = verify_single_log_owner_cut(&frame, None, database(HOME), 9, &selection, &kind, &mut state, None).unwrap();
    assert_eq!(verified.owner_windows, [PlacementLeaf { start: 5, end: Some(12), shard: 0 }]);
    assert_eq!(verified.owner_leaves, [SINGLE_LOG_TILE]);
    assert_eq!(state.single_log_high, 9);
}

#[test]
fn first_placement_junction_refuses_an_undone_predecessor() {
    let mut world = World::new();
    let version = world.trail()[0].version;
    world.undone = vec![UndoneLeaf { cap_version: version - 2, marker_version: version - 1 }];
    let proof = world.certificate(version);
    let mut state = ClientState::default();
    assert_eq!(check(&proof, version, &ReadKind::FeedBoundary { after: version - 1 }, &mut state), Err(Invalid::Undone));
    assert_eq!(state, ClientState::default());
}

#[test]
fn first_placement_junction_accepts_the_incarnation_of_an_earlier_single_log_restore() {
    let mut world = World::new();
    let version = world.trail()[0].version;
    world.undone = vec![UndoneLeaf { cap_version: 2, marker_version: 5 }];
    let mut proof = world.certificate(version);
    proof.judge.fold.incarnation = Incarnation { marker_lsn: 7, cap_version: 2, marker_version: 5 };
    let commitment = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: proof.judge.fold.digest() });
    proof.judge.frame = sealed(&world.home, HOME, world.w, header(world.w, world.w, FrameStream::Home, true, Some(commitment)));
    let kind = ReadKind::FeedBoundary { after: version - 1 };
    assert_eq!(check(&proof, version, &kind, &mut ClientState::default()), Err(Invalid::Incarnation));
    let mut state = ClientState { incarnation_lsn: HomeLsn(7), ..ClientState::default() };
    let boundary = check(&proof, version, &kind, &mut state).unwrap();
    assert!(boundary.boundary.unwrap().first_placement);
    assert_eq!(boundary.incarnation_lsn, HomeLsn(7));
    assert_eq!(boundary.undone, world.undone);
}

#[test]
fn single_log_tenancy_authenticates_the_family_run_and_reports_the_signed_incarnation() {
    use crate::frame_header::TenancyCommitment;
    use rtdb_value::coord::Version;

    let world = World::new();
    let database = database(HOME);
    let window = CellRange { start: 5, end: Some(12) };
    let seat = TenancyLeaf { seated_database: database, seated_marker: 3, tenure: 4, ..span(&world, window) };
    let neighbour = TenancyLeaf { family: FamilyId([2; 32]), ..seat };
    let leaves = vec![seat, neighbour];
    let proof = TenancyProof { proof: prove(&leaves, 0, leaves.len()), leaves: leaves.clone() };
    let selection = Selection { tables: vec![7], windows: vec![window] };
    let kind = ReadKind::Tenancy { family: seat.family };
    let owner = ReadKind::OwnerPage {
        after: 7, owner: 0, witness: None,
        tenancy: Some(OwnerTenancy { family: seat.family, participant: seat.participant, tenure: seat.tenure }),
    };
    let mut at = header(8, 8, FrameStream::Home, false, None);
    let tree = tree_of(&leaves);
    at.tenancy = Some(TenancyCommitment { tree, incarnation_marker: Version(3) });
    let signed = sealed(&world.home, HOME, 8, at.clone());
    let mut state = ClientState::default();
    let evidence = CutEvidence::SingleLog { frame: Box::new(signed.clone()), tenancy: Some(proof.clone()) };
    let Verdict::Certified(verified) = judge(&evidence, database, 8, &selection, &kind, &mut state, None).unwrap()
        else { panic!("tenancy certificate") };
    assert_eq!(state.single_log_high, 8);
    assert_eq!(verified.tenancy, [VerifiedTenancy {
        span: seat, seated: true, owners: vec![TenancyOwner { shard: 0, epoch: 0, cells: vec![window] }],
    }]);
    assert!(matches!(judge(&evidence, database, 8, &selection, &owner, &mut state, None), Ok(Verdict::Certified(_))));

    let omit_run = CutEvidence::SingleLog { frame: Box::new(signed.clone()), tenancy: None };
    assert_eq!(judge(&omit_run, database, 8, &selection, &kind, &mut state, None), Err(Invalid::Tenancy));

    at.tenancy = Some(TenancyCommitment { tree, incarnation_marker: Version(7) });
    let mut tampered = signed;
    tampered.opening.header = FrameHeader::Continuing(at.clone());
    assert!(verify_single_log_owner_cut(&tampered, Some(&proof), database, 8, &selection, &kind, &mut state, None).is_err());
    let restored = sealed(&world.home, HOME, 8, at);
    let verified = verify_single_log_owner_cut(&restored, Some(&proof), database, 8, &selection, &kind, &mut state, None).unwrap();
    assert!(!verified.tenancy[0].seated);
    assert_eq!(verify_single_log_owner_cut(&restored, Some(&proof), database, 8, &selection, &owner, &mut state, None),
        Err(Invalid::Tenancy));

    state.placed_from = Some(8);
    let before = state.clone();
    assert_eq!(judge(&evidence, database, 8, &selection, &kind, &mut state, None), Err(Invalid::Downgrade));
    assert_eq!(state, before);
}
