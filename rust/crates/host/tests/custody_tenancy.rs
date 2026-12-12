#![cfg(feature = "hosted")]
#![recursion_limit = "256"]

mod fixtures;

use std::{num::NonZeroU64, sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
#[cfg(feature = "shard")]
use rtdb_shard::WriterShards as _;
use rtdb_tx::{publication::{Part, PartCell, PartKey, PublicationId}, transact::{FencePremises, Receipt}};
use rtdb_typed::{
    fence::{FenceIssuer, FenceLineage, FenceNamespace, LineageStamp},
    model::{PlaceBy, TableDef, TableName},
    submit::{self, Mutation, PutRow, Submit, SubmitSeal},
    tenancy::{SeatEdit, SetTenancy, TenancyClaim, TenancyMatch, TenancySeat, digest},
};
use rtdb_value::{cell::{Cell, KeyHashRange}, coord::{DatabaseId, LogId}, error::Result, labels::DecisionVisibility, timestamp::Timestamp};
use rtdb_writer::{WriterHandle, publication::PublicationAdmission};
use uuid::Uuid;

use fixtures::hosted_cell::HostedCell;

const PARENT: Uuid = Uuid::from_u128(0x435553544f44595f54454e414e435901);
const CHILD: Uuid = Uuid::from_u128(0x435553544f44595f54454e414e435902);
const FAMILY: &[u8] = b"custody";
const MEMBER: &[u8] = b"custody\0deadbeef";
const LEFT: [u8; 32] = [7; 32];
const RIGHT: [u8; 32] = [8; 32];

struct FixedCellStamp(LineageStamp);

#[async_trait::async_trait]
impl rtdb_writer::FenceRegisters for FixedCellStamp {
    async fn enroll(
        &self, _: &rtdb_store::register::Cell, _: FenceNamespace, _: DatabaseId, _: DatabaseId,
    ) -> Result<()> { Ok(()) }

    async fn current_lineage(&self, _: &rtdb_store::register::Cell, _: FenceNamespace) -> Result<LineageStamp> {
        Ok(self.0.clone())
    }
}

struct Fixture {
    cell: HostedCell,
    writer: WriterHandle,
    clock: Arc<AtomicI64>,
    issuer: FenceIssuer,
}

async fn open() -> Fixture {
    let lineage = FenceLineage::first(DatabaseId::from_uuid(PARENT));
    let issuer = FenceIssuer { generation: NonZeroU64::MIN, store_epoch: 0, lineage };
    let registers = Arc::new(FixedCellStamp(LineageStamp::new(issuer, Default::default(), lineage).unwrap()));
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::with_fence_registers({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    }, registers);
    cell.create(PARENT).await;
    let writer = cell.writer(PARENT, 1).await;
    Fixture { cell, writer, clock, issuer }
}

fn table(name: &str) -> TableName { TableName::new("app", name).unwrap() }

fn range() -> KeyHashRange { KeyHashRange::new(0xdead_be00, 0xdead_c000).unwrap() }

fn define(table: &TableName, principal: [u8; 32]) -> Mutation {
    Mutation::Define(TableDef {
        table: table.clone(), columns: vec![], indexes: vec![], valid_time: false, expires: false,
        place_by: Some(PlaceBy::sliced(FenceNamespace(principal))),
    })
}

fn put(table: &TableName, id: u8) -> Mutation {
    Mutation::Put { table: table.clone(), row: PutRow {
        id: vec![id], place: MEMBER.to_vec(), units: Default::default(), valid_from: None, valid_to: None,
        expires: None, columns: Default::default(),
    } }
}

fn edit(table: &TableName, issuer: FenceIssuer, replaced: Option<TenancyMatch>, holder: Option<&[u8]>) -> Mutation {
    Mutation::SetTenancy(SetTenancy {
        table: table.clone(), family: FAMILY.to_vec(), issued_under: Some(issuer),
        edit: SeatEdit {
            replaced: replaced.into_iter().collect(),
            seats: holder.into_iter().map(|name| TenancySeat { range: range(), participant: digest(name), claims_required: true }).collect(),
            vacate: holder.is_none().then(range).into_iter().collect(), decision: digest(holder.unwrap_or(b"vacate")),
        },
    })
}

fn claim(table: &TableName, holder: &[u8], receipt: &Receipt) -> TenancyClaim {
    TenancyClaim {
        table: table.clone(), family: FAMILY.to_vec(),
        expected: TenancyMatch {
            range: range(), participant: digest(holder), tenure: NonZeroU64::new(receipt.basis.position()).unwrap(),
        },
    }
}

async fn send(
    fixture: &Fixture, writer: &WriterHandle, principal: [u8; 32], retry: u8,
    ops: Vec<Mutation>, claims: Vec<TenancyClaim>,
) -> Result<Receipt> {
    fixture.clock.fetch_add(10, Ordering::SeqCst);
    let bind = writer.adapter_writer().await?;
    let head = writer.confirmed_head().await?;
    let request = Submit {
        database_id: bind.db_log.bytes(), retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None,
    };
    writer.adapter_submit_with_fences(
        bind.epoch, principal, request, SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
        Default::default(), None, Default::default(), FencePremises { claims: vec![], expected_incarnation: Some(head.meta.fence_incarnation()) },
        claims, None, None,
    ).await.map(|(receipt, _)| {
        assert!(matches!(receipt.adapter, Some(submit::Evidence::Applied { .. })));
        receipt
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "shard")]
async fn hosted_tenancy_colocation_adopts_both_live_givers() {
    use rtdb_database::{DatabaseHandle, feeds::AdapterReadEvidence::None as NoEvidence, serving::HostedDatabase};
    use rtdb_typed::{filter::{Predicate, ValidSelect}, query::{Answer, Projection, Query, Shape}};
    use rtdb_value::labels::ReaderScope;

    let fixture = open().await;
    let writer = &fixture.writer;
    let table = table("moving");
    send(&fixture, writer, LEFT, 1, vec![define(&table, LEFT)], vec![]).await.unwrap();
    let head = writer.confirmed_head().await.unwrap();
    let members: [&[u8]; 2] = [b"custody\0deadbe40", b"custody\0deadbf40"];
    let cells = members.map(|member| {
        let key = rtdb_value::place::row_key(member, &[1]);
        let (Cell::At(cell), _) = rtdb_tx::typed::placer::place_row(&head, &table, &key).unwrap() else { panic!("sliced member") };
        cell
    });
    let base = cells[0] & 0xffff_ffff_0000_0000;
    writer.start_shards_with(std::num::NonZeroU32::new(3).unwrap()).await.unwrap();
    for (index, cell) in cells.into_iter().enumerate() {
        let outside = base + 0x1000 * (index as u64 + 1);
        writer.split_shard(ShardId::HOME, ShardId(index as u32 + 1), vec![
            PlaceRange::of_cells(outside, u128::from(outside + 1)),
            PlaceRange::of_cells(cell, u128::from(cell + 1)),
        ]).await.unwrap();
        let Mutation::Put { table: target, mut row } = put(&table, 1) else { unreachable!() };
        row.place = members[index].to_vec();
        send(&fixture, writer, LEFT, 2 + index as u8, vec![Mutation::Put { table: target, row }], vec![]).await.unwrap();
    }
    let seat = send(&fixture, writer, LEFT, 4, vec![edit(&table, fixture.issuer, None, Some(b"keeper"))], vec![]).await.unwrap();
    let place = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reads = writer.shard_reads().await.unwrap().unwrap();
            let placement = &reads.placement;
            if placement.version() > seat.basis.position()
                && cells.iter().all(|cell| placement.owner(Cell::At(*cell)).shard == ShardId::HOME)
                && placement.flushed_places().next().is_none()
            {
                return placement.version();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    writer.flush().await.unwrap();
    let head = writer.confirmed_head().await.unwrap();
    assert!(head.catalog().merge_composed(rtdb_value::coord::Version(place)));
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(fixture.writer)), Arc::clone(&fixture.cell.memory));
    let tenancy = driver.read_tenancy(
        &table.table_ref(), FAMILY, range(), std::num::NonZeroUsize::MIN, rtdb_value::coord::Version(place),
        &ReaderScope::Unrestricted, None,
    ).await.unwrap();
    assert!(matches!(tenancy.evidence, rtdb_history::certificate::CutEvidence::Certified(_)));
    assert_eq!(tenancy.spans.len(), 1);
    assert_eq!(tenancy.spans[0].span.participant, digest(b"keeper"));
    assert_eq!(tenancy.spans[0].owners[0].shard, ShardId::HOME.0);
    let query = Query {
        predicate: Predicate {
            table, places: members.into_iter().map(<[u8]>::to_vec).collect(), families: Default::default(),
            valid: ValidSelect::All, filter: None,
        },
        shape: Shape::PrimaryRows { project: Projection::All, limit: 3, after: None },
        staged: Default::default(), section_after: None,
    };
    let (mut read, _) = driver.adapter_read(
        vec![query], None, NoEvidence, &ReaderScope::Unrestricted, &tokio_util::sync::CancellationToken::new(), false,
    ).await.unwrap();
    let Answer::Rows { rows, resume } = read.answers.remove(0).answer else { panic!("rows from both giver roots") };
    assert!(resume.is_none());
    assert_eq!(rows.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "shard")]
async fn equal_family_names_stay_isolated_across_hosted_namespaces() {
    let fixture = open().await;
    let writer = &fixture.writer;
    let (left, right) = (table("left"), table("right"));
    send(&fixture, writer, LEFT, 1, vec![define(&left, LEFT)], vec![]).await.unwrap();
    send(&fixture, writer, RIGHT, 2, vec![define(&right, RIGHT)], vec![]).await.unwrap();
    let head = writer.confirmed_head().await.unwrap();
    let key = rtdb_value::place::row_key(MEMBER, &[1]);
    let (left_cell, _) = rtdb_tx::typed::placer::place_row(&head, &left, &key).unwrap();
    let (right_cell, _) = rtdb_tx::typed::placer::place_row(&head, &right, &key).unwrap();
    let (Cell::At(left_cell), Cell::At(right_cell)) = (left_cell, right_cell) else { panic!("sliced cells") };
    assert_ne!(left_cell >> 32, right_cell >> 32);
    let base = left_cell & 0xffff_ffff_0000_0000;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Cells {
        start: (base + u64::from(range().start())).to_be_bytes(), end: Some((base + range().end()).to_be_bytes()),
    }]).await.unwrap();
    let seated_left = send(&fixture, writer, LEFT, 3, vec![edit(&left, fixture.issuer, None, Some(b"left"))], vec![]).await.unwrap();
    let seated_right = send(&fixture, writer, RIGHT, 4, vec![edit(&right, fixture.issuer, None, Some(b"right"))], vec![]).await.unwrap();
    let left_claim = claim(&left, b"left", &seated_left);
    let right_claim = claim(&right, b"right", &seated_right);
    let refused = send(&fixture, writer, LEFT, 5, vec![put(&left, 1), put(&right, 1)], vec![left_claim.clone()]).await.unwrap_err();
    assert_eq!(refused.code, rtdb_typed::errors::TENANCY_CLAIM_MISSING);
    send(&fixture, writer, LEFT, 6, vec![put(&left, 1), put(&right, 1)], vec![left_claim, right_claim]).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hosted_child_reseats_transfers_and_vacates_an_inherited_span() {
    let fixture = open().await;
    let table = table("custody");
    let writer = &fixture.writer;
    send(&fixture, writer, LEFT, 1, vec![define(&table, LEFT)], vec![]).await.unwrap();
    let original = send(&fixture, writer, LEFT, 2, vec![edit(&table, fixture.issuer, None, Some(b"parent"))], vec![]).await.unwrap();
    let original = claim(&table, b"parent", &original);
    let image = writer.fork_image(CHILD, ForkFrom::Head, None, Duration::from_secs(86_400), None, None).await.unwrap();
    fixture.cell.logs().bear(CHILD, &image).await.unwrap();
    let child = fixture.cell.writer(CHILD, 1).await;
    let refused = send(&fixture, &child, LEFT, 3, vec![put(&table, 1)], vec![original.clone()]).await.unwrap_err();
    assert_eq!(refused.code, rtdb_typed::errors::TENANCY_UNSEATED);
    let reseated = send(&fixture, &child, LEFT, 4, vec![edit(&table, fixture.issuer, Some(original.expected), Some(b"child"))], vec![]).await.unwrap();
    let child_seat = claim(&table, b"child", &reseated);
    let transferred = send(&fixture, &child, LEFT, 5, vec![edit(&table, fixture.issuer, Some(child_seat.expected), Some(b"receiver"))], vec![]).await.unwrap();
    let child_seat = claim(&table, b"receiver", &transferred);
    send(&fixture, &child, LEFT, 6, vec![put(&table, 1)], vec![child_seat.clone()]).await.unwrap();
    send(&fixture, &child, LEFT, 7, vec![edit(&table, fixture.issuer, Some(child_seat.expected), None)], vec![]).await.unwrap();
    send(&fixture, &child, LEFT, 8, vec![put(&table, 2)], vec![]).await.unwrap();
    send(&fixture, writer, LEFT, 9, vec![put(&table, 2)], vec![original]).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hosted_publish_refuses_a_part_staged_under_the_previous_tenure() {
    let fixture = open().await;
    let table = table("custody");
    let writer = &fixture.writer;
    send(&fixture, writer, LEFT, 1, vec![define(&table, LEFT)], vec![]).await.unwrap();
    let seated = send(&fixture, writer, LEFT, 2, vec![edit(&table, fixture.issuer, None, Some(b"old"))], vec![]).await.unwrap();
    let original = claim(&table, b"old", &seated);
    let bind = writer.adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bind, grant: None };
    let id = PublicationId { database: LogId::of(DatabaseId::from_uuid(PARENT)), principal: LEFT, key: vec![10; 16] };
    let head = writer.confirmed_head().await.unwrap();
    let (cell, _) = rtdb_tx::typed::placer::place_row(&head, &table, &rtdb_value::place::row_key(MEMBER, &[1])).unwrap();
    let part_key = PartKey { cell: PartCell::at(cell), name: b"custody".to_vec() };
    let body = Part::new(vec![], vec![put(&table, 1)], None).unwrap().with_tenancy_claims(vec![original.clone()]);
    fixture.clock.fetch_add(10, Ordering::SeqCst);
    let staged = writer.stage_publication_part(admission, id.clone(), part_key, None, body).await.unwrap();
    let transfer_id = PublicationId { database: id.database, principal: LEFT, key: vec![11; 16] };
    let transfer_key = PartKey { cell: PartCell::HOME, name: b"transfer".to_vec() };
    let transfer = Part::new(vec![], vec![edit(&table, fixture.issuer, Some(original.expected), Some(b"new"))], None).unwrap()
        .with_expected_incarnation(Some(head.meta.fence_incarnation())).unwrap();
    fixture.clock.fetch_add(10, Ordering::SeqCst);
    let transfer = writer.stage_publication_part(admission, transfer_id.clone(), transfer_key, None, transfer).await.unwrap();
    fixture.clock.fetch_add(10, Ordering::SeqCst);
    let (current, _) = writer.publish_publication_with_edep(
        admission, transfer_id, transfer.manifest, None, None, DecisionVisibility::unrestricted(),
        SubmitSeal::ReceiptOnly, Default::default(), None, None,
    ).await.unwrap();
    fixture.clock.fetch_add(10, Ordering::SeqCst);
    let refused = writer.publish_publication_with_edep(
        admission, id, staged.manifest, None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly, Default::default(), None, None,
    ).await.unwrap_err();
    assert_eq!(refused.code, rtdb_typed::errors::TENANCY_TENURE);
    assert_eq!(refused.context.get("tenure").and_then(|value| value.as_u64()), Some(current.basis.position()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tenancy_proves_the_single_log_edition_at_each_cut() {
    use rtdb_database::{DatabaseHandle, serving::HostedDatabase};
    use rtdb_history::certificate::CutEvidence;
    use rtdb_value::{coord::Version, labels::ReaderScope};

    let fixture = open().await;
    let table = table("single_log");
    let definition = send(&fixture, &fixture.writer, LEFT, 1, vec![define(&table, LEFT)], vec![]).await.unwrap();
    let seat = send(&fixture, &fixture.writer, LEFT, 2, vec![edit(&table, fixture.issuer, None, Some(b"keeper"))], vec![]).await.unwrap();
    let expected = claim(&table, b"keeper", &seat);
    let later = send(&fixture, &fixture.writer, LEFT, 3, vec![put(&table, 1)], vec![expected.clone()]).await.unwrap();
    let vacant = send(&fixture, &fixture.writer, LEFT, 4,
        vec![edit(&table, fixture.issuer, Some(expected.expected), None)], vec![],
    ).await.unwrap();
    let writer = Arc::new(fixture.writer);
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&fixture.cell.memory));
    let table = table.table_ref();
    let read = |version| driver.read_tenancy(&table, FAMILY, range(), std::num::NonZeroUsize::MIN, Version(version),
        &ReaderScope::Unrestricted, None);
    for version in [definition.basis.position(), vacant.basis.position()] {
        let empty = read(version).await.unwrap();
        assert!(empty.spans.is_empty());
        let CutEvidence::SingleLog { tenancy: None, frame } = empty.evidence else { panic!("empty single-log edition") };
        assert_eq!(frame.opening.header.tenancy(), None);
    }
    let mut commitments = Vec::new();
    for version in [seat.basis.position(), later.basis.position()] {
        let page = read(version).await.unwrap();
        let CutEvidence::SingleLog { tenancy: Some(_), frame } = page.evidence else { panic!("single-log tenancy proof") };
        assert!(!frame.opening.header.placed());
        let commitment = frame.opening.header.tenancy().unwrap();
        assert_eq!(commitment.tree.size, 1);
        assert_eq!(commitment.incarnation_marker, Version(0));
        commitments.push(commitment);
        let [span] = page.spans.as_slice() else { panic!("one authenticated span") };
        assert!(span.seated);
        assert_eq!(span.span.participant, digest(b"keeper"));
        assert_eq!(span.span.tenure, seat.basis.position());
        assert_eq!((span.owners[0].shard, span.owners[0].epoch), (ShardId::HOME.0, 0));
    }
    assert_eq!(commitments[0], commitments[1]);

    fixture.clock.fetch_add(10, Ordering::SeqCst);
    writer.restore_to(seat.system_time, None).await.unwrap();
    let marker = writer.confirmed_head().await.unwrap().meta.fence_incarnation().marker;
    assert!(marker > vacant.basis.version());
    let restored = read(marker.0).await.unwrap();
    let CutEvidence::SingleLog { tenancy: Some(_), frame } = restored.evidence else { panic!("restored single-log tenancy proof") };
    let commitment = frame.opening.header.tenancy().unwrap();
    assert_eq!(commitment.tree, commitments[0].tree);
    assert_eq!(commitment.incarnation_marker, marker);
    let [span] = restored.spans.as_slice() else { panic!("one restored span") };
    assert!(!span.seated);
    assert_eq!(span.span.tenure, seat.basis.position());
}
