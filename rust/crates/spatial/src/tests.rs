use rtdb_budget::memory::MemoryBudget;
use rtdb_geometry::{Coords, Geometry, GeometrySpace, GeometryWork, Kind};
use rtdb_value::{id::Iid, spatial_geometry::SpatialValue};

use crate::{
    Predicate,
    kernel::Location,
    postings::{self, Partition, Postings},
};

fn point(longitude: f64, latitude: f64) -> Vec<u8> {
    let geometry = Geometry::new(
        Kind::Point,
        Coords::Point([longitude, latitude]),
        GeometrySpace::wgs84_xy(),
    );
    SpatialValue::Geometry(&geometry.wkb()).encode().unwrap()
}

async fn checked_candidates(
    bytes: Vec<u8>,
    stats: &[u8],
    partition: Option<Partition>,
    ranges: &[rtdb_geometry::KeyRange],
    memory: &std::sync::Arc<MemoryBudget>,
    check: impl Fn() -> rtdb_value::error::Result<()>,
    insert: impl FnMut(Iid) -> rtdb_value::error::Result<()>,
) -> rtdb_value::error::Result<()> {
    let bytes = bytes::Bytes::from(bytes);
    let root = postings::Root::decode(stats, bytes.len() as u64)?;
    postings::candidates(root, partition, ranges, memory, check, async |range| {
        Ok(bytes.slice(range.start as usize..range.end as usize))
    }, insert).await
}

#[test]
fn tagged_wkb_geometry_and_positions_decode_and_produce_posting_keys() {
    let mut work = GeometryWork::default();
    let wkb = Geometry::new(Kind::Point, Coords::Point([1.0, 2.0]), GeometrySpace::wgs84_xy()).wkb();
    let geom = Location::decode(&SpatialValue::Geometry(&wkb).encode().unwrap(), &mut work).unwrap();
    assert!(geom.is_point_geometry());
    let pos_no_acc = Location::decode(&SpatialValue::Position { point: &wkb, accuracy: None }.encode().unwrap(), &mut work).unwrap();
    assert!(!pos_no_acc.is_point_geometry());
    let pos_acc = Location::decode(&SpatialValue::Position { point: &wkb, accuracy: Some(5.0) }.encode().unwrap(), &mut work).unwrap();
    assert!(!pos_acc.is_point_geometry());
    assert_eq!(geom.keys(&mut work).unwrap().as_slice().len(), 1);
    assert_eq!(pos_no_acc.keys(&mut work).unwrap().as_slice().len(), 1);
    assert_eq!(pos_acc.keys(&mut work).unwrap().as_slice().len(), 1);

    let line_wkb = Geometry::new(Kind::LineString, Coords::Points(vec![[0.0, 0.0], [1.0, 1.0]]), GeometrySpace::wgs84_xy()).wkb();
    let invalid_pos = SpatialValue::Position { point: &line_wkb, accuracy: None }.encode().unwrap();
    assert_eq!(Location::decode(&invalid_pos, &mut work).err().unwrap().code, "rtdb.spatial/invalid");
}

#[test]
fn spatial_preparation_moves_the_decoded_coordinates_and_returns_them_on_refusal() {
    let build = || Geometry::new(
        Kind::LineString,
        Coords::Points(vec![[0.0, 0.0], [1.0, 1.0]]),
        GeometrySpace::wgs84_xy(),
    );
    let origin = build();
    let Coords::Points(points) = &origin.coords else { unreachable!() };
    let original = points.as_ptr();
    let predicate = Predicate::WithinDistance(100.0);
    let mut work = GeometryWork::default();
    let prepared = predicate.prepare_geometry(origin, &mut work, |_, _| Ok(())).unwrap();
    let Coords::Points(points) = &prepared.coords else { unreachable!() };
    assert_eq!(points.as_ptr(), original);

    let origin = build();
    let Coords::Points(points) = &origin.coords else { unreachable!() };
    let original = points.as_ptr();
    let mut work = GeometryWork::default();
    let error = predicate.prepare_geometry(origin, &mut work, |_, _| Err(postings::work_limit()));
    let Err((returned, error)) = error else { panic!("expected preparation refusal") };
    let Coords::Points(points) = returned.coords else { unreachable!() };
    assert_eq!(points.as_ptr(), original);
    assert_eq!(error.code, postings::work_limit().code);
}

#[tokio::test]
async fn spatial_arrow_posting_covers_keep_points_across_the_antimeridian_and_exclude_other_partitions() {
    let cases = [(179.999, 0.0, -179.999, 0.0), (34.0, 90.0, -31.0, 90.0)];
    for (row_lon, row_lat, query_lon, query_lat) in cases {
        let mut work = GeometryWork::default();
        let row = Location::decode(&point(row_lon, row_lat), &mut work).unwrap();
        let origin = Location::decode(&point(query_lon, query_lat), &mut work).unwrap();
        let radius = Predicate::WithinDistance(500.0);
        assert_eq!(
            radius.evaluate(&row, &origin.geometry, None, &mut work).unwrap(),
            Some(None)
        );
        let prepared = radius.prepare_geometry(origin.geometry, &mut work, |_, _| Ok(())).unwrap();
        let cover = radius.cover(&prepared, &mut work).unwrap().unwrap();
        let selected = Partition::of([b"east".as_slice()]);
        let elsewhere = Partition::of([b"west".as_slice()]);
        let wanted = Iid([1; 16]);
        let memory = MemoryBudget::new(4 << 20);
        let mut file = Postings::new(&memory).unwrap();
        file.append(selected, wanted, row.keys(&mut work).unwrap().as_slice())
            .unwrap();
        file.append(elsewhere, Iid([2; 16]), row.keys(&mut work).unwrap().as_slice())
            .unwrap();
        let output = tempfile::NamedTempFile::new().unwrap();
        let (length, stats) = file
            .write(
                |schema, limit, memory| rtdb_format::ipc::ArrowFileWriter::new_bounded_reserved(output.reopen().unwrap(), schema, limit, memory),
                &tokio_util::sync::CancellationToken::new(),
            )
            .unwrap();
        let mut bytes = std::fs::read(output.path()).unwrap();
        assert_eq!(length, bytes.len() as u64);
        assert!(bytes.starts_with(b"ARROW1"));
        let mut hits = Vec::new();
        checked_candidates(
            bytes.clone(),
            &stats,
            Some(selected),
            &cover,
            &memory,
            || Ok(()),
            |iid| {
                hits.push(iid);
                Ok(())
            },
        ).await
        .unwrap();
        assert_eq!(hits, [wanted]);
        hits.clear();
        checked_candidates(
            bytes.clone(),
            &stats,
            None,
            &cover,
            &memory,
            || Ok(()),
            |iid| {
                hits.push(iid);
                Ok(())
            },
        ).await
        .unwrap();
        hits.sort_unstable();
        assert_eq!(hits, [wanted, Iid([2; 16])]);
        let error = checked_candidates(
            bytes.clone(),
            &stats,
            None,
            &cover,
            &memory,
            || Err(postings::cancelled()),
            |_| panic!("cancelled posting traversal produced a candidate"),
        ).await
        .unwrap_err();
        assert_eq!(error.code, "rtdb.spatial/cancelled");
        *bytes.last_mut().unwrap() ^= 1;
        assert!(
            checked_candidates(
                bytes,
                &stats,
                Some(selected),
                &cover,
                &memory,
                || Ok(()),
                |_| Ok(())
            ).await
            .is_err()
        );
    }
}

#[tokio::test]
async fn spatial_arrow_postings_seek_across_page_boundaries() {
    let memory = MemoryBudget::new(32 << 20);
    let partition = Partition::of([b"area".as_slice()]);
    let iid = Iid([9; 16]);
    let boundary = 16_384;
    let write = |keys: Vec<_>, duplicates| {
        let mut postings = Postings::new(&memory).unwrap();
        postings.append(partition, iid, &keys).unwrap();
        if duplicates {
            postings.append(partition, iid, &[boundary, boundary - 1]).unwrap();
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        let (_, stats) = postings.write(
            |schema, limit, memory| rtdb_format::ipc::ArrowFileWriter::new_bounded_reserved(file.reopen().unwrap(), schema, limit, memory),
            &tokio_util::sync::CancellationToken::new(),
        ).unwrap();
        (std::fs::read(file.path()).unwrap(), stats)
    };

    let (bytes, stats) = write((0..=boundary + 1).collect(), false);
    let (reordered, reordered_stats) = write((0..=boundary + 1).rev().collect(), true);
    assert_eq!(bytes, reordered);
    assert_eq!(stats, reordered_stats);
    let mut selected = Vec::new();
    checked_candidates(
        bytes,
        &stats,
        Some(partition),
        &[rtdb_geometry::KeyRange {
            start: boundary - 1,
            end: boundary,
        }],
        &memory,
        || Ok(()),
        |iid| {
            selected.push(iid);
            Ok(())
        },
    ).await
    .unwrap();
    assert_eq!(selected, [iid, iid]);
}
