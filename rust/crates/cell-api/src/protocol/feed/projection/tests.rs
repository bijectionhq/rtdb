use std::num::NonZeroUsize;

use rtdb_session::feeds::retained_changes::{GroupAdmission, Retained, feed::{Poll, Wait}};

use super::*;
use crate::protocol::{Row, select_changes, validate};

fn effects() -> Vec<Effect<'static, FeedValue<'static>>> {
    vec![
        Effect::Key {
            key: b"a",
            group: FeedValue::Put(b"\x00\xff"),
        },
        Effect::Key {
            key: b"b",
            group: FeedValue::Counter(-4),
        },
        Effect::Key {
            key: b"c",
            group: FeedValue::Delete,
        },
        Effect::Erase {
            scope: KeyRange::new(b"c", Some(b"e")).unwrap(),
        },
    ]
}

fn request(projection: proto::ChangeProjection) -> proto::SealedChangesRequest {
    proto::SealedChangesRequest {
        database_id: Bytes::from_static(&[21; 16]),
        projection: projection.into(),
        table: Some(proto::Table {
            schema: "public".into(),
            name: "items".into(),
        }),
        ..Default::default()
    }
}

fn selected<'a>(
    entries: &'a [Option<Vec<Effect<'a, FeedValue<'a>>>>],
    request: &proto::SealedChangesRequest,
) -> FeedPage<'a, FeedValue<'a>> {
    let history = Retained {
        trimmed_through: 0,
        history_floor: 0,
        entries,
    };
    let Poll::Ready(page) = select_changes(
        history,
        request,
        2,
        Wait::Immediate,
        NonZeroUsize::new(2).unwrap(),
        |_, _| GroupAdmission {
            visible: true,
            withheld: false,
            latest_erasure: None,
        },
    )
    .unwrap() else {
        panic!("expected a selected change page")
    };
    page
}

fn cut(request: &proto::SealedChangesRequest, position: u64) -> proto::Cut {
    proto::Cut {
        database_id: request.database_id.clone(),
        position,
        time_micros: Some(87),
    }
}

#[test]
fn adapter_change_projection_keeps_the_batch_and_opaque_typed_rows() {
    let request = request(proto::ChangeProjection::Full);
    let entries = [Some(effects()), None];
    let page = selected(&entries, &request);
    assert_eq!(page.inspected_through(), 2);

    let (page, rows) = page
        .into_wire(request.table.as_ref().unwrap(), cut(&request, 2))
        .unwrap();
    validate::sealed_change_page(&page, &rows, &request).unwrap();
    assert_eq!(page.after, 0);
    assert_eq!(page.through, Some(cut(&request, 2)));
    assert_eq!(page.admitted_through, 2);
    assert_eq!(page.seen, 2);
    let group = &page.groups[0];
    assert_eq!(group.at, 1);
    assert_eq!(group.touches.len(), 4);
    assert!(matches!(group.touches[0].target, Some(Target::Put(_))));
    assert!(matches!(group.touches[1].target, Some(Target::Counter(_))));
    assert!(matches!(group.touches[2].target, Some(Target::Delete(_))));
    assert!(matches!(group.touches[3].target, Some(Target::Erase(_))));
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows.get(0),
        Some(Row {
            key: b"a",
            value: Some(b"\x00\xff"),
            counter: None,
        })
    );
    assert_eq!(rows.get(1).unwrap().counter, Some(-4));
    assert_eq!(rows.get(2).unwrap().value, None);
}

#[test]
fn adapter_change_projection_preserves_keys_only_and_selected_range_indices() {
    let mut request = request(proto::ChangeProjection::FirstTouch);
    request.ranges = vec![
        proto::ByteRange {
            start: Bytes::from_static(b"a"),
            end: Some(Bytes::from_static(b"b")),
        },
        proto::ByteRange {
            start: Bytes::from_static(b"c"),
            end: Some(Bytes::from_static(b"d")),
        },
    ];
    let entries = [Some(effects()), None];
    let table = request.table.as_ref().unwrap();
    let wrong = selected(&entries, &request).into_wire(table, cut(&request, 2));
    assert!(matches!(wrong, Err(refusal::Reason::IncompleteHistory(_))));

    let (page, rows) = selected(&entries, &request)
        .into_wire(table, cut(&request, 1))
        .unwrap();
    validate::sealed_change_page(&page, &rows, &request).unwrap();
    assert_eq!(page.admitted_through, 2);
    assert_eq!(page.through, Some(cut(&request, 1)));
    assert_eq!(page.groups[0].matched_ranges, [0, 1]);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows.get(0).unwrap().key, b"a");
    assert_eq!(rows.get(0).unwrap().value, None);
    assert_eq!(rows.get(1).unwrap().key, b"c");
    assert!(matches!(
        page.groups[0].touches[2].target,
        Some(Target::Erase(_))
    ));
}
