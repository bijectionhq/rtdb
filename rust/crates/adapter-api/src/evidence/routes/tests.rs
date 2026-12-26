use super::*;
use bytes::Bytes;
use wire::{route_change::Change, route_snapshot_page::Remainder};

fn listing() -> wire::RouteSnapshotPage {
    wire::RouteSnapshotPage {
        pool: "source".into(), position: 7,
        remainder: Some(Remainder::Complete(Default::default())), ..Default::default()
    }.counted()
}

#[test]
fn replacing_hints_needs_a_counted_readable_page_at_the_original_position() {
    let mut page = listing();
    assert!(page.clone().replacement("source", None).is_ok());
    page.listed = None;
    assert!(page.clone().replacement("source", None).is_err());
    page.unread.push(wire::UnreadRoute { database_id: Bytes::from_static(&[7; 16]), ..Default::default() });
    assert!(page.counted().replacement("source", None).is_err());

    let mut page = listing();
    let cursor = Some((7, &b"old"[..]));
    page.remainder = Some(Remainder::Continuation(Bytes::from_static(b"old")));
    assert!(page.clone().replacement("source", cursor).is_err());
    page.remainder = Some(Remainder::Continuation(Bytes::from_static(b"new")));
    page.position = 8;
    assert!(page.clone().replacement("source", cursor).is_err());
    page.position = 7;
    // A row can move while the listing is open. The follow from 7 will catch it.
    page.routes.push(wire::RoutedDatabase {
        database_id: Bytes::from_static(&[1; 16]), pool: "source".into(), position: 9, route_generation: 2,
    });
    let next = page.counted().replacement("source", cursor).unwrap();
    assert_eq!(next.position, 7);
    assert_eq!(next.next.as_deref(), Some(&b"new"[..]));
}

#[test]
fn the_first_page_alone_can_state_one_covered_pool_mark() {
    let mark = |pool: &str, position| wire::ClosedRoutePool { pool: pool.into(), position };
    let page = |closed, draining| wire::RouteSnapshotPage {
        closed_pools: closed, draining_pools: draining, ..listing()
    }.counted();
    let drain = mark("source", 4);
    let closed = mark("source", 7);
    for (snapshot, expected) in [
        (page(vec![], vec![drain.clone()]), Standing::Draining(4)),
        (page(vec![closed.clone()], vec![]), Standing::Closed(7)),
    ] {
        assert_eq!(snapshot.clone().replacement("source", None).unwrap().standing, Some(expected));
        assert!(snapshot.replacement("source", Some((7, b"continued"))).is_err());
    }
    for invalid in [
        page(vec![closed.clone()], vec![drain.clone()]),
        page(vec![closed.clone(), closed], vec![]),
        page(vec![], vec![drain.clone(), drain]),
        page(vec![], vec![mark("source", 0)]),
        page(vec![mark("source", 8)], vec![]),
        page(vec![], vec![mark("another", 4)]),
    ] {
        assert!(invalid.replacement("source", None).is_err());
    }
    assert_eq!(listing().replacement("source", Some((7, b"continued"))).unwrap().standing, None);
}

fn journal(pool: &str, change: Change, generation: u64) -> wire::RouteChangesPage {
    wire::RouteChangesPage {
        pool: pool.into(),
        changes: vec![wire::RouteChange {
            position: 13, database_id: Bytes::from_static(&[7; 16]), route_generation: generation, change: Some(change),
        }],
    }
}

#[test]
fn moves_belong_to_one_side_at_an_exact_journal_position() {
    let moved = Change::Moved(wire::RouteMoved { from_pool: "source".into(), to_pool: "destination".into() });
    assert!(journal("source", moved.clone(), 2).following("source", 12).is_err());
    assert!(journal("destination", moved.clone(), 1).following("destination", 12).is_err());
    let page = journal("destination", moved, 2);
    assert!(page.clone().following("destination", 11).is_err());
    assert!(page.clone().following("destination", u64::MAX).is_err());
    let accepted = page.following("destination", 12).unwrap();
    assert_eq!(accepted.position, 13);
    assert_eq!(accepted.events, vec![(13, Event::Moved(Move {
        database: [7; 16], generation: 2, from: "source".into(), to: "destination".into(),
    }))]);
    let reserved = Change::MoveReserved(wire::RouteMoveReserved { from_pool: "source".into(), to_pool: "destination".into() });
    assert!(journal("source", reserved.clone(), 1).following("source", 12).is_ok());
    assert!(journal("destination", reserved, 1).following("destination", 12).is_err());
    let invalid = Change::Gone(wire::RouteGone { from_pool: "ingress".into() });
    assert!(journal("source", invalid, 1).following("source", 12).is_err());
}

#[test]
fn neither_a_retained_cursor_nor_a_drain_can_be_reinterpreted_as_final() {
    let expired = wire::RouteCursorExpired { pool: "source".into(), floor: 12 };
    assert!(expired.clone().below_retention("source", 10).is_ok());
    assert!(expired.clone().below_retention("source", 11).is_err());
    assert!(expired.below_retention("other", 10).is_err());
    use operator::{PoolRetirementMode, retire_pool_reply::Outcome};
    let answer = operator::RetirePoolReply {
        outcome: Some(Outcome::Draining(operator::PoolDraining { pool: "source".into(), position: 4 })),
    };
    assert!(answer.clone().receipt("source", PoolRetirementMode::BeginDrain).is_ok());
    assert!(answer.clone().receipt("other", PoolRetirementMode::BeginDrain).is_err());
    assert!(answer.receipt("source", PoolRetirementMode::RetireIfEmpty).is_err());
}
