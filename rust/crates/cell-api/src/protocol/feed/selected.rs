use std::{future::Future, num::NonZeroUsize, time::Duration};

use rtdb_session::feeds::retained_changes::{Basis, GroupAdmission, Retained, feed::{self, Effect, FirstTouchPage, KeyRange, Poll, Request, SelectedPage, Selection, Wait}};

use rtdb_effects::Monotonic;

use crate::protocol::{Outcome, proto};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FeedProjection {
    Full,
    FirstTouch,
}

pub enum FeedPage<'a, G> {
    Full(SelectedPage<'a, G>),
    FirstTouch(FirstTouchPage<'a>),
}

/// Select changes from the authorized table's applied snapshot.
/// The caller supplies the maximum selected groups and the per-group admission.
pub fn select_changes<'a, G>(
    history: Retained<'a, Effect<'a, G>>,
    request: &proto::SealedChangesRequest,
    seen: u64,
    wait: Wait,
    max_groups: NonZeroUsize,
    admit: impl FnMut(Basis, &Effect<'a, G>) -> GroupAdmission,
) -> Outcome<Poll<FeedPage<'a, G>>> {
    let invalid = || proto::refusal::Reason::IncompleteHistory(proto::Empty {});
    let ranges = request
        .ranges
        .iter()
        .map(|range| KeyRange::new(&range.start, range.end.as_deref()).ok_or_else(invalid))
        .collect::<Result<Vec<_>, _>>()?;
    let selection = if ranges.is_empty() {
        Selection::All
    } else {
        Selection::Ranges(&ranges)
    };
    let limit_groups = NonZeroUsize::new(request.limit_groups as usize)
        .map_or(max_groups, |requested| requested.min(max_groups));
    let projection = match request.projection() {
        proto::ChangeProjection::Full => FeedProjection::Full,
        proto::ChangeProjection::FirstTouch => FeedProjection::FirstTouch,
        proto::ChangeProjection::Unspecified => return Err(invalid()),
    };
    select(
        &request.database_id,
        history,
        Request {
            after: request.after,
            through: request.through,
            selection,
            wait,
            limit_groups: Some(limit_groups),
        },
        seen,
        projection,
        admit,
    )
}

fn select<'a, G>(
    database: &[u8],
    history: Retained<'a, Effect<'a, G>>,
    request: Request<'_>,
    seen: u64,
    projection: FeedProjection,
    admit: impl FnMut(Basis, &Effect<'a, G>) -> GroupAdmission,
) -> Outcome<Poll<FeedPage<'a, G>>> {
    fn project<P, Q>(result: Poll<P>, wrap: impl FnOnce(P) -> Q) -> Poll<Q> {
        match result {
            Poll::Ready(value) => Poll::Ready(wrap(value)),
            Poll::Pending { observed } => Poll::Pending { observed },
        }
    }

    let floor = history.trimmed_through.max(history.history_floor);
    match projection {
        FeedProjection::Full => {
            feed::selected(history, request, seen, admit).map(|page| project(page, FeedPage::Full))
        }
        FeedProjection::FirstTouch => feed::first_touch(history, request, seen, admit)
            .map(|page| project(page, FeedPage::FirstTouch)),
    }
    .map_err(|error| super::change_refusal(error, database, floor))
}

/// Retry a pending feed in the same Flight request, with one shared deadline.
/// The supplied wait must observe updates strictly newer than the pending head.
pub async fn poll_changes<T, Read, Update>(
    wait: Duration,
    monotonic: &dyn Monotonic,
    mut read: impl FnMut(Wait) -> Read,
    mut updated_after: impl FnMut(u64) -> Update,
) -> Outcome<T>
where
    Read: Future<Output = Outcome<Poll<T>>>,
    Update: Future<Output = Outcome<()>>,
{
    let deadline = monotonic.now().saturating_add(wait);
    loop {
        let wait_state = if wait.is_zero() {
            Wait::Immediate
        } else if monotonic.now() >= deadline {
            Wait::Expired
        } else {
            Wait::BeforeDeadline
        };
        match read(wait_state).await? {
            Poll::Ready(page) => return Ok(page),
            Poll::Pending { observed } if wait_state == Wait::BeforeDeadline => {
                tokio::select! {
                    biased;
                    result = updated_after(observed) => result?,
                    () = monotonic.sleep_until(deadline) => {}
                }
            }
            Poll::Pending { .. } => {
                return Err(crate::protocol::proto::refusal::Reason::IncompleteHistory(
                    crate::protocol::proto::Empty {},
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use rtdb_session::feeds::retained_changes::feed::Touch;

    use super::*;

    const VISIBLE: GroupAdmission = GroupAdmission {
        visible: true,
        withheld: false,
        latest_erasure: None,
    };

    #[test]
    fn adapter_feed_selection_preserves_inspected_and_admitted_positions() {
        let selection = [KeyRange::new(b"b", Some(b"c")).unwrap()];
        let erase = KeyRange::new(b"a", Some(b"c")).unwrap();
        let entries = [
            Some(vec![Effect::Key {
                key: b"a",
                group: (),
            }]),
            Some(vec![Effect::Erase { scope: erase }]),
            Some(vec![Effect::Key {
                key: b"b",
                group: (),
            }]),
        ];
        let history = || Retained {
            trimmed_through: 0,
            history_floor: 0,
            entries: &entries,
        };
        let request = Request {
            after: 0,
            through: Some(3),
            selection: Selection::Ranges(&selection),
            wait: Wait::Immediate,
            limit_groups: Some(NonZeroUsize::MIN),
        };
        let Poll::Ready(FeedPage::Full(full)) =
            select(b"", history(), request, 3, FeedProjection::Full, |_, _| VISIBLE).unwrap()
        else {
            panic!("expected full page");
        };
        assert_eq!(full.basis, Basis { cut: 3, seen: 3 });
        assert_eq!(full.inspected_through, 2);
        assert_eq!(full.batches[0].groups[0].touch(), Touch::Erase(erase));

        let Poll::Ready(FeedPage::FirstTouch(first)) =
            select(b"", history(), request, 3, FeedProjection::FirstTouch, |_, _| {
                VISIBLE
            })
            .unwrap()
        else {
            panic!("expected first-touch page");
        };
        assert_eq!(first.basis, full.basis);
        assert_eq!(first.inspected_through(), 2);
        let hit = first.first.unwrap();
        assert_eq!(hit.matched_ranges, [0]);
        assert_eq!(hit.touches, [Touch::Erase(erase)]);
    }

    #[test]
    fn adapter_feed_refuses_at_the_effective_cursor_floor() {
        let entries: [Option<Vec<Effect<'_, ()>>>; 2] = [None, None];
        let result = select(
            b"",
            Retained {
                trimmed_through: 6,
                history_floor: 7,
                entries: &entries,
            },
            Request {
                after: 6,
                through: Some(8),
                selection: Selection::All,
                wait: Wait::Immediate,
                limit_groups: Some(NonZeroUsize::MIN),
            },
            8,
            FeedProjection::Full,
            |_, _| unreachable!(),
        );
        assert!(
            matches!(result, Err(crate::protocol::proto::refusal::Reason::CursorExpired(refusal))
            if refusal.floor.as_ref().map(|floor| floor.position) == Some(7))
        );
    }

    #[test]
    fn adapter_feed_request_lowers_unbounded_selection_and_caps_group_limits() {
        let entries = [
            Some(vec![Effect::Key {
                key: b"a",
                group: (),
            }]),
            Some(vec![Effect::Key {
                key: b"b",
                group: (),
            }]),
            Some(vec![Effect::Key {
                key: b"c",
                group: (),
            }]),
        ];
        let history = || Retained {
            trimmed_through: 0,
            history_floor: 0,
            entries: &entries,
        };
        let request = proto::SealedChangesRequest {
            ranges: vec![proto::ByteRange {
                start: bytes::Bytes::from_static(b"b"),
                end: None,
            }],
            through: Some(3),
            projection: proto::ChangeProjection::Full.into(),
            limit_groups: 9,
            ..Default::default()
        };
        let Poll::Ready(FeedPage::Full(page)) = select_changes(
            history(),
            &request,
            3,
            Wait::Immediate,
            NonZeroUsize::MIN,
            |_, _| VISIBLE,
        )
        .unwrap() else {
            panic!("expected full page")
        };
        assert_eq!(page.inspected_through, 2);
        assert_eq!(page.batches.len(), 1);
        assert_eq!(page.batches[0].groups[0].touch(), Touch::Key(b"b"));
    }

    #[tokio::test]
    async fn adapter_feed_wait_retries_the_snapshot_in_one_exchange() {
        let observed = Cell::new(4);
        let page = poll_changes(
            Duration::from_secs(30),
            &crate::protocol::TestClock,
            |wait| {
                assert_eq!(wait, Wait::BeforeDeadline);
                let position = observed.get();
                std::future::ready(Ok(if position == 4 {
                    Poll::Pending { observed: position }
                } else {
                    Poll::Ready(position)
                }))
            },
            |position| {
                assert_eq!(position, 4);
                observed.set(7);
                std::future::ready(Ok(()))
            },
        )
        .await
        .unwrap();
        assert_eq!(page, 7);
    }

    #[test]
    fn adapter_feed_timeout_returns_the_latest_covered_page() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(1),
            rtdb_effects::deterministic::FaultPlan::empty(),
        );
        let monotonic = std::sync::Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let attempts = Cell::new(0);
            let page = poll_changes(
                Duration::from_millis(5),
                monotonic.as_ref(),
                |wait| {
                    attempts.set(attempts.get() + 1);
                    std::future::ready(Ok(if wait == Wait::BeforeDeadline {
                        Poll::Pending { observed: 4 }
                    } else {
                        Poll::Ready(4)
                    }))
                },
                |_| std::future::pending::<Outcome<()>>(),
            )
            .await
            .unwrap();
            assert_eq!(page, 4);
            assert_eq!(attempts.get(), 2);
        });
    }
}
