use std::num::NonZeroUsize;

use super::{
    Basis, Batch, GroupAdmission, Refusal, Retained, admitted_entries, pending, project_batches,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyRange<'a> {
    start: &'a [u8],
    end: Option<&'a [u8]>,
}

impl<'a> KeyRange<'a> {
    pub fn new(start: &'a [u8], end: Option<&'a [u8]>) -> Option<Self> {
        end.is_none_or(|end| start < end)
            .then_some(Self { start, end })
    }

    pub fn bounds(self) -> (&'a [u8], Option<&'a [u8]>) {
        (self.start, self.end)
    }

    pub fn contains(self, key: &[u8]) -> bool {
        self.start <= key && self.end.is_none_or(|end| key < end)
    }

    pub fn intersects(self, other: KeyRange<'_>) -> bool {
        self.end.is_none_or(|end| other.start < end) && other.end.is_none_or(|end| self.start < end)
    }
}

pub fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let last = prefix.iter().rposition(|byte| *byte < u8::MAX)?;
    let mut end = prefix[..=last].to_vec();
    end[last] += 1;
    Some(end)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Touch<'a> {
    Key(&'a [u8]),
    Erase(KeyRange<'a>),
}

impl Touch<'_> {
    pub fn meets(self, range: KeyRange<'_>) -> bool {
        match self {
            Self::Key(key) => range.contains(key),
            Self::Erase(scope) => range.intersects(scope),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Effect<'a, G> {
    Key { key: &'a [u8], group: G },
    Erase { scope: KeyRange<'a> },
}

impl<'a, G> Effect<'a, G> {
    pub fn touch(&self) -> Touch<'a> {
        match self {
            Self::Key { key, .. } => Touch::Key(key),
            Self::Erase { scope } => Touch::Erase(*scope),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Selection<'a> {
    All,
    Ranges(&'a [KeyRange<'a>]),
}

impl Selection<'_> {
    fn selects(self, touch: Touch<'_>) -> bool {
        match self {
            Self::All => true,
            Self::Ranges(ranges) => ranges.iter().any(|range| touch.meets(*range)),
        }
    }

    fn matched(self, touches: &[Touch<'_>]) -> Vec<usize> {
        match self {
            Self::All => Vec::new(),
            Self::Ranges(ranges) => ranges
                .iter()
                .enumerate()
                .filter_map(|(index, range)| {
                    touches
                        .iter()
                        .any(|touch| touch.meets(*range))
                        .then_some(index)
                })
                .collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Wait {
    Immediate,
    BeforeDeadline,
    Expired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Request<'a> {
    pub after: u64,
    /// Inclusive position limit. An open request follows the observed head.
    pub through: Option<u64>,
    pub selection: Selection<'a>,
    pub wait: Wait,
    pub limit_groups: Option<NonZeroUsize>,
}

impl Request<'_> {
    fn through(self, seen: u64) -> u64 {
        self.through.unwrap_or(seen).min(seen)
    }

    fn respond<P>(self, basis: Basis, touches: bool, page: P) -> Poll<P> {
        let complete = self.through.is_some_and(|target| target <= basis.cut);
        if pending(touches, complete, self.wait == Wait::BeforeDeadline) {
            Poll::Pending {
                observed: basis.seen,
            }
        } else {
            Poll::Ready(page)
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Poll<P> {
    Ready(P),
    Pending { observed: u64 },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedPage<'a, G> {
    pub after: u64,
    pub basis: Basis,
    pub inspected_through: u64,
    pub batches: Vec<Batch<'a, Effect<'a, G>>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FirstTouch<'a> {
    pub at: u64,
    pub matched_ranges: Vec<usize>,
    pub touches: Vec<Touch<'a>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FirstTouchPage<'a> {
    pub after: u64,
    pub basis: Basis,
    pub first: Option<FirstTouch<'a>>,
}

impl FirstTouchPage<'_> {
    /// Last position inspected by the scan.
    pub fn inspected_through(&self) -> u64 {
        self.first.as_ref().map_or(self.basis.cut, |first| first.at)
    }
}

fn project<'a, G>(
    selection: Selection<'_>,
    basis: Basis,
    at: u64,
    effect: &Effect<'a, G>,
    admit: &mut impl FnMut(Basis, &Effect<'a, G>) -> GroupAdmission,
) -> GroupAdmission {
    let touch = effect.touch();
    let mut admission = admit(basis, effect);
    if matches!(touch, Touch::Erase(_)) {
        admission.latest_erasure = None;
    }
    if admission
        .latest_erasure
        .is_some_and(|erasure| erasure <= basis.seen && at < erasure)
    {
        return GroupAdmission {
            visible: false,
            withheld: false,
            latest_erasure: admission.latest_erasure,
        };
    }
    if !selection.selects(touch) {
        return GroupAdmission {
            visible: false,
            withheld: false,
            latest_erasure: None,
        };
    }
    admission
}

fn selected_page<'a, G>(
    history: Retained<'a, Effect<'a, G>>,
    request: Request<'_>,
    seen: u64,
    mut admit: impl FnMut(Basis, &Effect<'a, G>) -> GroupAdmission,
) -> Result<SelectedPage<'a, G>, Refusal> {
    let window = admitted_entries(history, request.after, request.through(seen), seen)?;
    let basis = window.basis;
    let (inspected_through, batches) = project_batches(
        window,
        request.after,
        request.limit_groups,
        |basis, at, effect| project(request.selection, basis, at, effect, &mut admit),
    )?;
    Ok(SelectedPage {
        after: request.after,
        basis,
        inspected_through,
        batches,
    })
}

pub fn selected<'a, G>(
    history: Retained<'a, Effect<'a, G>>,
    request: Request<'_>,
    seen: u64,
    admit: impl FnMut(Basis, &Effect<'a, G>) -> GroupAdmission,
) -> Result<Poll<SelectedPage<'a, G>>, Refusal> {
    let page = selected_page(history, request, seen, admit)?;
    Ok(request.respond(page.basis, !page.batches.is_empty(), page))
}

pub fn first_touch<'a, G>(
    history: Retained<'a, Effect<'a, G>>,
    mut request: Request<'_>,
    seen: u64,
    admit: impl FnMut(Basis, &Effect<'a, G>) -> GroupAdmission,
) -> Result<Poll<FirstTouchPage<'a>>, Refusal> {
    request.limit_groups = Some(NonZeroUsize::MIN);
    let SelectedPage {
        after,
        basis,
        batches,
        ..
    } = selected_page(history, request, seen, admit)?;
    let first = batches.into_iter().next().map(|batch| {
        let touches = batch
            .groups
            .into_iter()
            .map(Effect::touch)
            .collect::<Vec<_>>();
        FirstTouch {
            at: batch.at,
            matched_ranges: request.selection.matched(&touches),
            touches,
        }
    });
    Ok(request.respond(
        basis,
        first.is_some(),
        FirstTouchPage {
            after,
            basis,
            first,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const VISIBLE: GroupAdmission = GroupAdmission {
        visible: true,
        withheld: false,
        latest_erasure: None,
    };

    fn retained<'a, G>(entries: &'a [Option<Vec<Effect<'a, G>>>]) -> Retained<'a, Effect<'a, G>> {
        Retained {
            trimmed_through: 0,
            history_floor: 0,
            entries,
        }
    }

    #[test]
    fn changes_feed_half_open_ranges_keep_whole_batch_positions() {
        let entries = [
            Some(vec![
                Effect::Key {
                    key: b"aa",
                    group: "opening",
                },
                Effect::Key {
                    key: b"az",
                    group: "closing",
                },
                Effect::Key {
                    key: b"b",
                    group: "outside",
                },
            ]),
            None,
            Some(vec![Effect::Erase {
                scope: KeyRange::new(b"a", Some(b"b")).unwrap(),
            }]),
        ];
        let end = prefix_end(b"a").unwrap();
        let ranges = [KeyRange::new(b"a", Some(&end)).unwrap()];
        let request = Request {
            after: 0,
            through: Some(3),
            selection: Selection::Ranges(&ranges),
            wait: Wait::Immediate,
            limit_groups: None,
        };
        let Poll::Ready(page) = selected(retained(&entries), request, 3, |_, _| VISIBLE).unwrap()
        else {
            panic!("complete selection must be ready");
        };
        assert_eq!(page.basis, Basis { cut: 3, seen: 3 });
        assert_eq!(
            page.batches
                .iter()
                .map(|batch| batch.at)
                .collect::<Vec<_>>(),
            [1, 3]
        );
        assert_eq!(
            page.batches[0]
                .groups
                .iter()
                .map(|effect| effect.touch())
                .collect::<Vec<_>>(),
            [Touch::Key(b"aa"), Touch::Key(b"az")],
        );
        assert_eq!(page.batches[1].groups[0].touch(), Touch::Erase(ranges[0]));
        assert_eq!(page.inspected_through, 3);
        let limited = Request {
            limit_groups: Some(NonZeroUsize::MIN),
            ..request
        };
        let Poll::Ready(limited) = selected(retained(&entries), limited, 3, |_, effect| {
            assert_ne!(effect.touch(), Touch::Erase(ranges[0]));
            VISIBLE
        })
        .unwrap() else {
            panic!("a visible batch must be ready");
        };
        assert_eq!(limited.basis, page.basis);
        assert_eq!(limited.inspected_through, 1);
        assert_eq!(limited.batches, page.batches[..1]);
        assert!(KeyRange::new(b"b", Some(b"b")).is_none());
        assert_eq!(prefix_end(&[2, u8::MAX]), Some(vec![3]));
        assert_eq!(prefix_end(&[u8::MAX]), None);
        assert_eq!(prefix_end(b""), None);
    }

    #[test]
    fn changes_feed_first_touch_returns_original_match_indices_and_erasure_without_images() {
        let scope = KeyRange::new(b"m", Some(b"p")).unwrap();
        let entries = [
            Some(vec![Effect::Key {
                key: b"a",
                group: "outside",
            }]),
            Some(vec![
                Effect::Erase { scope },
                Effect::Key {
                    key: b"q",
                    group: "private value",
                },
            ]),
            Some(vec![Effect::Key {
                key: b"z",
                group: "later",
            }]),
        ];
        let ranges = [
            KeyRange::new(b"n", Some(b"q")).unwrap(),
            KeyRange::new(b"z", None).unwrap(),
            KeyRange::new(b"q", Some(b"r")).unwrap(),
            KeyRange::new(b"n", Some(b"q")).unwrap(),
        ];
        let request = Request {
            after: 0,
            through: None,
            selection: Selection::Ranges(&ranges),
            wait: Wait::BeforeDeadline,
            limit_groups: None,
        };
        let Poll::Ready(page) = first_touch(retained(&entries), request, 3, |_, effect| {
            assert_ne!(effect.touch(), Touch::Key(b"z"));
            VISIBLE
        })
        .unwrap() else {
            panic!("a visible touch must be ready");
        };
        assert_eq!(page.inspected_through(), 2);
        assert_eq!(page.basis, Basis { cut: 3, seen: 3 });
        assert_eq!(
            page.first,
            Some(FirstTouch {
                at: 2,
                matched_ranges: vec![0, 2, 3],
                touches: vec![Touch::Erase(scope), Touch::Key(b"q")],
            })
        );
    }

    #[test]
    fn changes_feed_wait_respects_the_requested_interval_and_deadline() {
        let entries = [Some(vec![Effect::Key {
            key: b"a",
            group: (),
        }])];
        let ranges = [KeyRange::new(b"x", None).unwrap()];
        let open = Request {
            after: 0,
            through: None,
            selection: Selection::Ranges(&ranges),
            wait: Wait::BeforeDeadline,
            limit_groups: None,
        };
        assert_eq!(
            first_touch(retained(&entries), open, 1, |_, _| VISIBLE),
            Ok(Poll::Pending { observed: 1 })
        );
        for request in [
            Request {
                through: Some(1),
                ..open
            },
            Request {
                wait: Wait::Expired,
                ..open
            },
        ] {
            let Poll::Ready(page) =
                first_touch(retained(&entries), request, 1, |_, _| VISIBLE).unwrap()
            else {
                panic!("coverage or expiry must release the wait");
            };
            assert_eq!(page.inspected_through(), 1);
            assert_eq!(page.first, None);
        }
        let future = Request {
            through: Some(2),
            ..open
        };
        assert_eq!(
            selected(retained(&entries), future, 1, |_, _| VISIBLE),
            Ok(Poll::Pending { observed: 1 })
        );
        let retired = Retained {
            history_floor: 1,
            ..retained(&entries)
        };
        assert_eq!(
            first_touch(retired, open, 1, |_, _| VISIBLE),
            Err(Refusal::CursorExpired)
        );
    }

    #[test]
    fn changes_feed_retains_authorized_erase_scopes_across_later_erases() {
        let scope = KeyRange::new(b"a", Some(b"b")).unwrap();
        let entries = [
            Some(vec![Effect::Key {
                key: b"a",
                group: "erased value",
            }]),
            Some(vec![Effect::Erase { scope }]),
            Some(vec![Effect::Erase { scope }]),
        ];
        let request = Request {
            after: 0,
            through: Some(3),
            selection: Selection::All,
            wait: Wait::Immediate,
            limit_groups: None,
        };
        let admit = |_, _: &Effect<'_, &str>| GroupAdmission {
            latest_erasure: Some(3),
            ..VISIBLE
        };
        let Poll::Ready(page) = selected(retained(&entries), request, 3, admit).unwrap() else {
            panic!("the complete interval must be ready");
        };
        assert_eq!(
            page.batches
                .iter()
                .map(|batch| batch.at)
                .collect::<Vec<_>>(),
            [2, 3]
        );
        assert!(
            page.batches
                .iter()
                .all(|batch| batch.groups[0].touch() == Touch::Erase(scope))
        );
        let Poll::Ready(short) = selected(
            retained(&entries),
            Request {
                through: Some(2),
                ..request
            },
            3,
            admit,
        )
        .unwrap() else {
            panic!("the complete interval must be ready");
        };
        assert_eq!(
            short.batches.iter().map(|batch| batch.at).collect::<Vec<_>>(),
            [2]
        );
        let scopes = Request {
            after: 1,
            ..request
        };
        assert_eq!(
            first_touch(retained(&entries), scopes, 3, |_, _| GroupAdmission {
                withheld: true,
                ..VISIBLE
            }),
            Err(Refusal::Withheld)
        );
        let Poll::Ready(hidden) =
            first_touch(retained(&entries), scopes, 3, |_, _| GroupAdmission {
                visible: false,
                withheld: true,
                latest_erasure: None,
            })
            .unwrap()
        else {
            panic!("a complete interval must report coverage");
        };
        assert_eq!(hidden.first, None);
    }

    #[test]
    fn a_feed_page_spanning_an_erase_admission_masks_the_erased_key_and_never_errors() {
        let scope = KeyRange::new(b"a", Some(b"b")).unwrap();
        let entries = [
            Some(vec![Effect::Key { key: b"a", group: "v1" }]),
            Some(vec![Effect::Key { key: b"a", group: "v2" }]),
            Some(vec![Effect::Erase { scope }]),
            Some(vec![Effect::Key { key: b"a", group: "v3" }]),
        ];
        let admit = |_, _: &Effect<'_, &str>| GroupAdmission {
            latest_erasure: Some(3),
            ..VISIBLE
        };
        let page = |after, through, seen| {
            let request = Request {
                after,
                through: Some(through),
                selection: Selection::All,
                wait: Wait::Immediate,
                limit_groups: None,
            };
            let Poll::Ready(page) = selected(retained(&entries[..seen as usize]), request, seen, admit).unwrap() else {
                panic!("the complete interval must be ready");
            };
            page.batches.iter().map(|batch| batch.at).collect::<Vec<_>>()
        };
        assert_eq!(page(0, 2, 2), [1, 2], "before its admission the erase masks nothing");
        assert_eq!(page(0, 2, 3), Vec::<u64>::new(), "from its admission the erased puts are masked below the cut");
        assert_eq!(page(0, 4, 4), [3, 4]);
        assert_eq!(page(2, 4, 4), [3, 4]);
    }

    #[test]
    fn a_ranged_delta_projection_masks_erased_events_inside_the_requested_range() {
        let entries = [
            Some(vec![
                Effect::Key { key: b"b/erased", group: "secret" },
                Effect::Key { key: b"b/live", group: "kept" },
            ]),
            None,
            Some(vec![Effect::Erase {
                scope: KeyRange::new(b"b/erased", Some(b"b/erased\0")).unwrap(),
            }]),
        ];
        let ranges = [KeyRange::new(b"b/", Some(b"c/")).unwrap()];
        let request = Request {
            after: 0,
            through: Some(2),
            selection: Selection::Ranges(&ranges),
            wait: Wait::Immediate,
            limit_groups: None,
        };
        let admit = |_, effect: &Effect<'_, &str>| match effect {
            Effect::Key { key: b"b/erased", .. } => GroupAdmission {
                latest_erasure: Some(3),
                ..VISIBLE
            },
            _ => VISIBLE,
        };
        let Poll::Ready(full) = selected(retained(&entries), request, 3, admit).unwrap() else {
            panic!("expected ready full page");
        };
        assert_eq!(full.batches.len(), 1);
        assert_eq!(full.batches[0].at, 1);
        assert_eq!(
            full.batches[0].groups.iter().map(|e| e.touch()).collect::<Vec<_>>(),
            vec![Touch::Key(b"b/live")],
        );
        let Poll::Ready(first) = first_touch(retained(&entries), request, 3, admit).unwrap() else {
            panic!("expected ready first-touch page");
        };
        let hit = first.first.expect("live key in range must be delivered");
        assert_eq!(hit.touches, vec![Touch::Key(b"b/live")]);
    }
}
