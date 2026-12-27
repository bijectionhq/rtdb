use rtdb_effects::actor::tla::{Tla, exclusive_transitions};

use super::*;

const READ: TenureNews<u8> = TenureNews::Page { more: false, rescan: false, retry: false };

fn after(split: bool, news: impl IntoIterator<Item = TenureNews<u8>>) -> Tenure<u8> {
    news.into_iter().fold(Tenure::new(split), Tenure::step)
}

/// The first listing found invitations and is closed.
fn settled(split: bool) -> Tenure<u8> {
    after(split, [TenureNews::RepairDue, READ, TenureNews::Closed { empty: false, retry: 9 }])
}

fn goes_first(tenure: &Tenure<u8>, first: TenureSource, second: TenureSource) -> bool {
    tenure.rank(first).unwrap() < tenure.rank(second).unwrap()
}

#[test]
fn an_owed_page_goes_first_after_another_turn_and_last_after_a_page() {
    use TenureSource::{Dues, Invitations, Repair};
    let paged = after(false, [TenureNews::RepairDue, TenureNews::Page { more: true, rescan: false, retry: false }]);
    assert!(goes_first(&paged, Invitations, Repair));
    let told = paged.step(TenureNews::Armed);
    assert!(goes_first(&told, Repair, Dues));
}

#[test]
fn a_tenure_under_pressure_only_fires_what_is_due() {
    let mut tenure = settled(false).step(TenureNews::Pressure);
    assert_eq!(tenure.rank(TenureSource::Sweep), Some(4));
    assert!(goes_first(&tenure, TenureSource::Stop, TenureSource::Child));
    assert!(goes_first(&tenure, TenureSource::Child, TenureSource::Sweep));
    for source in [TenureSource::Pressure, TenureSource::Repair, TenureSource::Dues, TenureSource::Ranges, TenureSource::Invitations] {
        assert_eq!(tenure.rank(source), None);
    }
    tenure = tenure.step(TenureNews::Woke { ranks: true, taken: true, more: true });
    assert_eq!(tenure.posture(), Posture::Resting);
    tenure = tenure.step(TenureNews::Next);
    assert_eq!(tenure.posture(), Posture::Acting(TenureAct::Fire { split: false }));
    tenure = tenure.step(TenureNews::Fired { retry: None }).step(TenureNews::BatchDone { empty: true });
    assert_eq!(tenure.posture(), Posture::Resting);
    tenure = tenure.step(TenureNews::Woke { ranks: true, taken: false, more: false });
    assert_eq!(tenure.posture(), Posture::Ended);
    assert!(tenure.swept());
}

#[test]
fn a_change_under_an_open_listing_keeps_what_is_cached_and_lists_again() {
    let first = TenureNews::Page { more: true, rescan: false, retry: false };
    let changed = after(false, [TenureNews::RepairDue, first, TenureNews::Missed, TenureNews::RepairDue, READ]);
    assert_eq!(changed.posture(), Posture::Acting(TenureAct::CloseListing { prune: false }));
    let closed = changed.step(TenureNews::Closed { empty: false, retry: 9 });
    assert_eq!((closed.rank(TenureSource::Repair), closed.repair_at()), (Some(7), None));

    let whole = after(false, [TenureNews::RepairDue, first, TenureNews::RepairDue, READ]);
    assert_eq!(whole.posture(), Posture::Acting(TenureAct::CloseListing { prune: true }));
}

#[test]
fn a_page_that_left_work_is_tried_again_later_from_the_announcements() {
    let left = TenureNews::Page { more: true, rescan: false, retry: true };
    let closed = after(false, [TenureNews::RepairDue, left, TenureNews::RepairDue, READ, TenureNews::Closed { empty: false, retry: 9 }]);
    assert_eq!(closed.repair_at(), Some(&9));
    assert_eq!(closed.step(TenureNews::RepairDue).posture(), Posture::Acting(TenureAct::ReadPage { acquire: true }));
    assert_eq!(settled(false).step(TenureNews::Missed).step(TenureNews::RepairDue).posture(),
        Posture::Acting(TenureAct::ReadPage { acquire: false }));
}

#[test]
fn only_an_empty_split_shard_merges_and_only_with_no_listing_open() {
    let removed = TenureNews::Removed { empty: true };
    assert_eq!(settled(true).step(removed).posture(), Posture::Acting(TenureAct::Merge));
    assert_eq!(settled(true).step(TenureNews::Removed { empty: false }).posture(), Posture::Resting);
    assert_eq!(settled(false).step(removed).posture(), Posture::Resting);
    let open = after(true, [TenureNews::RepairDue, TenureNews::Page { more: true, rescan: false, retry: false }]);
    assert_eq!(open.step(removed).posture(), Posture::Resting);
}

#[test]
fn a_failed_fire_waits_for_the_next_review_unless_a_page_is_owed_sooner() {
    let fired = [TenureNews::Woke { ranks: true, taken: true, more: false }, TenureNews::Next, TenureNews::Fired { retry: Some(9) },
        TenureNews::BatchDone { empty: true }];
    assert_eq!(fired.into_iter().fold(settled(false), Tenure::step).repair_at(), Some(&9));
    assert_eq!(after(false, fired).repair_at(), None);
}

fn flag(is: bool) -> &'static str {
    if is { "TRUE" } else { "FALSE" }
}

impl Tla for Tenure<()> {
    fn tla(&self) -> String {
        let phase = match self.phase {
            Phase::Waiting => "waiting",
            Phase::Merging => "merging",
            Phase::Splitting => "splitting",
            Phase::Batch => "batch",
            Phase::Firing => "firing",
            Phase::Paging => "paging",
            Phase::Closing { prune: false } => "closing",
            Phase::Closing { prune: true } => "pruning",
            Phase::Ended => "ended",
        };
        let repair = match self.repair {
            Repair::Settled => "settled",
            Repair::AtOnce => "at_once",
            Repair::At(()) => "later",
        };
        let flags = [
            ("repair_first", self.repair_first), ("open", self.open), ("rescan", self.rescan), ("retry", self.retry),
            ("acquire", self.acquire), ("split", self.split), ("sweeping", self.sweeping), ("scanned", self.scanned),
        ].map(|(name, is)| format!("{name} |-> {}", flag(is)));
        format!("[phase |-> {}, repair |-> {}, {}]", phase.tla(), repair.tla(), flags.join(", "))
    }
}

impl Tla for TenureSource {
    fn tla(&self) -> String {
        match self {
            Self::Stop => "stop",
            Self::Pressure => "pressure",
            Self::Repair => "repair",
            Self::Child => "child",
            Self::Dues => "dues",
            Self::Sweep => "sweep",
            Self::Ranges => "ranges",
            Self::Invitations => "invitations",
            Self::Batch => "batch",
        }.tla()
    }
}

impl Tla for TenureNews<()> {
    fn tla(&self) -> String {
        let (kind, facts) = match self {
            Self::Stop => ("stop", vec![]),
            Self::Pressure => ("pressure", vec![]),
            Self::RepairDue => ("repair_due", vec![]),
            Self::ChildEnded => ("child_ended", vec![]),
            Self::Woke { ranks, taken, more } => ("woke", vec![("ranks", *ranks), ("taken", *taken), ("more", *more)]),
            Self::Ranges { own, children, empty } => {
                ("ranges", vec![("own", *own), ("children", *children), ("empty", *empty)])
            }
            Self::Armed => ("armed", vec![]),
            Self::Removed { empty } => ("removed", vec![("empty", *empty)]),
            Self::Missed => ("missed", vec![]),
            Self::Unlinked => ("unlinked", vec![]),
            Self::Next => ("next", vec![]),
            Self::Outranked => ("outranked", vec![]),
            Self::BatchDone { empty } => ("batch_done", vec![("empty", *empty)]),
            Self::Merged { retry } => ("merged", vec![("failed", retry.is_some())]),
            Self::Split { split } => ("split", vec![("split", *split)]),
            Self::Fired { retry } => ("fired", vec![("failed", retry.is_some())]),
            Self::Page { more, rescan, retry } => ("page", vec![("more", *more), ("rescan", *rescan), ("retry", *retry)]),
            Self::PageFailed { retry: () } => ("page_failed", vec![]),
            Self::Closed { empty, retry: () } => ("closed", vec![("empty", *empty)]),
        };
        let facts: String = facts.into_iter().map(|(name, is)| format!(", {name} |-> {}", flag(is))).collect();
        format!("[kind |-> {}{facts}]", kind.tla())
    }
}

impl Tla for TenureAct {
    fn tla(&self) -> String {
        match self {
            Self::Merge => "merge",
            Self::Split => "split",
            Self::Fire { split: _ } => "fire",
            Self::ReadPage { acquire: _ } => "page",
            Self::CloseListing { prune: _ } => "close",
        }.tla()
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_are_written_for_tlc() {
    use TenureNews::*;
    let both = [false, true];
    let sources = [TenureSource::Stop, TenureSource::Pressure, TenureSource::Repair, TenureSource::Child, TenureSource::Dues,
        TenureSource::Sweep, TenureSource::Ranges, TenureSource::Invitations, TenureSource::Batch];
    let mut news = vec![
        (TenureSource::Stop, Stop), (TenureSource::Pressure, Pressure), (TenureSource::Repair, RepairDue),
        (TenureSource::Child, ChildEnded), (TenureSource::Invitations, Armed), (TenureSource::Invitations, Missed),
        (TenureSource::Batch, Next), (TenureSource::Batch, Outranked),
    ];
    for source in [TenureSource::Dues, TenureSource::Sweep] {
        news.extend([(false, false, false), (true, false, false), (true, true, false), (true, true, true)]
            .map(|(ranks, taken, more)| (source, Woke { ranks, taken, more })));
    }
    for empty in both {
        news.extend([(true, false), (false, true), (true, true)]
            .map(|(own, children)| (TenureSource::Ranges, Ranges { own, children, empty })));
        news.extend([(TenureSource::Invitations, Removed { empty }), (TenureSource::Batch, BatchDone { empty })]);
    }
    let mut answers = vec![PageFailed { retry: () }];
    for is in both {
        let retry = is.then_some(());
        answers.extend([Merged { retry }, Fired { retry }, Split { split: is }, Closed { empty: is, retry: () }]);
        answers.extend(both.into_iter().flat_map(|more| both.map(|rescan| Page { more, rescan, retry: is })));
    }
    // Nine phases, three times of the next page and eight flags bound the states.
    let module = exclusive_transitions("TenureTransitions", Tenure::new(false), &sources, &news, &answers, 9 * 3 * 256);
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("TenureTransitions.tla"), module).unwrap();
    }
}
