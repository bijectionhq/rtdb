use rtdb_effects::actor::tla::{Tla, exclusive_transitions};

use super::*;

const LAST: FeedNews = FeedNews::Page { tells: false, caught_up: true };

fn after(most: u32, news: &[FeedNews]) -> Following {
    news.iter().fold(Following::new(most), |following, news| following.step(*news))
}

#[test]
fn only_a_page_that_is_taken_in_forgets_the_refusals_before_it() {
    use FeedNews::{Paused, Refused, Waited};
    assert_eq!(after(3, &[Refused, Paused, Refused]).posture(), Posture::Acting(FeedAct::Pause { refusals: 2 }));
    assert_eq!(after(3, &[Refused, Paused, LAST, Refused]).posture(), Posture::Acting(FeedAct::Pause { refusals: 2 }));
    assert_eq!(after(3, &[Refused, Paused, LAST, Waited, Refused]).posture(), Posture::Acting(FeedAct::Pause { refusals: 1 }));
    assert_eq!(after(3, &[Refused, Paused, Refused, Paused, Refused]).end(), Some(End::Unavailable));
    assert_eq!(after(0, &[Refused]).end(), Some(End::Unavailable));
}

#[test]
fn a_delivery_hears_no_cancellation_and_everything_else_does() {
    let delivering = after(3, &[FeedNews::Page { tells: true, caught_up: true }]);
    assert_eq!((delivering.posture(), delivering.rank(Cancellation)), (Posture::Acting(FeedAct::Deliver), None));
    let delivered = delivering.step(FeedNews::Delivered { more: true });
    assert_eq!((delivered.posture(), delivered.rank(Cancellation)), (Posture::Acting(FeedAct::Wait), Some(0)));
    for following in [after(3, &[]), delivered, after(3, &[FeedNews::Refused])] {
        assert_eq!(following.step(FeedNews::Cancelled).end(), Some(End::Cancelled));
    }
}

fn flag(is: bool) -> &'static str {
    if is { "TRUE" } else { "FALSE" }
}

impl Tla for Following {
    fn tla(&self) -> String {
        let phase = match self.phase {
            Phase::Reading => "reading",
            Phase::Delivering { caught_up: false } => "delivering",
            Phase::Delivering { caught_up: true } => "delivering_last",
            Phase::Waiting => "waiting",
            Phase::Pausing => "pausing",
            Phase::Ended(End::Cancelled) => "cancelled",
            Phase::Ended(End::Unavailable) => "unavailable",
            Phase::Ended(End::Broken) => "broken",
        };
        format!("[phase |-> {}, refusals |-> {}]", phase.tla(), self.refusals)
    }
}

impl Tla for Cancellation {
    fn tla(&self) -> String { "cancellation".tla() }
}

impl Tla for FeedNews {
    fn tla(&self) -> String {
        match self {
            Self::Cancelled => "[kind |-> \"cancelled\"]".into(),
            Self::Page { tells, caught_up } => {
                format!("[kind |-> \"page\", tells |-> {}, caught_up |-> {}]", flag(*tells), flag(*caught_up))
            }
            Self::Delivered { more } => format!("[kind |-> \"delivered\", more |-> {}]", flag(*more)),
            Self::Waited => "[kind |-> \"waited\"]".into(),
            Self::Paused => "[kind |-> \"paused\"]".into(),
            Self::Refused => "[kind |-> \"refused\"]".into(),
            Self::Broken => "[kind |-> \"broken\"]".into(),
        }
    }
}

impl Tla for FeedAct {
    fn tla(&self) -> String {
        match self {
            Self::Read => "read",
            Self::Deliver => "deliver",
            Self::Wait => "wait",
            Self::Pause { refusals: _ } => "pause",
        }.tla()
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_are_written_for_tlc() {
    use FeedNews::*;
    let mut answers = vec![Waited, Paused, Refused, Broken];
    for is in [false, true] {
        answers.push(Delivered { more: is });
        answers.extend([false, true].map(|caught_up| Page { tells: is, caught_up }));
    }
    // Eight phases, each with at most two refusals.
    let module = exclusive_transitions(
        "FollowingTransitions", Following::new(3), &[Cancellation], &[(Cancellation, Cancelled)], &answers, 24,
    );
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("FollowingTransitions.tla"), module).unwrap();
    }
}
