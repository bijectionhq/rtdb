use rtdb_effects::actor::tla::{Tla, exclusive_transitions};

use super::*;

#[test]
fn a_close_finishes_the_step_before_the_partial_one() {
    let finishing = Stepping::Exporting.step(SteppingEvent::Close);
    assert_eq!(finishing.posture(), Posture::Acting(SteppingAct::FinishStep));
    let closing = finishing.step(SteppingEvent::Done);
    assert_eq!(closing.posture(), Posture::Acting(SteppingAct::CloseRegistry));
    assert_eq!(closing.step(SteppingEvent::Done).posture(), Posture::Ended);
}

#[test]
fn only_the_deadline_interrupts_a_close() {
    use SteppingSource::{Close, Deadline, Due, Published, Roll};
    for state in [Stepping::Finishing, Stepping::Closing] {
        assert!([Close, Roll, Published, Due].into_iter().all(|source| state.rank(source).is_none()));
        assert_eq!(state.rank(Deadline), Some(0));
        assert_eq!(state.step(SteppingEvent::Deadline).posture(), Posture::Ended);
    }
    assert_eq!(Stepping::Exporting.rank(Deadline), None);
}

impl Tla for Stepping {
    fn tla(&self) -> String {
        match self {
            Self::Exporting => "exporting",
            Self::Rolling => "rolling",
            Self::Publishing => "publishing",
            Self::Finishing => "finishing",
            Self::Closing => "closing",
            Self::Ended => "ended",
        }.tla()
    }
}

impl Tla for SteppingSource {
    fn tla(&self) -> String {
        match self {
            Self::Close => "close",
            Self::Roll => "roll",
            Self::Published => "published",
            Self::Due => "due",
            Self::Deadline => "deadline",
        }.tla()
    }
}

impl Tla for SteppingEvent {
    fn tla(&self) -> String {
        match self {
            Self::Close => "close",
            Self::RollDue => "roll_due",
            Self::Published => "published",
            Self::PublicationDue => "publication_due",
            Self::Deadline => "deadline",
            Self::Done => "done",
        }.tla()
    }
}

impl Tla for SteppingAct {
    fn tla(&self) -> String {
        match self {
            Self::Roll => "roll",
            Self::Publish => "publish",
            Self::FinishStep => "finish_step",
            Self::CloseRegistry => "close_registry",
        }.tla()
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_are_written_for_tlc() {
    use SteppingSource::{Close, Deadline, Due, Published, Roll};
    let news = [
        (Close, SteppingEvent::Close), (Roll, SteppingEvent::RollDue), (Published, SteppingEvent::Published),
        (Due, SteppingEvent::PublicationDue), (Deadline, SteppingEvent::Deadline),
    ];
    let module = exclusive_transitions(
        "SteppingTransitions", Stepping::Exporting, &[Close, Roll, Published, Due, Deadline], &news,
        &[SteppingEvent::Done], 6,
    );
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("SteppingTransitions.tla"), module).unwrap();
    }
}
