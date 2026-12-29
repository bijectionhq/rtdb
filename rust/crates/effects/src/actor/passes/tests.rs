use super::*;
use crate::actor::tla::{Tla, transitions};

#[test]
fn the_pass_law_determines_its_message_and_effect_types() {
    fn infer<M, E>(_: impl Law<M, E>) {}

    infer(Passes::Resting);
}

fn told(news: impl IntoIterator<Item = PassNews>) -> (Passes, usize) {
    news.into_iter().fold((Passes::Resting, 0), |(passes, starts), news| {
        let (passes, started) = passes.step(news);
        (passes, starts + started.len())
    })
}

#[test]
fn what_falls_due_during_a_pass_needs_one_more_pass() {
    use PassNews::{Due, Ended};
    assert_eq!(told([Due, Due, Due]), (Passes::Passing { again: true }, 1));
    assert_eq!(told([Due, Due, Due, Ended]), (Passes::Passing { again: false }, 2));
    assert_eq!(told([Due, Due, Due, Ended, Ended]), (Passes::Resting, 2));
}

#[test]
fn a_completion_without_owed_work_starts_nothing() {
    use PassNews::{Due, Ended, Stop};
    assert_eq!(told([Ended]), (Passes::Resting, 0));
    assert_eq!(told([Due, Ended, Ended]), (Passes::Resting, 1));
    assert_eq!(told([Stop, Ended]), (Passes::Stopped, 0));
}

#[test]
fn no_pass_starts_after_a_stop() {
    use PassNews::{Due, Ended, Stop};
    assert_eq!(told([Stop, Due]), (Passes::Stopped, 0));
    assert_eq!(told([Due, Due, Stop, Due]), (Passes::Stopping, 1));
    assert_eq!(told([Due, Due, Stop, Ended, Due]), (Passes::Stopped, 1));
}

impl Tla for Passes {
    fn tla(&self) -> String {
        match self {
            Self::Resting => "resting",
            Self::Passing { again: false } => "passing",
            Self::Passing { again: true } => "again",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
        }.tla()
    }
}

impl Tla for PassNews {
    fn tla(&self) -> String {
        match self {
            Self::Due => "due",
            Self::Ended => "ended",
            Self::Stop => "stop",
        }.tla()
    }
}

impl Tla for StartPass {
    fn tla(&self) -> String { "pass".tla() }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_are_written_for_tlc() {
    let messages = [PassNews::Due, PassNews::Ended, PassNews::Stop];
    let module = transitions("PassesTransitions", Passes::Resting, &messages, 5);
    assert_eq!(module.matches("[from |-> ").count(), 5 * messages.len());
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("PassesTransitions.tla"), module).unwrap();
    }
}
