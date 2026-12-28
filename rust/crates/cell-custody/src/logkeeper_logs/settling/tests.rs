use rtdb_effects::actor::tla::{Tla, exclusive_transitions};

use super::*;

#[test]
fn a_failed_pass_is_not_repeated_before_its_retry_is_due() {
    let failed = Settling::Pass.step(SettlingNews::Settled { failed: true });
    assert_eq!(failed.rank(SettlingSource::Owed), None);
    assert_eq!(failed.step(SettlingNews::Owed), failed);
    let retried = failed.step(SettlingNews::TimeUp).step(SettlingNews::HeadsRead);
    assert_eq!(retried.posture(), Posture::Acting(SettlingAct::Settle));
}

#[test]
fn owed_work_wakes_a_successful_pass_but_cannot_interrupt_a_head_read() {
    let waiting = Settling::Pass.step(SettlingNews::Settled { failed: false });
    assert_eq!(waiting.step(SettlingNews::Owed), Settling::Pass);
    assert_eq!(waiting.step(SettlingNews::HeadsRead), waiting);
    assert_eq!(waiting.step(SettlingNews::Settled { failed: true }), waiting);
    let reading = waiting.step(SettlingNews::TimeUp);
    assert_eq!(reading, Settling::Reading);
    assert_eq!(reading.step(SettlingNews::Owed), reading);
    assert_eq!(reading.step(SettlingNews::Stop), reading);
    assert_eq!(reading.step(SettlingNews::HeadsRead), Settling::Pass);
}

#[test]
fn a_stop_waits_for_the_pass_and_then_goes_first() {
    assert_eq!(Settling::Pass.rank(SettlingSource::Stop), None);
    assert_eq!(Settling::Reading.rank(SettlingSource::Stop), None);
    for failed in [false, true] {
        let waiting = Settling::Pass.step(SettlingNews::Settled { failed });
        assert_eq!(waiting.rank(SettlingSource::Stop), Some(0));
        assert_eq!(waiting.step(SettlingNews::Stop).posture(), Posture::Ended);
    }
}

impl Tla for Settling {
    fn tla(&self) -> String {
        let (phase, retry) = match self {
            Self::Pass => ("pass", false),
            Self::Waiting { retry } => ("waiting", *retry),
            Self::Reading => ("reading", false),
            Self::Stopped => ("stopped", false),
        };
        format!("[phase |-> {}, retry |-> {}]", phase.tla(), if retry { "TRUE" } else { "FALSE" })
    }
}

impl Tla for SettlingSource {
    fn tla(&self) -> String {
        match self {
            Self::Stop => "stop",
            Self::Owed => "owed",
            Self::Timer => "timer",
        }.tla()
    }
}

impl Tla for SettlingNews {
    fn tla(&self) -> String {
        match self {
            Self::Stop => "stop",
            Self::Owed => "owed",
            Self::TimeUp => "time_up",
            Self::Settled { failed: false } => "settled",
            Self::Settled { failed: true } => "failed",
            Self::HeadsRead => "heads_read",
        }.tla()
    }
}

impl Tla for SettlingAct {
    fn tla(&self) -> String {
        match self {
            Self::Settle => "settle",
            Self::ReadHeads => "read_heads",
        }.tla()
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_are_written_for_tlc() {
    use SettlingSource::{Owed, Stop, Timer};
    let module = exclusive_transitions(
        "SettlingTransitions", Settling::Pass, &[Stop, Owed, Timer],
        &[(Stop, SettlingNews::Stop), (Owed, SettlingNews::Owed), (Timer, SettlingNews::TimeUp)],
        &[SettlingNews::Settled { failed: false }, SettlingNews::Settled { failed: true }, SettlingNews::HeadsRead], 5,
    );
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("SettlingTransitions.tla"), module).unwrap();
    }
}
