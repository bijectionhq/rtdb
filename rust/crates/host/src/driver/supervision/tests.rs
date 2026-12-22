use rtdb_effects::actor::tla::{Tla, exclusive_transitions};

use super::*;

#[test]
fn only_a_requested_shutdown_drains() {
    for running in [Supervising::Starting, Supervising::Serving] {
        let drained = running.step(HostEvent::Shutdown);
        assert_eq!(drained.posture(), Posture::Acting(HostAct::Drain));
        assert_eq!(drained.step(HostEvent::DrainEnded), Supervising::Stopping(Cause::Drained));
        for cause in [Cause::Killed, Cause::Requested, Cause::Failed] {
            assert_eq!(running.step(HostEvent::Stop(cause)).posture(), Posture::Acting(HostAct::StopComponents));
        }
    }
}

#[test]
fn a_stopping_process_hears_nothing() {
    for state in [Supervising::Draining, Supervising::Stopping(Cause::Failed), Supervising::Stopped(Cause::Failed)] {
        for source in [HostSource::Ready, HostSource::Commands, HostSource::Exit, HostSource::Components] {
            assert_eq!(state.rank(source), None);
        }
    }
}

impl Tla for Cause {
    fn tla(&self) -> String {
        match self {
            Self::Drained => "drained",
            Self::Killed => "killed",
            Self::Requested => "requested",
            Self::Failed => "failed",
        }.tla()
    }
}

impl Tla for Supervising {
    fn tla(&self) -> String {
        let (phase, cause) = match self {
            Self::Starting => ("starting", "none".tla()),
            Self::Serving => ("serving", "none".tla()),
            Self::Draining => ("draining", "none".tla()),
            Self::Stopping(cause) => ("stopping", cause.tla()),
            Self::Stopped(cause) => ("stopped", cause.tla()),
        };
        format!("[phase |-> {}, cause |-> {cause}]", phase.tla())
    }
}

impl Tla for HostSource {
    fn tla(&self) -> String {
        match self {
            Self::Ready => "ready",
            Self::Commands => "commands",
            Self::Exit => "exit",
            Self::Components => "components",
        }.tla()
    }
}

impl Tla for HostEvent {
    fn tla(&self) -> String {
        match self {
            Self::Ready => "[kind |-> \"ready\"]".into(),
            Self::Shutdown => "[kind |-> \"shutdown\"]".into(),
            Self::Stop(cause) => format!("[kind |-> \"stop\", cause |-> {}]", cause.tla()),
            Self::ComponentEnded => "[kind |-> \"component_ended\"]".into(),
            Self::DrainEnded => "[kind |-> \"drain_ended\"]".into(),
            Self::AllStopped => "[kind |-> \"all_stopped\"]".into(),
        }
    }
}

impl Tla for HostAct {
    fn tla(&self) -> String {
        match self {
            Self::Drain => "drain",
            Self::StopComponents => "stop",
        }.tla()
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_are_written_for_tlc() {
    use HostSource::{Commands, Components, Exit, Ready};
    let news = [
        (Ready, HostEvent::Ready), (Ready, HostEvent::Stop(Cause::Failed)),
        (Commands, HostEvent::Shutdown), (Commands, HostEvent::Stop(Cause::Killed)),
        (Exit, HostEvent::Stop(Cause::Requested)),
        (Components, HostEvent::ComponentEnded), (Components, HostEvent::Stop(Cause::Failed)),
    ];
    let module = exclusive_transitions(
        "SupervisionTransitions", Supervising::Starting, &[Ready, Commands, Exit, Components], &news,
        &[HostEvent::DrainEnded, HostEvent::AllStopped], 11,
    );
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("SupervisionTransitions.tla"), module).unwrap();
    }
}
