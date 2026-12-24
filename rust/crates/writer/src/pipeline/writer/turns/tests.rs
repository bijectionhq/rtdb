use rtdb_effects::actor::tla::{Tla, exclusive_transitions};

use super::*;

const SOURCES: [WriterSource; 15] = [
    WriterSource::Revocations, WriterSource::Fences, WriterSource::IdleCut, WriterSource::Relief, WriterSource::SeedTurn,
    WriterSource::Controls, WriterSource::Input, WriterSource::Cut, WriterSource::Ship, WriterSource::Shipped,
    WriterSource::Recovery, WriterSource::HoldLease, WriterSource::Expiry, WriterSource::Seeding, WriterSource::Reclaim,
];

fn every_gate() -> impl Iterator<Item = Gates> {
    [CutBar::Idle, CutBar::Beside, CutBar::Blocking].into_iter().flat_map(|cut| {
        [false, true].into_iter().flat_map(move |pressure| {
            [false, true].into_iter().map(move |seed_due| Gates { cut, pressure, seed_due })
        })
    })
}

#[test]
fn a_writer_that_takes_no_submission_hears_the_end_of_its_cut() {
    for gates in every_gate() {
        let listening = Turns::Listening(gates);
        assert!(listening.rank(WriterSource::Input).is_some() || listening.rank(WriterSource::Cut).is_some());
        assert!(listening.rank(WriterSource::Controls).is_some());
    }
}

#[test]
fn only_an_idle_cut_slot_is_offered_a_new_cut() {
    for gates in every_gate() {
        let listening = Turns::Listening(gates);
        for source in [WriterSource::IdleCut, WriterSource::Relief] {
            assert_eq!(listening.rank(source).is_some(), gates.cut == CutBar::Idle);
        }
    }
}

#[test]
fn a_waiting_control_is_heard_before_a_ready_submission() {
    for gates in every_gate() {
        let listening = Turns::Listening(gates);
        let control = listening.rank(WriterSource::Controls).unwrap();
        assert!(listening.rank(WriterSource::Input).is_none_or(|input| control < input));
    }
}

#[test]
fn no_two_listened_sources_share_a_place() {
    for gates in every_gate() {
        let mut places: Vec<_> = SOURCES.iter().filter_map(|source| Turns::Listening(gates).rank(*source)).collect();
        let heard = places.len();
        places.sort_unstable();
        places.dedup();
        assert_eq!(places.len(), heard);
    }
}

fn flag(value: bool) -> &'static str {
    if value { "TRUE" } else { "FALSE" }
}

impl Tla for CutBar {
    fn tla(&self) -> String {
        match self {
            Self::Idle => "idle",
            Self::Beside => "beside",
            Self::Blocking => "blocking",
        }.tla()
    }
}

impl Tla for Gates {
    fn tla(&self) -> String {
        format!("[cut |-> {}, pressure |-> {}, seed_due |-> {}]", self.cut.tla(), flag(self.pressure), flag(self.seed_due))
    }
}

impl Tla for Turns {
    fn tla(&self) -> String {
        match self {
            Self::Planning => "[phase |-> \"planning\"]".into(),
            Self::Listening(gates) => format!("[phase |-> \"listening\", gates |-> {}]", gates.tla()),
            Self::Dispatching => "[phase |-> \"dispatching\"]".into(),
            Self::Keeping => "[phase |-> \"keeping\"]".into(),
            Self::Ended => "[phase |-> \"ended\"]".into(),
        }
    }
}

impl Tla for WriterSource {
    fn tla(&self) -> String {
        match self {
            Self::Revocations => "revocations",
            Self::Fences => "fences",
            Self::IdleCut => "idle_cut",
            Self::Relief => "relief",
            Self::SeedTurn => "seed_turn",
            Self::Input => "input",
            Self::Controls => "controls",
            Self::Cut => "cut",
            Self::Ship => "ship",
            Self::Shipped => "shipped",
            Self::Recovery => "recovery",
            Self::HoldLease => "hold_lease",
            Self::Expiry => "expiry",
            Self::Seeding => "seeding",
            Self::Reclaim => "reclaim",
        }.tla()
    }
}

impl Tla for WriterEvent {
    fn tla(&self) -> String {
        let kind = match self {
            Self::Planned(gates) => return format!("[kind |-> \"planned\", gates |-> {}]", gates.tla()),
            Self::Queued => "queued",
            Self::Submission => "submission",
            Self::Control => "control",
            Self::Upkeep => "upkeep",
            Self::Closed => "closed",
            Self::Done => "done",
            Self::WriterEnded => "writer_ended",
        };
        format!("[kind |-> {}]", kind.tla())
    }
}

impl Tla for WriterAct {
    fn tla(&self) -> String {
        match self {
            Self::Plan => "plan",
            Self::Dispatch => "dispatch",
            Self::Keep => "keep",
        }.tla()
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_are_written_for_tlc() {
    let news: Vec<_> = SOURCES.into_iter().flat_map(|source| match source {
        WriterSource::Revocations => vec![(source, WriterEvent::Submission)],
        WriterSource::Input => vec![(source, WriterEvent::Submission), (source, WriterEvent::Closed)],
        WriterSource::Controls => vec![(source, WriterEvent::Control), (source, WriterEvent::Closed)],
        _ => vec![(source, WriterEvent::Upkeep)],
    }).collect();
    let answers: Vec<_> = every_gate().map(WriterEvent::Planned)
        .chain([WriterEvent::Queued, WriterEvent::Done, WriterEvent::WriterEnded]).collect();
    let module = exclusive_transitions("TurnsTransitions", Turns::Planning, &SOURCES, &news, &answers, 16);
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("TurnsTransitions.tla"), module).unwrap();
    }
}
