use rtdb_effects::actor::tla::Tla;
use rtdb_value::outcome::OutcomeEffect;

use super::*;

/// The most groups in flight for which the decisions are written.
const DEPTH: usize = 2;
const GATES: [SendGate; 2] = [SendGate::Open, SendGate::Drain];
const ENDS: [Ended; 2] = [Ended::Absent, Ended::MayHold];

impl Tla for SendGate {
    fn tla(&self) -> String {
        match self {
            Self::Open => "open",
            Self::Drain => "drain",
        }.tla()
    }
}

impl Tla for Ended {
    fn tla(&self) -> String {
        match self {
            Self::Absent => "absent",
            Self::MayHold => "may_hold",
        }.tla()
    }
}

fn flag(value: bool) -> &'static str {
    if value { "TRUE" } else { "FALSE" }
}

/// Every way in which one to `DEPTH` groups can have ended.
fn every_end() -> Vec<Vec<Ended>> {
    let mut all: Vec<_> = ENDS.iter().map(|end| vec![*end]).collect();
    let mut last = all.clone();
    for _ in 1..DEPTH {
        last = last.iter().flat_map(|ends| ENDS.iter().map(move |end| [ends.as_slice(), &[*end]].concat())).collect();
        all.extend(last.iter().cloned());
    }
    all
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_decisions_are_written_for_tlc() {
    let sends: Vec<_> = std::iter::once(None).chain(GATES.map(Some)).flat_map(|gate| (0..=DEPTH).map(move |in_flight| {
        let name = gate.map_or_else(|| "none".tla(), |gate| gate.tla());
        format!("  [gate |-> {name}, in_flight |-> {in_flight}, sends |-> {}]", flag(may_send(gate, in_flight, DEPTH)))
    })).collect();
    let landings: Vec<_> = GATES.into_iter().flat_map(|gate| (0..DEPTH).map(move |remaining| {
        format!("  [gate |-> {}, remaining |-> {remaining}, to |-> {}]", gate.tla(), gate.after_landing(remaining).tla())
    })).collect();
    let failures: Vec<_> = every_end().iter().flat_map(|ends| [false, true].map(|resent| {
        let names: Vec<_> = ends.iter().map(Tla::tla).collect();
        format!("  [ends |-> <<{}>>, resent |-> {}, again |-> {}, none_held |-> {}]", names.join(", "), flag(resent),
            flag(sends_again(ends, resent, false)), flag(holds_none(ends)))
    })).collect();
    let told: Vec<_> = ENDS.iter().map(|end| {
        let effect = match write_state(*end).effect() {
            OutcomeEffect::NotApplied => "not_applied",
            OutcomeEffect::MayHaveApplied => "may_have_applied",
        };
        format!("  [end |-> {}, effect |-> {}]", end.tla(), effect.tla())
    }).collect();
    let module = format!(
        "---- MODULE BurstDecisions ----\n\\* Written from the running code by submission/burst_step/tests.rs.\n\
         Sends == {{\n{}\n}}\n\nLandings == {{\n{}\n}}\n\nFailures == {{\n{}\n}}\n\nTold == {{\n{}\n}}\n====\n",
        sends.join(",\n"), landings.join(",\n"), failures.join(",\n"), told.join(",\n"),
    );
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("BurstDecisions.tla"), module).unwrap();
    }
}

#[test]
fn rolls_neither_spend_nor_restore_the_one_definite_retry() {
    let absent = [Ended::Absent];
    assert_eq!(retry_step(&absent, false, false, false), Some(true));
    assert_eq!(retry_step(&absent, false, true, false), None);
    for resent in [false, true] {
        assert_eq!(retry_step(&absent, true, resent, false), Some(resent));
        assert_eq!(retry_step(&absent, true, resent, true), None);
        assert_eq!(retry_step(&[Ended::Absent, Ended::MayHold], true, resent, false), None);
    }
}
