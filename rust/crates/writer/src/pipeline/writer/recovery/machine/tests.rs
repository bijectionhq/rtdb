use std::collections::{BTreeSet, VecDeque};

use rtdb_effects::actor::tla::Tla;

use super::*;

/// What the steps of a recovery after an unknown append can come to.
const OUTCOMES: [(&str, StepOutcome); 13] = [
    ("rolled", StepOutcome::AppendRecovered { rolled: true }),
    ("resumed", StepOutcome::AppendRecovered { rolled: false }),
    ("fenced", StepOutcome::AppendFencedOrHeadMoved),
    ("unfenced", StepOutcome::Unfenced { unfenced: true, fence_seen: false }),
    ("fence_seen", StepOutcome::Unfenced { unfenced: false, fence_seen: true }),
    ("unreachable", StepOutcome::Unfenced { unfenced: false, fence_seen: false }),
    ("roll_done", StepOutcome::Roll(RollOutcome::Rolled)),
    ("roll_unknown", StepOutcome::Roll(RollOutcome::UnknownWithUnknownSeen)),
    ("roll_lost", StepOutcome::Roll(RollOutcome::LostHold)),
    ("roll_fenced", StepOutcome::Roll(RollOutcome::FencedOrHeadMoved)),
    ("roll_failed", StepOutcome::Roll(RollOutcome::OtherError)),
    ("head_held", StepOutcome::FreshHead(Some(0))),
    ("head_lost", StepOutcome::FreshHead(None)),
];

impl Tla for SeatRecoveryStep {
    fn tla(&self) -> String {
        match self {
            Self::RecoverAppend => "recover_append",
            Self::CheckUnfenced => "check_unfenced",
            Self::RollSegment => "roll_segment",
            Self::ReadFreshHead => "read_fresh_head",
            Self::Proceed(_) => "proceed",
            Self::Withdraw => "withdraw",
            Self::FailUnreachable => "fail_unreachable",
            Self::FailRollError => "fail_roll_error",
            Self::Unasked => "unasked",
        }.tla()
    }
}

/// The cause is the same in every state of one recovery, so it is not a part of the value.
impl Tla for SeatRecoveryMachine {
    fn tla(&self) -> String {
        let phase = match self.phase {
            SeatRecoveryPhase::AwaitingRecoverAppend => "append",
            SeatRecoveryPhase::AwaitingUnfenced => "unfenced",
            SeatRecoveryPhase::AwaitingRoll => "roll",
            SeatRecoveryPhase::AwaitingFreshHead => "head",
            SeatRecoveryPhase::Done => "done",
        };
        format!("{phase}{}", if self.rolls { "_rolled" } else { "" }).tla()
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_recovery_of_an_unknown_append_is_written_for_tlc() {
    let unknown = StandFlags { unknown_seen: true, fence_seen: false, reseal_forced: false };
    let (first, asked) = SeatRecoveryMachine::start(RecoveryCause::Other, Some(unknown));
    let mut reached = BTreeSet::from([first.tla()]);
    let mut open = VecDeque::from([first]);
    let mut rows = Vec::new();
    while let Some(state) = open.pop_front() {
        for (name, outcome) in OUTCOMES {
            let mut next = state;
            let step = next.advance(outcome);
            rows.push(format!("  [from |-> {}, outcome |-> {}, to |-> [at |-> {}, asks |-> {}]]",
                state.tla(), name.tla(), next.tla(), step.tla()));
            if reached.insert(next.tla()) { open.push_back(next); }
        }
    }
    let module = format!(
        "---- MODULE RecoverySteps ----\n\\* Written from the running code by recovery/machine/tests.rs.\n\
         RecoveryStart == [at |-> {}, asks |-> {}]\n\nRecoveryRows == {{\n{}\n}}\n====\n",
        first.tla(), asked.tla(), rows.join(",\n"),
    );
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("RecoverySteps.tla"), module).unwrap();
    }
}
