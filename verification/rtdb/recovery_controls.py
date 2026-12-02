"""Run the bounded replay baselines and controls from the tracked models."""

from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
TLA = Path("verification/tla")

BASELINES = ("RecoveryReplay", "FoldReplayCheck")
CONTROLS = {
    "RecoveryReplay": (
        ("RecoveryReplaySkipProbe", "ObservedAdmission"),
        ("RecoveryReplayFailFast", "RefreshBeforeRefusing"),
        ("RecoveryReplayRetrySame", "OnlyNewerCheckpointsRetried"),
        ("RecoveryReplayTrustProbe", "TailStartCovered"),
        ("RecoveryReplayReplacementWitness", "NeverOpenedReplacement"),
        ("RecoveryReplayPostProbeLossWitness", "NeverLostAfterProbe"),
    ),
    "FoldReplayCheck": (
        ("FoldReplayEarlyAck", "AcknowledgedIsApplied"),
        ("FoldReplayUncoveredTrim", "RetainedFloorCovered"),
        ("FoldReplayWitness", "Witness"),
    ),
}


def main():
    command = [sys.executable, "verification/rtdb/gate.py", "W2", "fold-replay-controls",
               "--range", "HEAD..HEAD"]
    for baseline in BASELINES:
        command.extend(("--tlc", str(TLA / f"{baseline}.tla"), str(TLA / f"{baseline}.cfg")))
    for model, controls in CONTROLS.items():
        for config, law in controls:
            command.extend(("--tlc-control", str(TLA / f"{model}.tla"), str(TLA / f"{config}.cfg"), law))
    return subprocess.call(command, cwd=ROOT)


if __name__ == "__main__":
    sys.exit(main())
