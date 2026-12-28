import RTDB.Erase.Forks
import RTDB.Erase.Ledger
import RTDB.Erase.Physical
import RTDB.Log.Contract
import Logkeeper.WitnessedTime
import RTDB.Erase.Views

namespace RTDB.Erase.Exec

private def choice (seed salt limit : Nat) : Nat :=
  ((seed + salt * 65537) * 1103515245 + 12345) / 65536 % limit

private theorem choice_sound (seed salt limit : Nat) (positive : 0 < limit) :
    choice seed salt limit < limit :=
  Nat.mod_lt _ positive

private def bit (b : Bool) : Nat := if b then 1 else 0

private theorem bit_sound (b : Bool) :
    (bit b = 1 ↔ b = true) ∧ (bit b = 0 ↔ b = false) := by
  cases b <;> decide

private def clipTag : Ledger.ClipAction → Nat
  | .keep => 0
  | .retargetFork => 1
  | .endOwner => 2

private theorem clipTag_sound (first second : Ledger.ClipAction) :
    clipTag first = clipTag second ↔ first = second := by
  cases first <;> cases second <;> decide

def trace (seed : Nat) : List Nat := Id.run do
  let sample := choice seed 1 1_000_000
  let latency := match choice seed 2 4 with
    | 0 => 0
    | 1 => 87_882_000_000
    | 2 => 87_882_000_001
    | _ => 120_000_000_000
  let retrySample := sample + latency / 1000 + 1
  let eraseAt := choice seed 3 16 + 1
  let cut := choice seed 4 22
  let applied := choice seed 5 22
  let forkCut := choice seed 6 22
  let touches := choice seed 7 2 == 1
  let inherited := choice seed 8 2 == 1
  let due := choice seed 9 2 == 1
  let rotated := choice seed 10 2 == 1
  let isFork := choice seed 11 2 == 1
  let terminalMatches := choice seed 12 2 == 1
  let timely := decide (latency ≤ 87_882_000_000)
  -- The deadline is armed on a stamp of the ceiling of the sample that confirmed it (Logkeeper `Stamp.assign`, then
  -- `arm_deadline`): the instant is the ceiling, so the emitted value is unchanged.
  let armedOn : Int := if timely then ↑sample else ↑retrySample
  let finalDue := ((Logkeeper.WitnessedTime.Stamp.assign ⟨none, some armedOn⟩ armedOn).bind fun s =>
    Logkeeper.WitnessedTime.canon.arm ⟨none, some s.time⟩ 120_000_000).getD armedOn
  let rotationCut := eraseAt + 3
  let disposition := Ledger.clip_action (due && rotated) (decide (cut < rotationCut)) isFork
  let finalPosition := if terminalMatches then rotationCut + 1 else rotationCut + 2
  return [sample, latency, retrySample, eraseAt, cut, applied, forkCut, bit touches,
    bit inherited, bit due, bit rotated, bit isFork, finalPosition, finalDue.toNat,
    bit (Views.withheld cut applied eraseAt touches due inherited),
    Forks.inherited_bound eraseAt forkCut, clipTag disposition,
    bit (Ledger.disposal_receipt rotationCut (rotationCut + 1) finalPosition 17 17),
    bit (Physical.backup_erased (!isFork) cut eraseAt due rotated)]

theorem trace_sound (seed : Nat) :
    (trace seed).length = 19 ∧ ∃ sample < 1_000_000, (trace seed).head? = some sample :=
  ⟨rfl, choice seed 1 1_000_000, choice_sound _ _ _ (by decide), rfl⟩

def emit : String :=
  String.intercalate "\n" ((List.range 4096).map fun seed =>
    String.intercalate "\t" ((trace seed).map toString)) ++ "\n"

theorem emit_sound :
    ∃ lines : List String, lines.length = 4096 ∧
      (∀ line ∈ lines, ∃ row : List Nat, row.length = 19 ∧
        line = String.intercalate "\t" (row.map toString)) ∧
      emit = String.intercalate "\n" lines ++ "\n" := by
  let lines := (List.range 4096).map fun seed => String.intercalate "\t" ((trace seed).map toString)
  refine ⟨lines, by simp [lines], ?_, rfl⟩
  intro line member
  obtain ⟨seed, _, rfl⟩ := List.mem_map.mp member
  exact ⟨trace seed, (trace_sound seed).1, rfl⟩

end RTDB.Erase.Exec
