import RTDB.Link.Generated
import RTDB.Writer.RecordCharge

/-! `writer/src/pipeline/log_headroom.rs` `ceiling` and `stocked`, the contracts of `limit` and `stock` in Verus area
`log_headroom`, are Lean `RTDB.Writer.LogHeadroom.ceiling` and `RTDB.Writer.RecordCharge.admitWord` on a summed group. -/

namespace RTDB.Link.log_headroom

open RTDB.Writer

def rungOf : LogHeadroom.Class → Rung
  | .client => .Client
  | .control => .Control
  | .settlement => .Settlement
  | .flush => .Flush

theorem link_reserve (total : Nat) : reserve total = LogHeadroom.reserve total := by
  unfold reserve LogHeadroom.reserve
  split <;> omega

theorem link_ceiling (total : Nat) (c : LogHeadroom.Class) :
    ceiling total (rungOf c) = (LogHeadroom.ceiling total c : Int) := by
  have most := LogHeadroom.reserve_le total
  cases c <;> simp only [ceiling, rungOf, LogHeadroom.ceiling, link_reserve] <;> omega

/-- A sum of one representable group is itself. -/
private theorem summed (bytes : Nat) (small : bytes < RecordCharge.word) :
    RecordCharge.foldChecked 0 [bytes] = some bytes := by
  simp [RecordCharge.foldChecked, RecordCharge.checkedAdd, small]

theorem link_stocked (quota : Option Nat) (held bytes : Nat) (c : LogHeadroom.Class)
    (small : bytes < RecordCharge.word) :
    stocked quota held bytes (rungOf c) = (RecordCharge.admitWord quota held [bytes] c).map (fun n => (n : Int)) := by
  have sum := summed bytes small
  cases quota with
  | none =>
    simp only [stocked, RecordCharge.admitWord, sum, RecordCharge.checkedAdd, RecordCharge.word]
    by_cases fits : held + bytes < 18446744073709551616
    · have fits' : (held : Int) + (bytes : Int) ≤ (18446744073709551615 : Int) := by omega
      simp [fits, fits']
    · have fits' : ¬ ((held : Int) + (bytes : Int) ≤ (18446744073709551615 : Int)) := by omega
      simp [fits, fits']
  | some total =>
    simp only [stocked, RecordCharge.admitWord, sum, RecordCharge.checkedAdd, RecordCharge.word, link_ceiling]
    by_cases room : bytes ≤ LogHeadroom.ceiling total c - held
    · have room' : bytes = 0 ∨ (held : Int) + (bytes : Int) ≤ (LogHeadroom.ceiling total c : Int) := by omega
      by_cases fits : held + bytes < 18446744073709551616
      · have fits' : (held : Int) + (bytes : Int) ≤ (18446744073709551615 : Int) := by omega
        simp [room, room', fits, fits']
      · have fits' : ¬ ((held : Int) + (bytes : Int) ≤ (18446744073709551615 : Int)) := by omega
        simp [room, room', fits, fits']
    · have room' : ¬ (bytes = 0 ∨ (held : Int) + (bytes : Int) ≤ (LogHeadroom.ceiling total c : Int)) := by omega
      simp [room, room']

#print axioms link_reserve
#print axioms link_ceiling
#print axioms link_stocked

end RTDB.Link.log_headroom
