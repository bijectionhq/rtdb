import RTDB.Link.Generated
import RTDB.Writer.LogHeadroom

/-! `writer/src/pipeline/cut_evidence/packs.rs` `has_room`, `takes` and `past`, the contracts of `evidence_has_room`,
`takes_reserve` and `spent_past_limit` in Verus area `retained_watch_ack`, are Lean `RTDB.Writer.LogHeadroom.room`, `takes`
and `past`. -/

namespace RTDB.Link.evidence_room

open RTDB.Writer

theorem link_has_room (kept quota : Nat) : has_room kept quota ↔ LogHeadroom.room quota kept = true := by
  rw [LogHeadroom.room_iff]
  unfold has_room
  omega

theorem link_takes (beyond erases : Bool) : takes beyond erases ↔ LogHeadroom.takes beyond erases = true := by
  cases beyond <;> cases erases <;> simp [takes, LogHeadroom.takes]

theorem link_past (room : Bool) (erasures : Option Nat) (spent : Nat) :
    past room erasures spent LogHeadroom.erasureReserve =
      (LogHeadroom.past room erasures spent).map (fun n => (n : Int)) := by
  cases room with
  | true => simp [past, LogHeadroom.past]
  | false =>
    cases erasures with
    | none => simp [past, LogHeadroom.past]
    | some records =>
      by_cases fits : spent + records ≤ LogHeadroom.erasureReserve
      · have cast : (spent : Int) + records ≤ LogHeadroom.erasureReserve := by omega
        simp [past, LogHeadroom.past, fits, cast]
      · have cast : ¬ (spent : Int) + records ≤ LogHeadroom.erasureReserve := by omega
        simp [past, LogHeadroom.past, fits, cast]

#print axioms link_has_room
#print axioms link_takes
#print axioms link_past

end RTDB.Link.evidence_room
