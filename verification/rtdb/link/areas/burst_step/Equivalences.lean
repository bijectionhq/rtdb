import RTDB.Link.Generated
import RTDB.Writer.BurstStep

/-! `writer/src/pipeline/writer/submission/burst_step.rs`: the specifications that Verus area `burst_step` holds `may_send`,
`holds_none` and `sends_again` to are the decisions of Lean `RTDB.Writer.BurstStep`. -/

namespace RTDB.Link.burst_step

open RTDB.Writer

def gateOf : SendGate → BurstStep.SendGate
  | .Open => .opened
  | .Busy => .busy
  | .Drain => .drain

def endOf : Ended → BurstStep.Ended
  | .Absent => .absent
  | .Spent => .spent
  | .MayHold => .mayHold

theorem link_sends_next (gate : Option SendGate) (inFlight depth : Nat) (held : Bool) :
    sends_next gate inFlight depth held ↔ BurstStep.maySend (gate.map gateOf) inFlight depth held = true := by
  cases gate with
  | none => cases held <;> simp [sends_next, BurstStep.maySend]
  | some gate => cases gate <;> cases held <;> simp [sends_next, BurstStep.maySend, gateOf]

theorem index_at (ends : List Ended) (n : Nat) (inside : n < ends.length) : seqIndex ends (n : Int) = ends[n] := by
  simp [seqIndex, inside]

theorem link_none_held (ends : List Ended) : none_held ends ↔ BurstStep.holdsNone (ends.map endOf) = true := by
  rw [BurstStep.holdsNone_iff]
  unfold none_held
  constructor
  · intro free e there same
    obtain ⟨rust, member, rfl⟩ := List.mem_map.mp there
    obtain ⟨n, inside, here⟩ := List.getElem_of_mem member
    have clear := free (n : Int) ⟨Int.natCast_nonneg _, Int.ofNat_lt.mpr inside⟩
    rw [index_at ends n inside, here] at clear
    cases rust <;> simp_all [endOf]
  · intro free i range
    obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le range.1
    have inside : n < ends.length := by omega
    have clear := free _ (List.mem_map_of_mem (f := endOf) (List.getElem_mem inside))
    rw [index_at ends n inside]
    cases rust : ends[n] <;> simp_all [endOf]

theorem link_every_absent (ends : List Ended) :
    every_absent ends ↔ BurstStep.everyAbsent (ends.map endOf) = true := by
  rw [BurstStep.everyAbsent_iff]
  unfold every_absent
  constructor
  · intro gone e there
    obtain ⟨rust, member, rfl⟩ := List.mem_map.mp there
    obtain ⟨n, inside, here⟩ := List.getElem_of_mem member
    have clear := gone (n : Int) ⟨Int.natCast_nonneg _, Int.ofNat_lt.mpr inside⟩
    rw [index_at ends n inside, here] at clear
    cases rust <;> simp_all [endOf]
  · intro gone i range
    obtain ⟨n, rfl⟩ := Int.eq_ofNat_of_zero_le range.1
    have inside : n < ends.length := by omega
    have clear := gone _ (List.mem_map_of_mem (f := endOf) (List.getElem_mem inside))
    rw [index_at ends n inside]
    cases rust : ends[n] <;> simp_all [endOf]

theorem link_goes_again (ends : List Ended) (rewinds resent stopped : Bool) :
    goes_again ends rewinds resent stopped ↔
      BurstStep.sendsAgain (ends.map endOf) rewinds resent stopped = true := by
  unfold goes_again BurstStep.sendsAgain
  rw [link_every_absent, Bool.and_eq_true]
  cases rewinds <;> cases resent <;> cases stopped <;> simp

#print axioms link_sends_next
#print axioms link_none_held
#print axioms link_every_absent
#print axioms link_goes_again

end RTDB.Link.burst_step
