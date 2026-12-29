import RTDB.Link.Generated
import RTDB.Writer.BurstStep

/-! `writer/src/pipeline/writer/submission/burst_step.rs`: the specifications that Verus area `burst_step` holds `may_send`,
`holds_none`, `sends_again`, `retry_step` and `has_room` to are the decisions of Lean `RTDB.Writer.BurstStep`. -/

namespace RTDB.Link.burst_step

open RTDB.Writer

def gateOf : SendGate → BurstStep.SendGate
  | .Open => .opened
  | .Drain => .drain

def endOf : Ended → BurstStep.Ended
  | .Absent => .absent
  | .MayHold => .mayHold

theorem link_sends_next (gate : Option SendGate) (inFlight depth : Nat) :
    sends_next gate inFlight depth ↔ BurstStep.maySend (gate.map gateOf) inFlight depth = true := by
  cases gate with
  | none => simp [sends_next, BurstStep.maySend]
  | some gate => cases gate <;> simp [sends_next, BurstStep.maySend, gateOf]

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

theorem link_goes_again (ends : List Ended) (resent stopped : Bool) :
    goes_again ends resent stopped ↔
      BurstStep.sendsAgain (ends.map endOf) resent stopped = true := by
  unfold goes_again BurstStep.sendsAgain
  rw [link_none_held, Bool.and_eq_true, Bool.and_eq_true]
  cases resent <;> cases stopped <;> simp

theorem link_retry_allowed (ends : List Ended) (rolled resent stopped : Bool) :
    retry_allowed ends rolled resent stopped ↔
      BurstStep.retryAllowed (ends.map endOf) rolled resent stopped = true := by
  unfold retry_allowed BurstStep.retryAllowed BurstStep.sendsAgain
  rw [link_none_held]
  cases rolled <;> cases resent <;> cases stopped <;> simp

theorem link_window_open (batches bytes slots budget : Nat) :
    window_open batches bytes slots budget ↔ BurstStep.windowOpen batches bytes slots budget := by
  rfl

#print axioms link_sends_next
#print axioms link_none_held
#print axioms link_retry_allowed
#print axioms link_window_open
#print axioms link_goes_again

end RTDB.Link.burst_step
