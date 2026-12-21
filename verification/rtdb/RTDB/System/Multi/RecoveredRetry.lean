import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage

open RTDB.Core.Resolve

variable {A V : Type}

/-- Use the installed head and the actual final round of reads.
The predecessor may include intervening controls. -/
theorem Directory.retry_ready (d : Directory A) (t : Retained.Turn A)
    {p : Core.Pos} {time : Core.Time} {deps : List Nat}
    (head : d.resumeState.lastTx = some (p, time))
    (reads : t.reads = some ⟨t.predecessor, t.request.slot, deps⟩)
    (covered : t.required.all (fun key => deps.contains key) = true)
    (prior : p ≤ t.predecessor.pos ∧ time ≤ t.predecessor.time ∧
      (p = t.predecessor.pos → time = t.predecessor.time))
    (grant : t.predecessor.pos < t.grant ∧ t.sample ≤ t.assigned ∧
      (0 < t.predecessor.pos → t.predecessor.time ≤ t.assigned)) :
    t.ready d.resumeState = true := by
  simp only [Retained.Turn.ready, reads, head, covered, Bool.and_eq_true,
    decide_eq_true_eq, and_assoc]
  exact ⟨rfl, rfl, rfl, grant.1, grant.2.1, grant.2.2, prior⟩

/-- An installed hit bypasses fresh admission even if the body is gone.
Readiness still tests the current turn against the recovered head.
The floor is the installed floor, never the retry's new sample. -/
theorem Directory.occupied_judge (d : Directory A) (t : Retained.Turn A) (e : Entry A)
    (hit : d.lookup t.request.slot = some e) :
    Retained.judge d.resumeState t =
      if t.pending.any (Retained.joins t.request.slot) then .join
      else if Retained.reached d.floor t.request.slot.horizon then .answer .expired
      else if !t.ready d.resumeState then .unavailable
      else if Retained.lapsed d.floor t.request.slot e.time t.retention then .answer .expired
      else match e.body with
        | none => .answer (.unverifiable e.pos)
        | some b => if t.request = b.fingerprint then .answer (.original e.pos b.decision)
                    else .answer .conflict := by
  have floor : d.resumeState.floor = d.floor := rfl
  have row : d.resumeState.rows t.request.slot =
      some ⟨e.pos, e.time, e.body.map fun b =>
        ⟨b.fingerprint, e.pos, e.time, b.decision, b.units, 0⟩⟩ := by
    simp [resumeState, annotate, hit, Retained.project]
  cases pending : t.pending.any (Retained.joins t.request.slot) with
  | true => simp [Retained.judge, pending]
  | false =>
    cases ready : t.ready d.resumeState <;>
      cases reached : Retained.reached d.floor t.request.slot.horizon <;>
      simp [Retained.judge, pending, ready, Retained.observe, Retained.Query.slot, floor, reached, row]
    cases lapse : Retained.lapsed d.floor t.request.slot e.time t.retention with
    | true => rfl
    | false =>
      cases body : e.body with
      | none => rfl
      | some b =>
        by_cases same : t.request = b.fingerprint <;> simp [Retained.compareBody, same]

theorem Directory.occupied_no_append (d : Directory A) (input : Multi.Record.Input V A)
    (e : Entry A) (hit : d.lookup input.turn.request.slot = some e) :
    input.append? d.resumeState = none := by
  unfold Multi.Record.Input.append?
  rw [d.occupied_judge input.turn e hit]
  cases pending : input.turn.pending.any (Retained.joins input.turn.request.slot) <;>
    cases live : Retained.reached d.floor input.turn.request.slot.horizon <;>
    cases ready : input.turn.ready d.resumeState <;>
    cases held : Retained.lapsed d.floor input.turn.request.slot e.time input.turn.retention <;>
    simp
  cases e.body with
  | none => rfl
  | some b =>
    by_cases h : input.turn.request = b.fingerprint <;> simp [h]

variable {pos : Core.Pos} {time : Core.Time} {body : Kept A}

theorem Directory.original_retry (d : Directory A) (t : Retained.Turn A)
    (hit : d.lookup t.request.slot = some ⟨pos, time, some body⟩)
    (alone : t.pending.any (Retained.joins t.request.slot) = false)
    (ready : t.ready d.resumeState = true)
    (live : Retained.reached d.floor t.request.slot.horizon = false)
    (held : Retained.lapsed d.floor t.request.slot time t.retention = false)
    (same : t.request = body.fingerprint) :
    Retained.judge d.resumeState t = .answer (.original pos body.decision) := by
  rw [d.occupied_judge t _ hit]
  rw [alone, ready, live, held]
  simp [same]

theorem Directory.conflict_retry (d : Directory A) (t : Retained.Turn A)
    (hit : d.lookup t.request.slot = some ⟨pos, time, some body⟩)
    (alone : t.pending.any (Retained.joins t.request.slot) = false)
    (ready : t.ready d.resumeState = true)
    (live : Retained.reached d.floor t.request.slot.horizon = false)
    (held : Retained.lapsed d.floor t.request.slot time t.retention = false)
    (different : t.request ≠ body.fingerprint) :
    Retained.judge d.resumeState t = .answer .conflict := by
  rw [d.occupied_judge t _ hit]
  simp [alone, ready, live, held, different]

/-- At the bounded horizon, even physical absence and a failed read
cannot turn expiry into a new journal contribution. -/
theorem Directory.reached_no_append (d : Directory A) (input : Multi.Record.Input V A)
    (expired : Retained.reached d.floor input.turn.request.slot.horizon = true) :
    input.append? d.resumeState = none := by
  have floor : d.resumeState.floor = d.floor := rfl
  cases pending : input.turn.pending.any (Retained.joins input.turn.request.slot) <;>
    cases ready : input.turn.ready d.resumeState <;>
    simp [Multi.Record.Input.append?, Retained.judge, pending, ready, Retained.observe,
      Retained.Query.slot, floor, expired]

open Multi.Record.ExampleA in
/-- No predictor using just the shared material, head and original focus
can even tell whether the next turn contributes a record. -/
theorem focus_loses_append :
    ∃ a b : Retained.State Nat,
      a.lastTx = b.lastTx ∧
      (directory a).focus (req 2).slot = (directory b).focus (req 2).slot ∧
      (directory a).observe (.retry (req 2)) 1000 true true = .original 42 (.applied 42) ∧
      (directory b).observe (.retry (req 2)) 1000 true true = .original 42 (.applied 42) ∧
      (intake 3 44 43 43 120 150 160 []).append? a = none ∧
      (intake 3 44 43 43 120 150 160 []).append? b = some (issued 3 44 160 150) := by
  obtain ⟨_, _, _, _, head, focus, answered, appended, _⟩ := material_loses_turn
  refine ⟨_, _, head, focus, rfl, rfl, ?_, ?_⟩
  · unfold Multi.Record.Input.append?
    rw [answered]
  · unfold Multi.Record.Input.append?
    rw [appended]

#print axioms Directory.retry_ready
#print axioms Directory.occupied_judge
#print axioms Directory.occupied_no_append
#print axioms Directory.original_retry
#print axioms Directory.conflict_retry
#print axioms Directory.reached_no_append
#print axioms focus_loses_append

end RTDB.System.Multi.RecoveredImage
