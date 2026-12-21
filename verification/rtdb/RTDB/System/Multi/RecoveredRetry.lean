import RTDB.System.Multi.RecoveredImage
import RTDB.System.Multi.ReceiptReplay
import RTDB.System.Multi.DurableOutcome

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
  exact ⟨trivial, trivial, trivial, grant.1, grant.2.1, grant.2.2, prior⟩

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
    simp [Directory.resumeState, annotate, hit, Retained.project]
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

namespace ReceiptReplay

variable {B : Type} {src : Source B V A} {base out : Material × Directory A}
  {chunks : List (Chunk V A)} {front back : List (Retained.Event A)} {tx : Retained.Tx A}

/-- The replayed occurrence supplies the lookup, including undo and erasure.
No current result, grant, or read success is needed to exclude an append. -/
theorem installed_retry
    (installed : replay src base chunks = some out)
    (splitEvents : events chunks = front ++ .tx tx :: back)
    (fresh : (front.foldl Directory.step base.2).permits (.tx tx))
    (input : Multi.Record.Input V A) (slot : input.turn.request.slot = tx.request.slot) :
    input.append? out.2.resumeState = none ∧
    Retained.judge out.2.resumeState input.turn =
      if input.turn.pending.any (Retained.joins input.turn.request.slot) then .join
      else if Retained.reached out.2.floor input.turn.request.slot.horizon then .answer .expired
      else if !input.turn.ready out.2.resumeState then .unavailable
      else if Retained.lapsed out.2.floor input.turn.request.slot tx.time input.turn.retention
        then .answer .expired
      else if back.any (masks tx) then .answer (.unverifiable tx.pos)
      else if input.turn.request = tx.request then .answer (.original tx.pos tx.decision)
      else .answer .conflict := by
  have hit := installed_row installed splitEvents fresh
  rw [← slot] at hit
  refine ⟨out.2.occupied_no_append input _ hit, ?_⟩
  rw [out.2.occupied_judge input.turn _ hit]
  cases back.any (masks tx) <;> rfl

/-- At birth, the ordered event fold supplies the predecessor guard.
The occurrence can be in any packet and may already be masked. -/
theorem full_no_append
    (installed : full src chunks = some out)
    (legal : orderedEvents (Retained.project []) (events chunks))
    (member : Retained.Event.tx tx ∈ events chunks)
    (input : Multi.Record.Input V A) (slot : input.turn.request.slot = tx.request.slot) :
    input.append? out.2.resumeState = none := by
  obtain ⟨before, after, splitEvents⟩ := List.append_of_mem member
  rw [splitEvents] at legal
  have rest := ((ordered_append _ before (.tx tx :: after)).mp legal).2
  change Retained.admissible (Retained.project before) tx.request.slot ∧ _ at rest
  have fresh : (before.foldl Directory.step (directory (Retained.project []))).permits (.tx tx) := by
    rw [directory_suffix _ (coherent []), directory_permits]
    exact rest.1
  unfold full at installed
  exact (installed_retry installed splitEvents fresh input slot).1

open DurableOutcome in
/-- Compare the typed StoredReceipt projection with the installed symbolic
judgment for direct Submit. Agreement needs separation only for this pair,
and only when the two requests differ. No inversion of the digest. -/
theorem stored_retry_iff
    (installed : replay src base chunks = some out)
    (splitEvents : events chunks = front ++ .tx tx :: back)
    (fresh : (front.foldl Directory.step base.2).permits (.tx tx))
    (input : Multi.Record.Input V A) (slot : input.turn.request.slot = tx.request.slot)
    (alone : input.turn.pending.any (Retained.joins input.turn.request.slot) = false)
    (ready : input.turn.ready out.2.resumeState = true)
    (live : Retained.reached out.2.floor input.turn.request.slot.horizon = false)
    (held : Retained.lapsed out.2.floor input.turn.request.slot tx.time input.turn.retention = false)
    (visible : back.any (masks tx) = false) (c : Retained.RetryCodec)
    (wire : RecordFields A)
    (decoded : DurableOutcome.decodeRecord aligned wire = some (tx, Retained.submitFingerprint c tx.request, none)) :
    (recover aligned input.turn.request.slot tx.pos tx.time wire).map
        (fun b => Retained.Verdict.answer (b.retry (Retained.submitFingerprint c input.turn.request))) =
      some (Retained.judge out.2.resumeState input.turn) ↔
    (input.turn.request ≠ tx.request →
      Retained.submitFingerprint c input.turn.request ≠ Retained.submitFingerprint c tx.request) := by
  have verdict := (installed_retry installed splitEvents fresh input slot).2
  rw [alone, live, ready, held, visible] at verdict
  rw [← Retained.comparison_iff (Retained.submitFingerprint c) tx input.turn.request slot,
    verdict, slot]
  have opened : recover aligned tx.request.slot tx.pos tx.time wire =
      some (Body.ofTx tx (Retained.submitFingerprint c tx.request) none none) := by
    unfold recover stage
    rw [decoded]
    exact stored_roundtrip tx _ none none aligned rfl rfl
  rw [opened]
  by_cases same : input.turn.request = tx.request <;>
    simp [Body.retry, Body.compare, Body.ofTx, Retained.compareFingerprint,
      Retained.compareBody, same, eq_comm]

end ReceiptReplay

#print axioms ReceiptReplay.installed_retry
#print axioms ReceiptReplay.full_no_append
#print axioms ReceiptReplay.stored_retry_iff
#print axioms Directory.retry_ready
#print axioms Directory.occupied_judge
#print axioms Directory.occupied_no_append
#print axioms Directory.original_retry
#print axioms Directory.conflict_retry
#print axioms Directory.reached_no_append
#print axioms focus_loses_append

namespace Compact

/-- Retry projection only. Units come from the row attachments, not the
encoded body. The selected slot includes anchor, namespace and key. -/
structure Body (A : Type) where
  fingerprint : Core.Digest
  decision : Retained.Decision A
  units : List Core.Digest
  deriving DecidableEq

structure Row (A : Type) where
  pos : Core.Pos
  time : Core.Time
  body : Option (Body A)
  deriving DecidableEq

def project (fp : Retained.Request → Core.Digest) (e : Entry A) : Row A :=
  ⟨e.pos, e.time, e.body.map fun b => ⟨fp b.fingerprint, b.decision, b.units⟩⟩

/-- Only after successful opening and association. An invalid body must
never be passed as a missing row or as a withdrawal. -/
def opened (units : List Core.Digest) (b : DurableOutcome.Body A) : Row A :=
  ⟨b.pos, b.time, some ⟨b.fingerprint, b.decision, units⟩⟩

def retry (floor : Option Core.Time) (slot : Retained.Slot) (wanted : Core.Digest)
    (duration : Nat) (available caughtUp : Bool) (row : Option (Row A)) :
    Retained.Observation A :=
  if !caughtUp then .behind else
  if Retained.reached floor slot.horizon then .expired else
  if !available then .unavailable else
  match row with
  | none => .miss
  | some e =>
    if Retained.lapsed floor slot e.time duration then .expired else
    match e.body with
    | none => .unverifiable e.pos
    | some b => if wanted = b.fingerprint then .original e.pos b.decision else .conflict

/-- No assumption about pairs hidden by the read gates. The original
request is used only on the agreement side of this equation. -/
theorem retry_eq (fp : Retained.Request → Core.Digest) (d : Directory A)
    (r : Retained.Request) (duration : Nat) (available caughtUp : Bool)
    (separate : ∀ p t b, d.lookup r.slot = some ⟨p, t, some b⟩ →
      caughtUp = true → Retained.reached d.floor r.slot.horizon = false →
      available = true → Retained.lapsed d.floor r.slot t duration = false →
      r ≠ b.fingerprint → fp r ≠ fp b.fingerprint) :
    retry d.floor r.slot (fp r) duration available caughtUp ((d.lookup r.slot).map (project fp)) =
      d.observe (.retry r) duration available caughtUp := by
  simp only [retry, Directory.observe, Retained.observe, Retained.Query.slot, annotate]
  cases caughtUp with
  | false => rfl
  | true =>
    by_cases live : Retained.reached d.floor r.slot.horizon = true
    · simp [live]
    · have hlive : Retained.reached d.floor r.slot.horizon = false := Bool.eq_false_iff.mpr live
      cases available with
      | false => simp [hlive]
      | true =>
        cases hit : d.lookup r.slot with
        | none => simp [hlive]
        | some e =>
          rcases e with ⟨p, t, body⟩
          by_cases held : Retained.lapsed d.floor r.slot t duration = true
          · simp [hlive, project, held]
          · have hheld : Retained.lapsed d.floor r.slot t duration = false := Bool.eq_false_iff.mpr held
            cases body with
            | none => simp [hlive, project, hheld]
            | some b =>
              by_cases same : r = b.fingerprint
              · simp [project, Retained.compareBody, same]
              · have different := separate p t b hit rfl hlive rfl hheld same
                simp [hlive, project, hheld, Retained.compareBody, same, different]

/-- A checkpoint reader can use its own lookup. For the original caller,
even a constant comparison function suffices for this one observation. -/
theorem original (fp : Retained.Request → Core.Digest) (d : Directory A)
    (tx : Retained.Tx A) (duration : Nat) (available caughtUp : Bool)
    (row : Option (Row A))
    (lookup : row = (d.lookup tx.request.slot).map (project fp))
    (hit : d.lookup tx.request.slot =
      some ⟨tx.pos, tx.time, some ⟨tx.request, tx.decision, tx.units⟩⟩) :
    retry d.floor tx.request.slot (fp tx.request) duration available caughtUp row =
      d.observe (.retry tx.request) duration available caughtUp := by
  rw [lookup]
  apply retry_eq
  intro p t b found _ _ _ _ changed
  rw [hit] at found
  cases found
  exact (changed rfl).elim

theorem occupied_no_append (fp : Retained.Request → Core.Digest) (d : Directory A)
    (input : Multi.Record.Input V A) (row : Row A)
    (hit : (d.lookup input.turn.request.slot).map (project fp) = some row) :
    input.append? d.resumeState = none := by
  cases found : d.lookup input.turn.request.slot with
  | none => simp [found] at hit
  | some e => exact d.occupied_no_append input e found

private def covered (pos : Core.Pos) (units : List Core.Digest) : Retained.Event A → Bool
  | .erase u => units.contains u
  | .restore cap last => decide (cap < pos ∧ pos ≤ last)
  | .tx _ | .floor _ => false

/-- Selected suffix only. Once occupied, no later grant can replace this
row. Floor changes are read separately from the installed head. -/
def withdraw (row : Row A) (tail : List (Retained.Event A)) : Row A :=
  { row with body := row.body.bind fun b =>
      if tail.any (covered row.pos b.units) then none else some b }

theorem installed {B : Type} {src : Source B V A} {base out : Material × Directory A}
    {chunks : List (Chunk V A)} {front back : List (Retained.Event A)} {tx : Retained.Tx A}
    (fp : Retained.Request → Core.Digest)
    (replayed : replay src base chunks = some out)
    (splitEvents : events chunks = front ++ .tx tx :: back)
    (fresh : (front.foldl Directory.step base.2).permits (.tx tx)) :
    (DurableOutcome.readStored DurableOutcome.aligned tx.request.slot tx.pos tx.time
      (DurableOutcome.encodeStored tx (fp tx.request) none none)).map
        (fun b => withdraw (opened tx.units b) back) =
      (out.2.lookup tx.request.slot).map (project fp) := by
  rw [DurableOutcome.stored_roundtrip tx (fp tx.request) none none DurableOutcome.aligned rfl rfl,
    ReceiptReplay.installed_row replayed splitEvents fresh]
  have mask : covered (A := A) tx.pos tx.units = masks tx := by
    funext event
    cases event <;> rfl
  change some (Row.mk tx.pos tx.time
    (if back.any (covered tx.pos tx.units) then none else
      some (Body.mk (fp tx.request) tx.decision tx.units))) = _
  rw [mask]
  cases back.any (masks tx) <;> rfl

/-- Identical typed stored bodies, different next answers.
The body cannot supply its own erasure dependencies. -/
theorem units_matter (tx : Retained.Tx A) (u fp : Core.Digest) :
    DurableOutcome.encodeStored { tx with units := [u] } fp none none =
      DurableOutcome.encodeStored { tx with units := [] } fp none none ∧
    let b := DurableOutcome.Body.ofTx tx fp none none
    retry none tx.request.slot fp 0 true true (some (withdraw (opened [u] b) [.erase u])) =
      .unverifiable tx.pos ∧
    retry none tx.request.slot fp 0 true true (some (withdraw (opened [] b) [.erase u])) =
      .original tx.pos tx.decision := by
  refine ⟨rfl, ?_⟩
  simp [retry, withdraw, covered, opened, DurableOutcome.Body.ofTx, Retained.lapsed, Retained.reached]

/-- Even distinct commitments disappear on withdrawal. No collision or
equality of visible decisions is needed for the redacted projection. -/
theorem masked_forgets (fp : Retained.Request → Core.Digest) (r s : Retained.Request)
    (same : r.slot = s.slot) (changed : r.canonical ≠ s.canonical)
    (p : Core.Pos) (t : Core.Time) (a b : Retained.Decision A) (u : Core.Digest) :
    r ≠ s ∧
    (r.slot, withdraw (project fp ⟨p, t, some ⟨r, a, [u]⟩⟩) [.erase u]) =
    (s.slot, withdraw (project fp ⟨p, t, some ⟨s, b, [u]⟩⟩) [.erase u]) := by
  refine ⟨fun h => changed (congrArg Retained.Request.canonical h), ?_⟩
  simp [same, withdraw, covered, project]

end Compact

#print axioms Compact.retry_eq
#print axioms Compact.original
#print axioms Compact.occupied_no_append
#print axioms Compact.installed
#print axioms Compact.units_matter
#print axioms Compact.masked_forgets

end RTDB.System.Multi.RecoveredImage
