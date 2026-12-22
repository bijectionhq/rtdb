import RTDB.System.Multi.PacketReceipt

set_option autoImplicit false

namespace RTDB.System.Multi.OrderedOutcome

open RTDB.Core.Resolve
open DurableOutcome RecoveredImage.ReceiptReplay

noncomputable section

variable {V A : Type}

/-- Writer projection only. The comparison input is the ordered request.
A retry, join or unrecorded refusal contributes no new section. -/
def «section» (fp : Retained.Request → Core.Digest) (prior : Retained.State A)
    (i : Record.Input V A) : Option (RecordFields A) :=
  (i.append? prior).map fun tx => encodeRecord tx (fp i.turn.request) none

theorem judged {prior : Retained.State A} {i : Record.Input V A} {tx : Retained.Tx A}
    (made : i.append? prior = some tx) : Retained.judge prior i.turn = .append tx := by
  unfold Record.Input.append? at made
  cases h : Retained.judge prior i.turn <;> rw [h] at made <;> cases made
  rfl

theorem sent (fp : Retained.Request → Core.Digest) (prior : Retained.State A)
    (i : Record.Input V A) (tx : Retained.Tx A) (made : Retained.judge prior i.turn = .append tx) :
    «section» fp prior i = some (encodeRecord tx (fp tx.request) none) := by
  obtain ⟨_, _, request, _⟩ := Retained.judge_append _ _ _ made
  simp [«section», Record.Input.append?, made, request]

private theorem sample_le {s : Retained.State A} {t : Retained.Turn A} {tx : Retained.Tx A}
    (made : Retained.judge s t = .append tx) : tx.admittedAt ≤ tx.time := by
  obtain ⟨ready, _, _, _, assigned, _, _, sample, _⟩ := Retained.judge_append _ _ _ made
  obtain ⟨r, reads, _⟩ := Retained.ordered_read _ _ _ made
  simp only [Retained.Turn.ready, reads, Bool.and_eq_true, decide_eq_true_eq, and_assoc] at ready
  rw [← sample, ← assigned]
  exact ready.2.2.2.2.1

theorem opened (fp : Retained.Request → Core.Digest) (prior : Retained.State A)
    (i : Record.Input V A) (tx : Retained.Tx A) (made : Retained.judge prior i.turn = .append tx)
    (scope : directSlot tx.request.slot = true) :
    checkedOwner fp («section» fp prior i) = some tx := by
  rw [sent fp prior i tx made]
  exact checked_sent fp tx (sample_le made) scope

/-- Two projections of one opened member. The key map interprets the
symbolic RetryKey at this lineage. It need not be invertible.
Custody of this pair and faithful lowering of the effects are external. -/
def read (fp : Retained.Request → Core.Digest) (key : Retained.Slot → Core.RetryKey)
    (basis : StreamBasis) (f : Core.Framed V) (owner : Option (RecordFields A)) :
    Option (Retained.Tx A × List (Core.Op V)) := do
  let tx ← checkedOwner fp owner
  let .batch b := f.stored.entry | none
  if basis.version f.pos = some tx.pos ∧ b.t = tx.time ∧ b.key = some (key tx.request.slot) ∧
      Record.application tx.decision b.ops then some (tx, b.ops)
  else none

/-- A direct owner opens exactly the transaction issued by the turn.
This also rules out a usable owner for a retry, join or unrecorded refusal. -/
theorem opened_iff (fp : Retained.Request → Core.Digest) (prior : Retained.State A)
    (i : Record.Input V A) (tx : Retained.Tx A) :
    checkedOwner fp («section» fp prior i) = some tx ↔
      Retained.judge prior i.turn = .append tx ∧ directSlot tx.request.slot = true := by
  constructor
  · intro hit
    cases h : i.append? prior with
    | none =>
      rw [«section», h] at hit
      cases hit
    | some x =>
      have made := judged h
      rw [sent fp prior i x made] at hit
      simp only [checkedOwner, Option.bind_eq_bind, Option.bind_some,
        aligned_record x (fp x.request) (sample_le made)] at hit
      split at hit
      · rename_i ok
        obtain rfl := Option.some.inj hit
        exact ⟨made, ok.2⟩
      · cases hit
  · rintro ⟨made, direct⟩
    exact opened fp prior i tx made direct

/-- The reader observes the operations carried by this frame. Equality
with the selected write vector is a separate obligation of the producer. -/
theorem read_iff (fp : Retained.Request → Core.Digest) (key : Retained.Slot → Core.RetryKey)
    (basis : StreamBasis) (f : Core.Framed V) (prior : Retained.State A)
    (i : Record.Input V A) (tx : Retained.Tx A) (ops : List (Core.Op V)) :
    read fp key basis f («section» fp prior i) = some (tx, ops) ↔
      Retained.judge prior i.turn = .append tx ∧ directSlot tx.request.slot = true ∧
      basis.version f.pos = some tx.pos ∧ Record.application tx.decision ops = true ∧
      ∃ b, f.stored.entry = .batch b ∧ b.t = tx.time ∧
        b.key = some (key tx.request.slot) ∧ b.ops = ops := by
  constructor
  · intro hit
    unfold read at hit
    obtain ⟨x, owner, result⟩ := Option.bind_eq_some_iff.mp hit
    obtain ⟨made, direct⟩ := (opened_iff fp prior i x).mp owner
    cases entry : f.stored.entry <;> simp only [entry] at result <;> try cases result
    rename_i b
    split at result
    · rename_i ok
      obtain ⟨rfl, rfl⟩ := Prod.mk.inj (Option.some.inj result)
      exact ⟨made, direct, ok.1, ok.2.2.2, b, rfl, ok.2.1, ok.2.2.1, rfl⟩
    · cases result
  · rintro ⟨made, direct, version, arm, b, entry, time, identity, effects⟩
    simp [read, opened fp prior i tx made direct, entry, version, time, identity, effects, arm]

theorem read_sent (fp : Retained.Request → Core.Digest) (key : Retained.Slot → Core.RetryKey)
    (basis : StreamBasis) (f : Core.Framed V) (prior : Retained.State A)
    (i : Record.Input V A) (tx : Retained.Tx A) (made : Retained.judge prior i.turn = .append tx)
    (scope : directSlot tx.request.slot = true) (version : basis.version f.pos = some tx.pos)
    {b : Core.Batch V} (batch : f.stored.entry = .batch b) (time : b.t = tx.time)
    (identity : b.key = some (key tx.request.slot)) (effects : b.ops = i.selected)
    (arm : Record.application tx.decision i.selected = true) :
    read fp key basis f («section» fp prior i) = some (tx, i.selected) :=
  (read_iff fp key basis f prior i tx i.selected).mpr
    ⟨made, scope, version, arm, b, batch, time, identity, effects⟩

open RecoveredImage

/-- The restored directory used for ordering is also the starting point
of receipt replay. No separate vacancy check is assumed. The suffix may
mask the answer while retaining the stamp. The operations are returned
for the material fold, whose success is a separate obligation. -/
theorem installed (fp : Retained.Request → Core.Digest) (key : Retained.Slot → Core.RetryKey)
    (basis : StreamBasis) (f : Core.Framed V) (d : Directory A)
    (i : Record.Input V A) (tx : Retained.Tx A) (made : i.append? d.resumeState = some tx)
    (scope : directSlot tx.request.slot = true) (version : basis.version f.pos = some tx.pos)
    {b : Core.Batch V} (batch : f.stored.entry = .batch b) (time : b.t = tx.time)
    (identity : b.key = some (key tx.request.slot)) (effects : b.ops = i.selected)
    (arm : Record.application tx.decision i.selected = true)
    (suffix : List (Retained.Event A)) :
    d.permits (.tx tx) ∧
    (read fp key basis f («section» fp d.resumeState i)).map (fun pair =>
      ((suffix.foldl Directory.step (d.step (.tx pair.1))).lookup pair.1.request.slot, pair.2)) =
        some (some ⟨tx.pos, tx.time, if suffix.any (masks tx) then none else
          some ⟨tx.request, tx.decision, tx.units⟩⟩, i.selected) := by
  have ordered := judged made
  obtain ⟨_, _, _, _, _, _, _, _, fresh⟩ := Retained.judge_append _ _ _ ordered
  have permit : d.permits (.tx tx) := fresh.1
  refine ⟨permit, ?_⟩
  rw [read_sent fp key basis f d.resumeState i tx ordered scope version batch time identity effects arm]
  exact congrArg (fun row => some (row, i.selected)) (grant_row permit suffix)

/-- At the actual split of a serialized run, recover both the ordered
arm and the original answer. There is no supplied section, stored row,
fingerprint equality, sample inequality or independent read-round witness.
The physical slot counts controls. The deciding read uses the last transaction. -/
theorem guarded (c : Retained.RetryCodec) (key : Retained.Slot → Core.RetryKey)
    {C : Type} {p : Record.Producer V A} {s : Retained.State A}
    {xs ys : List (Record.Item V A C)} {tx : Retained.Tx A} {ops : List (Core.Op V)}
    {basis : StreamBasis} {f : Core.Framed V} {b : Core.Batch V}
    (valid : Record.Valid p s (xs ++ .tx tx ops :: ys))
    (scope : directSlot tx.request.slot = true) (version : basis.version f.pos = some tx.pos)
    (batch : f.stored.entry = .batch b) (time : b.t = tx.time)
    (identity : b.key = some (key tx.request.slot)) (effects : b.ops = ops)
    (arm : Record.application tx.decision ops = true) :
    let prior := (xs.map Record.Item.events).flatten.foldl Retained.step s
    let fp := Retained.submitFingerprint c
    ∃ i r w, p.input tx.pos = some i ∧ i.turn.reads = some r ∧
      (r.cut.pos, r.cut.time) = prior.lastTx.getD p.birth ∧ r.slot = tx.request.slot ∧
      (∀ k ∈ i.turn.required, k ∈ r.dependencies) ∧ i.globalThrough + 1 = tx.pos ∧
      i.turn.result = some tx.decision ∧ i.turn.units = tx.units ∧
      i.turn.sample = tx.admittedAt ∧ i.turn.assigned = tx.time ∧
      «section» fp prior i = some w ∧
      DurableOutcome.decodeRecord aligned w = some (tx, fp i.turn.request, none) ∧
      read fp key basis f (some w) = some (tx, i.selected) ∧
      Record.writesAt r.slot (xs ++ .tx tx ops :: ys) = i.selected ∧
      (recover aligned r.slot tx.pos tx.time w).map (fun body => body.retry (fp i.turn.request)) =
        some (.original tx.pos tx.decision) := by
  intro prior fp
  obtain ⟨i, issued, previous, through, made, sample, _, selected, writes⟩ := Record.original valid
  obtain ⟨r, reads, cut, slot, complete, _⟩ := Retained.ordered_read _ _ _ made
  obtain ⟨_, _, request, _, assigned, result, units, _⟩ := Retained.judge_append _ _ _ made
  have ordered := sample_le made
  have member := read_sent fp key basis f prior i tx made scope version batch time identity
    (effects.trans selected.symm) (by rw [selected]; exact arm)
  rw [sent fp prior i tx made] at member
  refine ⟨i, r, encodeRecord tx (fp tx.request) none, issued, reads, ?_, slot, complete, through,
    result, units, sample, assigned, sent fp prior i tx made, ?_, member, ?_, ?_⟩
  · rw [cut]
    exact previous
  · rw [request]
    exact aligned_record tx _ ordered
  · rw [slot]
    exact writes
  · rw [slot, request]
    exact exact_retry tx _ ordered

/-- Even a redacted or expired same-slot retry cannot emit another owner. -/
theorem no_second_section (fp : Retained.Request → Core.Digest) (prior : Retained.State A)
    (first retry : Record.Input V A) (tx : Retained.Tx A) (suffix : List (Retained.Event A))
    (made : Retained.judge prior first.turn = .append tx)
    (same : retry.turn.request.slot = tx.request.slot) :
    «section» fp (suffix.foldl Retained.step (Retained.step prior (.tx tx))) retry = none := by
  unfold «section»
  cases h : retry.append? (suffix.foldl Retained.step (Retained.step prior (.tx tx))) with
  | none => rfl
  | some other =>
    exact False.elim (Retained.occupied_retry_cannot_append prior first.turn retry.turn tx other
      suffix made same (judged h))

open Record.ExampleA

/-- Consume the first ordered turn of the maintained packet example.
The key substitution fails even though both batches are keyed.
The effects substitution passes this projection and changes the result.
Neither substitution is asserted to be an authenticated history. -/
theorem first_member (fp : Retained.Request → Core.Digest) :
    let owner := (firstInput (.notBefore 90)).bind («section» fp (Retained.project []))
    let inspect := fun (f : Core.Framed Nat) => read fp (fun _ => ⟨"55", "2"⟩) HistoryA.basis f owner
    owner = (FirstPacket.sent fp 2).2 ∧
    inspect (batch 2 100 "2" [effect 10]) = some (issued 2 42 100 90, [effect 10]) ∧
    inspect (batch 2 100 "3" [effect 10]) = none ∧
    inspect (batch 3 100 "2" [effect 10]) = none ∧
    inspect (batch 2 100 "2" [effect 11]) = some (issued 2 42 100 90, [effect 11]) ∧
    [effect 10] ≠ [effect 11] := by
  intro owner inspect
  have hit : checkedOwner fp owner = some (issued 2 42 100 90) :=
    checked_sent fp (issued 2 42 100 90) (by decide) rfl
  refine ⟨rfl, ?_, ?_, ?_, ?_, by decide⟩
  all_goals unfold inspect read; rw [hit] <;> rfl

end
end RTDB.System.Multi.OrderedOutcome
