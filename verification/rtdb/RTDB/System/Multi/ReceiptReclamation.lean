import RTDB.Log.Contract
import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

/-! # Receipt reclamation at checkpoint boundaries

The point reader can ignore every reached slot. A writer must also
recover the ordered predecessor. The two projections are independent
once a checkpoint can omit the last receipt.
-/

namespace RTDB.System.Multi.RecoveredImage

open RTDB.Core.Resolve

variable {A V C : Type}

/-- Any set of files, projected to the receipt slots they remove. -/
def Directory.discard (d : Directory A) (remove : Retained.Slot → Bool) : Directory A :=
  { d with lookup := fun k => if remove k then none else d.lookup k }

def Directory.sameLive (d e : Directory A) : Prop :=
  ∀ k, d.focus k = e.focus k

variable {d e : Directory A}

theorem Directory.sameLive.after (same : d.sameLive e) (input : Retained.Event A) :
    (d.step input).sameLive (e.step input) := by
  intro k
  rw [← Directory.focus_step, ← Directory.focus_step, same k]

theorem Directory.sameLive.observe (same : d.sameLive e)
    (q : Retained.Query) (n : Nat) (available caught : Bool) :
    d.observe q n available caught = e.observe q n available caught := by
  have answer := d.focus_observe q [] n available caught
  rw [same q.slot, e.focus_observe] at answer
  exact answer.symm

theorem Directory.sameLive.joint (same : d.sameLive e) : d.joint = e.joint := by
  apply (Directory.replace_iff _ _).mpr
  refine ⟨Directory.sameLive, same, ?_⟩
  intro x y h
  refine ⟨?_, fun input _ => h.after input⟩
  rintro ⟨q, n, available, caught⟩
  have floor : x.floor = y.floor := congrArg Prod.fst (h q.slot)
  have row := congrArg Prod.snd (h q.slot)
  have work : x.unconsumed q.slot = y.unconsumed q.slot := by
    cases passed : Retained.reached y.floor q.slot.horizon with
    | true => simp [Directory.unconsumed, floor, passed]
    | false =>
      simp only [Directory.focus, floor, passed, Bool.false_eq_true, ite_false] at row
      simp only [Directory.unconsumed, floor, passed, row]
  simp only [Directory.probe, h.observe q n available caught, work]

/-- A deletion-only replacement has one exact obligation per occupied
slot. Missing rows impose no obligation, including at a future horizon. -/
def Directory.safe (d : Directory A) (remove : Retained.Slot → Bool) : Prop :=
  ∀ k, remove k = true → d.lookup k ≠ none → Retained.reached d.floor k.horizon = true

theorem Directory.safe.live {remove : Retained.Slot → Bool} (ok : d.safe remove) :
    d.sameLive (d.discard remove) := by
  intro k
  cases gone : remove k with
  | false => simp [Directory.focus, Directory.discard, gone]
  | true =>
    by_cases empty : d.lookup k = none
    · simp [Directory.focus, Directory.discard, empty]
    · simp [Directory.focus, Directory.discard, ok k gone empty]

/-- The immediate status read is a witness against every premature
deletion, including for a refusal, a redaction or a lapsed adapter body.
Sufficiency covers all probes and guards on arbitrary continuations. -/
theorem Directory.discard_iff (d : Directory A) (remove : Retained.Slot → Bool) :
    d.joint = (d.discard remove).joint ↔ d.safe remove := by
  refine ⟨?_, fun ok => ok.live.joint⟩
  intro same k gone hit
  have status := congrArg Prod.fst (Option.some.inj
    ((Directory.cuts_iff _ _).mp same [] trivial (.status k) 0))
  cases passed : Retained.reached d.floor k.horizon with
  | true => rfl
  | false =>
    cases found : d.lookup k with
    | none => exact False.elim (hit found)
    | some row =>
      cases body : row.body <;>
        simp [Directory.observe, Retained.observe, Retained.Query.slot,
          annotate, Directory.discard, passed, found, gone, body, Retained.compareBody] at status

/-- The order coordinate comes from the same checkpoint as the directory.
The original admission sample is unnecessary for resuming a turn. -/
def Directory.resumeAt (d : Directory A) (head : Option (Core.Pos × Core.Time)) : Retained.State A :=
  { annotate d (Retained.project []) with lastTx := head }

theorem Directory.resumeAt_rows (d : Directory A) (head) :
    directory (d.resumeAt head) = d := by
  cases d with
  | mk floor lookup =>
    unfold directory
    congr 1
    funext k
    simp only [Directory.resumeAt, annotate]
    cases lookup k with
    | none => rfl
    | some row =>
      obtain ⟨pos, time, body⟩ := row
      cases body <;> rfl

theorem Directory.resumeAt_coherent (d : Directory A) (head) :
    Coherent (d.resumeAt head) := by
  intro k row tx hit body
  simp only [Directory.resumeAt, annotate] at hit
  cases seen : d.lookup k with
  | none => simp [seen] at hit
  | some entry =>
    simp [seen] at hit
    subst row
    cases content : entry.body <;> simp [content] at body
    subst tx
    exact ⟨rfl, rfl⟩

namespace Reclamation

open RTDB.Core.Resolve.Retained

/-- Agreement discards expired rows and ignores the admission sample.
It retains the transaction head independently of every slot. -/
structure Aligned (s t : State A) : Prop where
  left : Coherent s
  right : Coherent t
  order : s.lastTx = t.lastTx
  live : (directory s).sameLive (directory t)

variable {s t u : State A}

theorem Aligned.refl (ok : Coherent s) : Aligned s s :=
  ⟨ok, ok, rfl, fun _ => rfl⟩

theorem Aligned.trans (first : Aligned s t) (next : Aligned t u) : Aligned s u :=
  ⟨first.left, next.right, first.order.trans next.order, fun k => (first.live k).trans (next.live k)⟩

theorem Aligned.floors (h : Aligned s t) (k : Slot) : s.floor = t.floor :=
  congrArg Prod.fst (h.live k)

theorem Aligned.guard (h : Aligned s t) (k : Slot) : admissible s k ↔ admissible t k := by
  have same := congrArg Prod.snd (h.live k)
  cases passed : reached t.floor k.horizon with
  | true => simp [admissible, h.floors k, passed]
  | false =>
    simp only [Directory.focus, directory, h.floors k, passed, Bool.false_eq_true, ite_false] at same
    cases left : s.rows k <;> cases right : t.rows k <;>
      simp [admissible, h.floors k, passed, left, right] at same ⊢

theorem Aligned.after (h : Aligned s t) (e : Event A) : Aligned (step s e) (step t e) := by
  refine ⟨coherent_step h.left e, coherent_step h.right e, ?_, ?_⟩
  · cases e with
    | tx tx =>
      simp only [step, h.guard]
      split
      · rfl
      · exact h.order
    | floor _ | erase _ | restore _ _ => exact h.order
  · rw [← directory_step s h.left, ← directory_step t h.right]
    exact h.live.after e

theorem Aligned.observe (h : Aligned s t) (q : Query) (n : Nat) (available caught : Bool) :
    Retained.observe s q n available caught = Retained.observe t q n available caught := by
  rw [← observe_directory s h.left, ← observe_directory t h.right]
  exact h.live.observe q n available caught

theorem Aligned.judge (h : Aligned s t) (turn : Turn A) :
    Retained.judge s turn = Retained.judge t turn := by
  have ready : turn.ready s = turn.ready t := by unfold Turn.ready; rw [h.order]
  have window : checkWindow s turn = checkWindow t turn := by
    unfold checkWindow
    rw [h.floors turn.request.slot]
  unfold Retained.judge
  rw [ready, h.floors turn.request.slot, h.observe, window]

theorem Aligned.append (h : Aligned s t) (i : Multi.Record.Input V A) :
    i.append? s = i.append? t := by
  unfold Multi.Record.Input.append?
  rw [h.judge]

theorem Aligned.agrees (h : Aligned s t) (p : Multi.Record.Producer V A)
    (item : Multi.Record.Item V A C) :
    Multi.Record.Agrees p s item ↔ Multi.Record.Agrees p t item := by
  cases item with
  | control _ _ => exact Iff.rfl
  | tx tx ops => simp only [Multi.Record.Agrees, h.order, h.judge]

theorem reopen (ok : Coherent s) {remove : Slot → Bool} (safe : (directory s).safe remove) :
    Aligned s (((directory s).discard remove).resumeAt s.lastTx) := by
  refine ⟨ok, Directory.resumeAt_coherent _ _, rfl, ?_⟩
  rw [Directory.resumeAt_rows]
  exact safe.live

theorem Aligned.suffix (h : Aligned s t) (es : List (Event A)) :
    Aligned (es.foldl step s) (es.foldl step t) := by
  induction es generalizing s t with
  | nil => exact h
  | cons e _ ih => exact ih (h.after e)

/-- The planning bound is already a witnessed lower bound. A missing
bound can never license removal. -/
def covered : Option Core.Time → Option Core.Time → Prop
  | none, _ => True
  | some a, some b => a ≤ b
  | some _, none => False

def removal (plan : Option Core.Time) (selected : Slot → Bool) (k : Slot) : Bool :=
  selected k && reached plan k.horizon

theorem licensed (d : Directory A) {plan : Option Core.Time}
    (ordered : covered plan d.floor) (selected : Slot → Bool) :
    d.safe (removal plan selected) := by
  intro k gone _
  have expired := (Bool.and_eq_true _ _).mp gone |>.2
  cases plan <;> cases horizon : k.horizon <;> simp [horizon, reached] at expired
  cases floor : d.floor <;> simp [floor, covered] at ordered
  exact decide_eq_true (Int.le_trans expired ordered)

/-- The same schedule can include interrupted partial passes, a new
writer's checkpoint, and further records. Each physical installation
projects only the surviving rows and the independent order coordinate. -/
inductive Visit (V A C : Type) where
  | record (item : Multi.Record.Item V A C)
  | install (plan : Option Core.Time) (selected : Slot → Bool)

def Visit.logical : Visit V A C → Option (Multi.Record.Item V A C)
  | .record item => some item
  | .install .. => none

def Visit.perform (s : State A) : Visit V A C → State A
  | .record item => item.events.foldl step s
  | .install plan selected => ((directory s).discard (removal plan selected)).resumeAt s.lastTx

def Visit.requirement (p : Multi.Record.Producer V A) (s : State A) : Visit V A C → Prop
  | .record item => Multi.Record.Agrees p s item
  | .install plan _ => covered plan s.floor

/-- Only bound coverage is checked against the uninterrupted prefix.
No equality of replies or admission decisions is required. -/
def timely (s : State A) : List (Visit V A C) → Prop
  | [] => True
  | .record item :: rest => timely (item.events.foldl step s) rest
  | .install plan _ :: rest => covered plan s.floor ∧ timely s rest

def logicalRun (s : State A) (xs : List (Visit V A C)) : State A :=
  ((xs.filterMap Visit.logical).map Multi.Record.Item.events).flatten.foldl step s

/-- Exact producer validity in both directions. A stale planning root
fails the guard if the recovered lower bound fell behind it. The
endpoint result also holds for arbitrary decoded event lists. -/
theorem interleaving (p : Multi.Record.Producer V A) (xs : List (Visit V A C)) (h : Aligned s t) :
    (RTDB.Log.Contract.Replay.guarded (Visit.requirement p) Visit.perform t xs ↔
      timely s xs ∧ Multi.Record.Valid p s (xs.filterMap Visit.logical)) ∧
    (timely s xs → Aligned (logicalRun s xs) (xs.foldl Visit.perform t)) := by
  induction xs generalizing s t with
  | nil => exact ⟨⟨fun _ => ⟨trivial, trivial⟩, fun _ => trivial⟩, fun _ => h⟩
  | cons action rest ih =>
    cases action with
    | record item =>
      obtain ⟨valid, aligned⟩ := ih (h.suffix item.events)
      constructor
      · simp only [RTDB.Log.Contract.Replay.guarded, Visit.requirement, Visit.perform, timely,
          List.filterMap_cons, Visit.logical, Multi.Record.Valid, h.agrees]
        unfold Multi.Record.Valid at valid
        rw [valid]
        exact and_left_comm
      · simpa only [logicalRun, List.filterMap_cons, Visit.logical, List.map_cons, List.flatten_cons,
          List.foldl_append, List.foldl_cons, Visit.perform, timely] using aligned
    | install plan selected =>
      have floor : s.floor = t.floor := h.floors ⟨none, none, none, false, [], none⟩
      by_cases permit : covered plan s.floor
      · have allow : covered plan t.floor := floor ▸ permit
        have next := h.trans (reopen h.right (licensed (directory t) allow selected))
        simpa only [RTDB.Log.Contract.Replay.guarded, Visit.requirement, Visit.perform, timely, ← floor,
          permit, true_and, List.filterMap_cons, Visit.logical, logicalRun, List.foldl_cons] using ih next
      · simp [RTDB.Log.Contract.Replay.guarded, Visit.requirement, timely, ← floor, permit]

section Separation

private def request (deadline : Option Core.Time) : Request :=
  ⟨⟨none, none, none, false, List.replicate 16 1, deadline⟩,
    [7], none, none, none, [], none, none⟩

private def attempt (req : Request) (sample assigned : Core.Time) (grant : Core.Pos)
    (answer : Decision Nat) : Multi.Record.Input Nat Nat :=
  let pred : Predecessor := ⟨0, 0, 0⟩
  ⟨⟨req, pred, some ⟨pred, req.slot, []⟩, [], [], sample, 10, 0, grant, assigned, some answer, []⟩,
    [], grant - 1⟩

private def denied : Tx Nat := ⟨request (some 2), 1, 1, .refused 9, [], 0⟩
private def later := attempt (request none) 2 2 3 (.applied 7)
private def accepted : Tx Nat := ⟨request none, 3, 2, .applied 7, [], 2⟩
private def producer : Multi.Record.Producer Nat Nat :=
  ⟨(0, 0), fun pos => match pos with
    | 1 => some (attempt (request (some 2)) 0 1 1 (.refused 9))
    | 3 => some later
    | _ => none⟩

private def noTx : List (Multi.Record.Item Nat Nat Unit) := [.control 1 .noop, .control 2 (.floor 2)]
private def refused : List (Multi.Record.Item Nat Nat Unit) := [.tx denied [], .control 2 (.floor 2)]
private def image (items : List (Multi.Record.Item Nat Nat Unit)) : State Nat :=
  project (items.map Multi.Record.Item.events).flatten

private def compact (s : State Nat) := (directory s).discard (removal (some 2) (fun _ => true))

private theorem same_checkpoint : compact (image noTx) = compact (image refused) := by
  unfold compact Directory.discard
  congr 1
  funext k
  by_cases same : k = denied.request.slot
  · subst k
    rfl
  · change (if removal (some 2) _ k then none else none) =
      (if removal (some 2) _ k then none else
        (if k = denied.request.slot then some ⟨denied.pos, denied.time, some denied⟩ else none).map keep)
    simp [same]

/-- At the same cursor and floor, the first predecessor has a noop
where the second has a recorded refusal. Reclaiming the bounded receipt
is legal and produces identical directories. A turn claiming the birth
predecessor can then append in exactly one history. -/
theorem order_is_independent :
    Multi.Record.Valid producer (project []) noTx ∧
    Multi.Record.Valid producer (project []) refused ∧
    (image noTx).lastTx = none ∧ (image refused).lastTx = some (1, 1) ∧
    compact (image noTx) = compact (image refused) ∧
    (directory (image noTx)).joint = (directory (image refused)).joint ∧
    later.append? (image noTx) = some accepted ∧
    later.append? (image refused) = none ∧
    ¬ ∃ recover : List Nat → Directory Nat → Option (Tx Nat),
      ∀ xs, Multi.Record.Valid producer (project []) xs → (image xs).floor = some 2 →
        recover (xs.map Multi.Record.Item.version) (compact (image xs)) = later.append? (image xs) := by
  have empty : Multi.Record.Valid producer (project []) noTx := ⟨trivial, trivial, trivial⟩
  have prior : Multi.Record.Valid producer (project []) refused :=
    ⟨⟨rfl, rfl, rfl, rfl⟩, trivial, trivial⟩
  have append : later.append? (image noTx) = some accepted := rfl
  have reject : later.append? (image refused) = none := rfl
  have keep (s : State Nat) (floor : s.floor = some 2) : (directory s).joint = (compact s).joint := by
    apply (Directory.discard_iff _ _).mpr
    apply licensed
    change covered (some 2) s.floor
    rw [floor]
    exact Int.le_refl _
  refine ⟨empty, prior, rfl, rfl, same_checkpoint, ?_, append, reject, ?_⟩
  · exact (keep _ rfl).trans ((congrArg Directory.joint same_checkpoint).trans (keep _ rfl).symm)
  · rintro ⟨recover, works⟩
    have answer := works noTx empty rfl
    have same : noTx.map Multi.Record.Item.version = refused.map Multi.Record.Item.version := rfl
    rw [same, same_checkpoint, works refused prior rfl, append, reject] at answer
    contradiction

end Separation

end Reclamation

open Reclamation

variable {row : Nat → Packet V} {source : Source (Packet V) V A} {xs ys : Chunk V A}

/-- Take the order coordinate from the actual installed image once,
while it is complete. Further checkpoints never need to scan a pruned
directory to recover that coordinate. -/
theorem Surviving.compacted (w : Surviving row source xs ys)
    (schedule : List (Visit V A Command)) :
    let original := Retained.project (events [xs, ys])
    let actual := schedule.foldl Visit.perform w.rows.resumeState
    (RTDB.Log.Contract.Replay.guarded (Visit.requirement source.producer) Visit.perform w.rows.resumeState schedule ↔
      timely original schedule ∧ Multi.Record.Valid source.producer original (schedule.filterMap Visit.logical)) ∧
    (timely original schedule →
      Aligned (Retained.project (events [xs, ys] ++ events [schedule.filterMap Visit.logical])) actual) := by
  intro original actual
  have starts : Aligned original w.rows.resumeState := by
    have installed : w.rows = directory original := w.installed.2
    have head : w.rows.resumeState.lastTx = original.lastTx := by
      rw [installed]
      exact directory_head w.placements.2.2.serialized
    have opened : w.rows.resumeState = w.rows.resumeAt original.lastTx := by
      rw [← head]
      rfl
    rw [opened]
    refine ⟨coherent _, Directory.resumeAt_coherent _ _, rfl, ?_⟩
    rw [Directory.resumeAt_rows, installed]
    exact fun _ => rfl
  obtain ⟨valid, aligned⟩ := interleaving source.producer schedule starts
  refine ⟨valid, fun timelyAt => ?_⟩
  rw [Retained.checkpoint]
  simpa only [original, actual, logicalRun, events, List.flatten_cons, List.flatten_nil, List.append_nil]
    using aligned timelyAt

/-- Count decisions in the actual record stream, including refusals
and empty applications. No simplification of repeated entries by the
receipt fold can hide a second decision. -/
theorem Surviving.compacted_decisions (w : Surviving row source xs ys)
    (schedule : List (Visit V A Command))
    (ran : RTDB.Log.Contract.Replay.guarded (Visit.requirement source.producer) Visit.perform w.rows.resumeState schedule) :
    let records := [xs, ys].flatten ++ schedule.filterMap Visit.logical
    (∀ k, (Retained.decisionsAt k (records.map Multi.Record.Item.events).flatten).length ≤ 1) ∧
    ∀ tx ops, Multi.Record.Item.tx tx ops ∈ records → Multi.Record.writesAt tx.request.slot records = ops := by
  intro records
  have root : Multi.Record.Valid source.producer (Retained.project []) [xs, ys].flatten :=
    (w.suffix.run w.prior).valid
  have all : Multi.Record.Valid source.producer (Retained.project []) records :=
    (Multi.Record.valid_append _ _ _ _).mpr ⟨root, ((w.compacted schedule).1.mp ran).2⟩
  exact ⟨ordered_decisions (serialized_ordered all.serialized), fun _ _ member => all.writes member⟩

/-- The next turn can depend on the head recovered after the final
installation. Its entire verdict, including an unrecorded refusal,
agrees with uninterrupted execution. -/
theorem Surviving.next_turn (w : Surviving row source xs ys)
    (schedule : List (Visit V A Command))
    (ran : RTDB.Log.Contract.Replay.guarded (Visit.requirement source.producer) Visit.perform w.rows.resumeState schedule)
    (build : Option (Core.Pos × Core.Time) → Retained.Turn A) :
    let prior := Retained.project (events [xs, ys] ++ events [schedule.filterMap Visit.logical])
    let restored := schedule.foldl Visit.perform w.rows.resumeState
    restored.lastTx = prior.lastTx ∧
      Retained.judge restored (build restored.lastTx) = Retained.judge prior (build prior.lastTx) ∧
      (directory restored).joint = (directory prior).joint := by
  intro prior restored
  have equal := (w.compacted schedule).2 (((w.compacted schedule).1.mp ran).1)
  refine ⟨equal.order.symm, ?_, equal.live.joint.symm⟩
  have stamp : restored.lastTx = prior.lastTx := equal.order.symm
  rw [stamp]
  exact (equal.judge _).symm

/-- Even without assuming producer validity of the intervening records,
the next retry cannot append to a previously occupied slot. -/
theorem Surviving.no_append_after_compaction (w : Surviving row source xs ys)
    (schedule : List (Visit V A Command))
    (ok : timely (Retained.project (events [xs, ys])) schedule)
    (first : Retained.Tx A) (ordered : Retained.Event.tx first ∈ events [xs, ys])
    (input : Multi.Record.Input V A) (same : input.turn.request.slot = first.request.slot) :
    input.append? (schedule.foldl Visit.perform w.rows.resumeState) = none := by
  rw [← ((w.compacted schedule).2 ok).append]
  obtain ⟨before, after, cut⟩ := List.append_of_mem ordered
  have legal := w.placements.2.2.serialized
  change Retained.Serialized source.producer.orders (Retained.project []) (events [xs, ys]) at legal
  rw [cut] at legal ⊢
  obtain ⟨turn, _, made, _⟩ := Retained.original_turn
    ((Retained.serialized_append _ _ _ _).mp legal).2
  rw [List.append_assoc, Retained.checkpoint, List.cons_append, List.foldl_cons]
  unfold Multi.Record.Input.append?
  split
  · rename_i other append
    exact False.elim (Retained.occupied_retry_cannot_append _ turn input.turn first other
      (after ++ events [schedule.filterMap Visit.logical]) made same append)
  · rfl

#print axioms Directory.discard_iff
#print axioms Reclamation.interleaving
#print axioms Reclamation.order_is_independent
#print axioms Surviving.compacted
#print axioms Surviving.compacted_decisions
#print axioms Surviving.next_turn
#print axioms Surviving.no_append_after_compaction

end RTDB.System.Multi.RecoveredImage
