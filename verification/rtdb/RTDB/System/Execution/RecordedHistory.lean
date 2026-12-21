import RTDB.Core.Resolve
import RTDB.Core.History.Time
import RTDB.Log.Port
import RTDB.Log.RecordedPrefix
import RTDB.Recovery.Cursor

set_option autoImplicit false

namespace RTDB.System.Execution

def overlapMatch {Value : Type} {original : Log.View (Log.StoredSlot Value)}
    (window : Log.Page original) (observed : Log.View (Log.StoredSlot Value))
    (position : Nat) : Option Bool := do
  if window.after < position ∧ position ≤ window.through ∧ observed.floor < position then
    let previous ← window.records[position - window.after - 1]?
    let current ← observed.history[position - 1]?
    pure (previous.digest == current.digest)
  else
    none

/-- Replaying an overlapping page really compares the retained occurrence.
The cursor can also skip with no comparison, so expose the match separately. -/
theorem stored_overlap_skip {Value : Type} {original observed : Log.View (Log.StoredSlot Value)}
    (growth : original.Grows observed) (window : Log.Page original) (replay : Log.Page observed)
    {position : Nat} (lo : window.after < position) (hi : position ≤ window.through)
    (start : replay.after < position) (stop : position ≤ replay.through) (extendsTip : Bool) :
    overlapMatch window observed position = some true ∧
      Recovery.Cursor.decide window.through position extendsTip
        (overlapMatch window observed position) = .skip := by
  have same := Log.Page.overlap growth window replay lo hi start stop
  rw [replay.at_position start stop] at same
  have bound : position ≤ observed.history.length := Nat.le_trans stop replay.available
  have index : position - 1 < observed.history.length := by omega
  have readable := Nat.lt_of_le_of_lt replay.retained start
  have matched : overlapMatch window observed position = some true := by
    simp [overlapMatch, lo, hi, readable, same, List.getElem?_eq_getElem index]
  rw [matched]
  exact ⟨rfl, Recovery.Cursor.decide_skip_preserves_overlap _ _ _ (by omega) hi⟩

/-- A changed digest in the retained overlap causes regression, including on an inert slot. -/
theorem stored_overlap_detects_rewrite {Value : Type} {original : Log.View (Log.StoredSlot Value)}
    (window : Log.Page original) (observed : Log.View (Log.StoredSlot Value))
    {position : Nat} (within : window.after < position ∧ position ≤ window.through)
    (readable : observed.floor < position) {before after : Log.StoredSlot Value}
    (buffered : window.records[position - window.after - 1]? = some before)
    (located : observed.history[position - 1]? = some after) (changed : before.digest ≠ after.digest)
    (extendsTip : Bool) :
    Recovery.Cursor.decide window.through position extendsTip (overlapMatch window observed position) = .regressed := by
  have mismatch : overlapMatch window observed position = some false := by
    simpa [overlapMatch, within.1, within.2, readable, buffered, located] using changed
  rw [mismatch]
  exact Recovery.Cursor.rewrite_detected_window window.through position extendsTip within.2

theorem an_inert_slot_rewrite_is_still_detected :
    let original : Log.View (Log.StoredSlot Unit) := ⟨[⟨Vector.replicate 32 0, none⟩], 0, Nat.zero_le _⟩
    let observed : Log.View (Log.StoredSlot Unit) := ⟨[⟨Vector.replicate 32 1, none⟩], 0, Nat.zero_le _⟩
    let window : Log.Page original := ⟨0, 1, Nat.le_refl _, Nat.zero_le _, by decide_cbv⟩
    (original.history.map Log.StoredSlot.entry) = (observed.history.map Log.StoredSlot.entry) ∧
      Recovery.Cursor.decide 1 1 true (overlapMatch window observed 1) = .regressed := by
  constructor <;> cbv

/-- The same stored slot is returned at local index zero twice across trim.
Only the second page advances a cursor already through the first position. -/
theorem repeated_slot_after_trim (slot : Log.StoredSlot Unit) :
    let first : Log.View (Log.StoredSlot Unit) := ⟨[slot], 0, Nat.zero_le _⟩
    let last : Log.View (Log.StoredSlot Unit) := ⟨[slot, slot], 1, by simp⟩
    let a : Log.Page first := ⟨0, 1, Nat.le_refl _, Nat.zero_le _, Nat.le_refl _⟩
    let b : Log.Page last := ⟨1, 2, Nat.le_refl _, by decide, Nat.le_refl _⟩
    first.Grows last ∧ a.records = b.records ∧ a.after + 1 ≠ b.after + 1 ∧
      Recovery.Cursor.decide 1 (a.after + 1) true (some true) = .skip ∧
      Recovery.Cursor.decide 1 (b.after + 1) true (some true) = .apply := by
  exact ⟨⟨⟨[slot], rfl⟩, Nat.zero_le _⟩, rfl, show 1 ≠ 2 by decide, rfl, rfl⟩

/-- Lift a particular occurrence, not just membership of its value.
Hidden steps before the selected emission stay in its predecessor. -/
theorem project_cut {α β : Type} (f : α → Option β) (xs : List α)
    {front back : List β} {y : β} (split : xs.filterMap f = front ++ y :: back) :
    ∃ pre x post, xs = pre ++ x :: post ∧ f x = some y ∧
      pre.filterMap f = front ∧ post.filterMap f = back := by
  induction xs generalizing front with
  | nil => simp at split
  | cons a rest ih =>
    cases seen : f a with
    | none =>
      simp only [List.filterMap_cons, seen] at split
      obtain ⟨pre, x, post, eq, hit, left, right⟩ := ih split
      exact ⟨a :: pre, x, post, congrArg (List.cons a) eq, hit, by simp [seen, left], right⟩
    | some b =>
      cases front with
      | nil =>
        simp only [List.filterMap_cons, seen, List.nil_append, List.cons.injEq] at split
        exact ⟨[], a, rest, rfl, seen.trans (congrArg some split.1), rfl, split.2⟩
      | cons c cs =>
        simp only [List.filterMap_cons, seen, List.cons_append, List.cons.injEq] at split
        obtain ⟨pre, x, post, eq, hit, left, right⟩ := ih split.2
        exact ⟨a :: pre, x, post, congrArg (List.cons a) eq, hit, by simp [seen, left, split.1], right⟩

/-- Recover the absolute position from a projected split, including silent slots.
Replay needs coverage of that position, regardless of its new local ordinal. -/
theorem projected_overlap {α β : Type} {first last : Log.View α}
    (growth : first.Grows last) (a : Log.Page first) (b : Log.Page last)
    (f : α → Option β) {front back : List β} {y : β}
    (split : a.records.filterMap f = front ++ y :: back) :
    ∃ pre x post, a.records = pre ++ x :: post ∧ f x = some y ∧
      pre.filterMap f = front ∧ post.filterMap f = back ∧
      let p := a.after + pre.length + 1
      a.after < p ∧ p ≤ a.through ∧
        (b.after < p → p ≤ b.through → b.records[p - b.after - 1]? = some x) := by
  obtain ⟨pre, x, post, cut, emitted, left, right⟩ := project_cut f a.records split
  refine ⟨pre, x, post, cut, emitted, left, right, ?_⟩
  intro p
  have size := Log.page_length a
  rw [cut, List.length_append, List.length_cons] at size
  have lo : a.after < p := by dsimp [p]; omega
  have hi : p ≤ a.through := by dsimp [p]; omega
  refine ⟨lo, hi, ?_⟩
  intro start stop
  rw [← Log.Page.overlap growth a b lo hi start stop,
    show p - a.after - 1 = pre.length by dsimp [p]; omega, cut,
    List.getElem?_append_right (Nat.le_refl _), Nat.sub_self] <;> rfl

/-- Choose one finite cut before considering outcomes. Every possible observation
at that cut must refine an allowed answer. No converse, termination or bound on
the number of silent steps follows. At the end include all trailing stutters. -/
theorem project_outcomes {α β O : Type} (f : α → Option β) (xs : List α)
    {front back : List β} (split : xs.filterMap f = front ++ back)
    (possible allowed : List β → O → Prop)
    (refines : ∀ o, possible front o → allowed front o) :
    ∃ pre post, xs = pre ++ post ∧ pre.filterMap f = front ∧ post.filterMap f = back ∧
      ∀ o, possible front o → allowed (pre.filterMap f) o := by
  suffices lifted : ∃ pre post, xs = pre ++ post ∧ pre.filterMap f = front ∧
      post.filterMap f = back by
    obtain ⟨pre, post, eq, left, right⟩ := lifted
    exact ⟨pre, post, eq, left, right, by rw [left]; exact refines⟩
  cases back with
  | nil => exact ⟨xs, [], (List.append_nil _).symm, by simpa using split, rfl⟩
  | cons y ys =>
    obtain ⟨pre, x, post, eq, hit, left, right⟩ := project_cut f xs split
    exact ⟨pre, x :: post, eq, left, by simp [hit, right]⟩

/-- A hidden step and two equal emissions defeat index reuse and first-match lookup. -/
theorem repeated_emission_cut :
    ∃ pre x post, [none, some 1, some 1] = pre ++ x :: post ∧ x = some (1 : Nat) ∧
      pre.filterMap id = [1] ∧ post.filterMap id = [] :=
  project_cut id [none, some 1, some 1] (front := [1]) (back := []) (y := 1) rfl

section RecordedTime

open Core.History.Time

private theorem completed_times_increase {lead : Option Nat} {previous last : Option Int}
    {requests : List TimeReq} {times : List Int} (completed : Completed lead previous requests times last) :
    times.Pairwise (· < ·) := by
  cases completed with
  | none _ => simp
  | @next old rest times tail chosen outcome req selected following =>
    have traced := completed_prefix_can_seed_replay following []
    simp only [List.append_nil, trace] at traced
    rw [← traced]
    exact trace_strict lead chosen rest

/-- Recorded time order follows the native assignments for the effective batches. -/
theorem recorded_batches_increase {Value : Type} (slots : List (Log.StoredSlot Value))
    {lead : Option Nat} {requests : List TimeReq} {last : Option Int}
    (completed : Completed lead none requests ((Log.recordedBatches slots).map Core.Batch.t_c) last) :
    Log.OrderedTime slots := by
  exact List.pairwise_map.mp (completed_times_increase completed)

end RecordedTime

end RTDB.System.Execution

namespace RTDB.System.Execution.Concurrent

open RTDB.Core.Resolve.Retained

/-- One line, in actual occurrence order. IDs distinguish attempts, including retries of one slot.
    An order point is the recorded effect, the confirmed read/validation cut, or a definitive
    local refusal (the last two have no effect). Interruption leaves the underlying call pending.
    Control events can also occur outside calls. -/
inductive Action (A : Type) where
  | invoke (attempt : Nat)
  | order (attempt : Nat) (effect : Option (Event A))
  | release (attempt : Nat)
  | receive (attempt : Nat)
  | erase (unit : Core.Digest)
  | restore (after through : Core.Pos)
  | floor (effective : Core.Time)
  deriving DecidableEq

variable {A : Type}

def Action.effect : Action A → Option (Event A)
  | .order _ effect => effect
  | .erase u => some (.erase u)
  | .restore lo hi => some (.restore lo hi)
  | .floor t => some (.floor t)
  | .invoke _ | .release _ | .receive _ => none

def Action.attempt : Action A → Option Nat
  | .order i _ => some i
  | _ => none

def events (xs : List (Action A)) := xs.filterMap Action.effect
def serial (xs : List (Action A)) := xs.filterMap Action.attempt

theorem events_append (xs ys : List (Action A)) : events (xs ++ ys) = events xs ++ events ys := by
  simp only [events, List.filterMap_append]

theorem serial_append (xs ys : List (Action A)) : serial (xs ++ ys) = serial xs ++ serial ys := by
  simp only [serial, List.filterMap_append]

inductive Phase where
  | invoked | ordered | released | received
  deriving DecidableEq

open Phase

def Action.phase (i : Nat) : Action A → Option Phase
  | .invoke j => if i = j then some invoked else none
  | .order j _ => if i = j then some ordered else none
  | .release j => if i = j then some released else none
  | .receive j => if i = j then some received else none
  | .erase _ | .restore .. | .floor _ => none

/-- Local evidence only. No relation between different attempts is stipulated. -/
def Valid (xs : List (Action A)) : Prop :=
  ∀ i, xs.filterMap (Action.phase i) <+: [invoked, ordered, released, received]

private theorem order_mem (xs : List (Action A)) (i : Nat) :
    i ∈ serial xs ↔ ordered ∈ xs.filterMap (Action.phase i) := by
  simp only [serial, List.mem_filterMap]
  apply exists_congr
  intro x
  cases x with
  | invoke j | release j | receive j | order j _ =>
    by_cases same : i = j
    · subst j
      simp [Action.attempt, Action.phase]
    · simp [Action.attempt, Action.phase, same, Ne.symm same]
  | _ => simp [Action.attempt, Action.phase]

private def rank : Phase → Nat
  | invoked => 0
  | ordered => 1
  | released => 2
  | received => 3

private theorem increasing :
    [invoked, ordered, released, received].Pairwise (fun p q => rank p < rank q) := by
  simp [List.pairwise_cons, rank]

/-- At every cut, phases earlier than one already seen must be on the near side. -/
private theorem earlier {xs ys : List (Action A)} (valid : Valid (xs ++ ys)) {i : Nat}
    {p q : Phase} (seen : q ∈ xs.filterMap (Action.phase i)) (lt : rank p < rank q) :
    p ∈ xs.filterMap (Action.phase i) := by
  obtain ⟨tail, h⟩ := valid i
  rw [List.filterMap_append, List.append_assoc] at h
  have member : p ∈ [invoked, ordered, released, received] := by cases p <;> simp
  have inc := increasing
  rw [← h] at member inc
  rcases List.mem_append.mp member with left | right
  · exact left
  · exact False.elim (Nat.lt_irrefl _ (Nat.lt_trans lt ((List.pairwise_append.mp inc).2.2 q seen p right)))

theorem received_order {xs ys : List (Action A)} (valid : Valid (xs ++ ys)) {i : Nat}
    (done : Action.receive i ∈ xs) : i ∈ serial xs := by
  apply (order_mem xs i).2
  exact earlier valid (q := received)
    (List.mem_filterMap.mpr ⟨.receive i, done, by simp [Action.phase]⟩) (by decide)

theorem order_invoked {xs ys : List (Action A)} (valid : Valid (xs ++ ys)) {i : Nat}
    (point : i ∈ serial xs) : Action.invoke i ∈ xs := by
  have seen := earlier valid (p := invoked) ((order_mem xs i).1 point) (by decide)
  obtain ⟨x, mem, phase⟩ := List.mem_filterMap.mp seen
  have eq : x = .invoke i := by
    cases x with
    | invoke j | release j | receive j | order j _ =>
      by_cases same : i = j
      · subst j
        simp [Action.phase] at phase ⊢
      · simp [Action.phase, same] at phase
    | _ => simp [Action.phase] at phase
  exact eq ▸ mem

private theorem phases_increase {xs : List (Action A)} (valid : Valid xs) (i : Nat) :
    (xs.filterMap (Action.phase i)).Pairwise (fun p q => rank p < rank q) := by
  obtain ⟨tail, h⟩ := valid i
  have inc := increasing
  rw [← h] at inc
  exact (List.pairwise_append.mp inc).1

theorem real_time {xs ys : List (Action A)} {a b : Nat} (valid : Valid (xs ++ ys))
    (done : Action.receive a ∈ xs) (start : Action.invoke b ∈ ys)
    (point : b ∈ serial (xs ++ ys)) : a ∈ serial xs ∧ b ∈ serial ys := by
  refine ⟨received_order valid done, ?_⟩
  rw [serial_append] at point
  rcases List.mem_append.mp point with before | after
  · have inc := phases_increase valid b
    rw [List.filterMap_append] at inc
    have impossible := (List.pairwise_append.mp inc).2.2 ordered ((order_mem xs b).1 before)
      invoked (List.mem_filterMap.mpr ⟨.invoke b, start, by simp [Action.phase]⟩)
    exact False.elim (Nat.not_lt_zero _ impossible)
  · exact after

theorem Valid.prefix {pre rest : List (Action A)} (valid : Valid (pre ++ rest)) :
    Valid pre := by
  intro i
  obtain ⟨tail, h⟩ := valid i
  rw [List.filterMap_append, List.append_assoc] at h
  exact ⟨_, h⟩

/-- The order point supplies its own invocation and rules out any earlier
    order for that attempt. The read need never deliver a response. -/
theorem read_boundary {pre later : List (Action A)} {reader : Nat}
    (valid : Valid (pre ++ Action.order reader none :: later)) :
    Action.invoke reader ∈ pre ∧ reader ∉ serial pre ∧
    ∀ before rest writer, pre = before ++ rest → Action.receive writer ∈ before →
      Action.invoke reader ∈ rest → writer ∈ serial before ∧ reader ∉ serial before := by
  have point : reader ∈ serial (pre ++ [Action.order reader none]) := by
    rw [serial_append]
    exact List.mem_append_right _ (List.mem_cons_self ..)
  have started := order_invoked (ys := later) (by simpa using valid) point
  have absent : reader ∉ serial pre := by
    intro seen
    have inc := phases_increase valid reader
    rw [List.filterMap_append] at inc
    exact Nat.lt_irrefl _ ((List.pairwise_append.mp inc).2.2 ordered
      ((order_mem pre reader).mp seen) ordered
      (List.mem_filterMap.mpr ⟨.order reader none, List.mem_cons_self .., by simp [Action.phase]⟩))
  refine ⟨by simpa using started, absent, ?_⟩
  rintro before rest writer rfl done start
  have split : Valid (before ++ (rest ++ Action.order reader none :: later)) := by
    simpa only [List.append_assoc] using valid
  have placed : reader ∈ serial (before ++ (rest ++ Action.order reader none :: later)) := by
    rw [serial_append, serial_append]
    exact List.mem_append_right _ (List.mem_append_right _ (List.mem_cons_self ..))
  have edge := real_time split done (List.mem_append_left _ start) placed
  rw [serial_append] at absent
  exact ⟨edge.1, fun h => absent (List.mem_append_left _ h)⟩

/-- A current read at this split must include the particular completed effect,
    even if later events have redacted its receipt. A historical read may name less. -/
theorem current_after_receipt {pre post : List (Action A)} {a b : Nat} {tx : Tx A}
    (valid : Valid (pre ++ Action.order b none :: post))
    (done : Action.receive a ∈ pre)
    (placed : Action.order a (some (.tx tx)) ∈ pre ++ Action.order b none :: post) :
    Event.tx tx ∈ events pre := by
  rcases List.mem_append.mp placed with before | after
  · exact List.mem_filterMap.mpr ⟨_, before, rfl⟩
  · have inc := phases_increase valid a
    rw [List.filterMap_append] at inc
    have impossible := (List.pairwise_append.mp inc).2.2 received
      (List.mem_filterMap.mpr ⟨.receive a, done, by simp [Action.phase]⟩) ordered
      (List.mem_filterMap.mpr ⟨_, after, by simp [Action.phase]⟩)
    exact False.elim ((by decide : ¬ rank received < rank ordered) impossible)

theorem unique_attempts {xs : List (Action A)} (valid : Valid xs) : (serial xs).Nodup := by
  suffices ∀ ys : List (Action A), (∀ i, (ys.filterMap (Action.phase i)).Pairwise
      (fun p q => rank p < rank q)) → (serial ys).Nodup from this xs (phases_increase valid)
  intro ys
  induction ys with
  | nil => simp [serial]
  | cons x ys ih =>
    intro inc
    have tail := ih (fun i => by
      have h := inc i
      cases e : Action.phase i x <;> simp [e, List.pairwise_cons] at h <;>
        first | exact h | exact h.2)
    cases x with
    | order i effect =>
      have h := inc i
      simp only [List.filterMap_cons, Action.phase, ite_true, List.pairwise_cons] at h
      change (i :: serial ys).Nodup
      exact List.nodup_cons.mpr ⟨fun mem =>
        Nat.lt_irrefl _ (h.1 ordered ((order_mem ys i).1 mem)), tail⟩
    | _ => exact tail

/-- No control action can smuggle an original transaction past the invocation boundary. -/
theorem transaction_invoked {xs : List (Action A)} {tx : Tx A} (valid : Valid xs)
    (recorded : Event.tx tx ∈ events xs) :
    ∃ i, Action.invoke i ∈ xs ∧ Action.order i (some (.tx tx)) ∈ xs ∧ i ∈ serial xs := by
  obtain ⟨x, mem, effect⟩ := List.mem_filterMap.mp recorded
  cases x with
  | order i e =>
    change e = some (.tx tx) at effect
    subst e
    have point : i ∈ serial xs := List.mem_filterMap.mpr ⟨_, mem, rfl⟩
    exact ⟨i, order_invoked (ys := []) (by simpa using valid) point, mem, point⟩
  | _ => simp [Action.effect] at effect

/-- The order projection and the recovered transaction projection use the same split.
    For a recovered image, rewrite the event projection and use Run.valid.serialized. -/
theorem serial_history {orders : Orders A} {root : State A} {xs : List (Action A)}
    (valid : Valid xs) (run : Serialized orders root (events xs)) :
    (serial xs).Nodup ∧ (∀ a, Action.receive a ∈ xs → a ∈ serial xs) ∧
    (∀ pre post a b, xs = pre ++ post → Action.receive a ∈ pre → Action.invoke b ∈ post →
      b ∈ serial xs → a ∈ serial pre ∧ b ∈ serial post) ∧
    ∀ pre post a tx, xs = pre ++ Action.order a (some (.tx tx)) :: post →
      ∃ t, orders tx.pos = some t ∧ judge ((events pre).foldl step root) t = .append tx ∧
        freshAt ((events pre).foldl step root) tx.request.slot tx.admittedAt t.window := by
  refine ⟨unique_attempts valid, fun _ done => received_order (ys := []) (by simpa using valid) done,
    ?_, ?_⟩
  · rintro pre post a b rfl
    exact real_time valid
  · rintro pre post a tx rfl
    rw [events_append] at run
    exact original_turn (es := events post) ((serialized_append _ _ _ _).mp run).2

/-- A named historical read orders now and consults a prefix selected then.
    The gap can contain calls completed before the read was invoked.
    The index below counts projected events, never physical log positions.
    Snapshot authorization, retention and decoding are separate obligations. -/
theorem historical_read {E S : Type} (root : State A) (m : Core.Machine S (Tx A × E))
    (writes : A → List E) (named gap later : List (Action A)) (i : Nat) :
    let trace := named ++ gap ++ Action.order i none :: later
    serial trace = serial named ++ serial gap ++ i :: serial later ∧
    (ownerMachine root m writes).run ((events trace).take (events named).length) =
      ((events named).foldl step root, m.run (replayMutations writes (events named))) := by
  dsimp only
  constructor
  · rw [serial_append, serial_append] <;> rfl
  · rw [events_append, events_append, List.append_assoc, List.take_left' rfl]
    exact owner_run root m writes (events named)

/-- The retained order already fixes the answer before the reply.
    Attempt 2 has not reached an order point. Attempt 1 can be a retry or a local refusal. -/
theorem delayed_reply (tx : Tx A) :
    let xs : List (Action A) := [.invoke 0, .order 0 (some (.tx tx)), .release 0, .invoke 2,
      .invoke 1, .order 1 none, .release 1, .receive 1]
    Valid xs ∧ Valid (xs ++ [.receive 0]) ∧ serial xs = [0, 1] ∧
      serial (xs ++ [.receive 0]) = [0, 1] ∧ events xs = [.tx tx] ∧
      events (xs ++ [.receive 0]) = [.tx tx] := by
  refine ⟨?_, ?_, rfl, rfl, rfl, rfl⟩
  · intro i
    by_cases a : i = 0
    · subst i
      exact ⟨[received], rfl⟩
    by_cases b : i = 1
    · subst i
      exact ⟨[], rfl⟩
    by_cases c : i = 2
    · subst i
      exact ⟨[ordered, released, received], rfl⟩
    simp [Action.phase, a, b, c]
  · intro i
    by_cases a : i = 0
    · subst i
      exact ⟨[], rfl⟩
    by_cases b : i = 1
    · subst i
      exact ⟨[], rfl⟩
    by_cases c : i = 2
    · subst i
      exact ⟨[ordered, released, received], rfl⟩
    simp [Action.phase, a, b, c]

/-- Two interruptions of the same attempt, with identical caller endpoints.
    Only the second has consumed the slot. This is a lifecycle example,
    independent of whether the producer admits this transaction. -/
theorem silent_cuts (tx : Tx A) :
    let pending : List (Action A) := [.invoke 0]
    let lost := pending ++ [.order 0 (some (.tx tx)), .release 0]
    Valid pending ∧ Valid lost ∧ Action.receive 0 ∉ pending ∧ Action.receive 0 ∉ lost ∧
      serial pending = [] ∧ serial lost = [0] ∧ events pending = [] ∧ events lost = [.tx tx] ∧
      admissible (project (events pending)) tx.request.slot ∧
      ∀ suffix : List (Event A), ¬ admissible (suffix.foldl step (project (events lost))) tx.request.slot := by
  dsimp only
  have fresh : admissible (project (A := A) []) tx.request.slot := ⟨rfl, rfl⟩
  refine ⟨?_, ?_, by simp, by simp, rfl, rfl, rfl, rfl, fresh,
    fun suffix => not_fresh_again (project []) tx suffix fresh⟩
  · intro i
    by_cases h : i = 0
    · subst i
      exact ⟨[ordered, released, received], rfl⟩
    simp [Action.phase, h]
  · intro i
    by_cases h : i = 0
    · subst i
      exact ⟨[received], rfl⟩
    simp [Action.phase, h]

/-- Same invocations and deliveries, opposite order at the owner.
    A forward simulation can emit at the recorded point. With just endpoints it
    must keep both possibilities. A backward simulation can use the returned
    floor to select the matching predecessor, even when both final folds agree. -/
theorem overlapping_orders :
    let start : List (Action Unit) := [.invoke 0, .invoke 1]
    let finish : List (Action Unit) := [.release 1, .receive 1, .release 0, .receive 0]
    let left := start ++ [.order 0 (some (.floor 7)), .order 1 none] ++ finish
    let right := start ++ [.order 1 none, .order 0 (some (.floor 7))] ++ finish
    Valid left ∧ Valid right ∧ serial left = [0, 1] ∧ serial right = [1, 0] ∧
      events left = events right ∧
      (project (events (start ++ [.order 0 (some (.floor 7))]))).floor = some 7 ∧
      (project (events start)).floor = none := by
  refine ⟨?_, ?_, rfl, rfl, rfl, rfl, rfl⟩ <;> intro i <;>
    by_cases a : i = 0
  all_goals
    first
    | subst i; exact ⟨[], rfl⟩
    | by_cases b : i = 1
      · subst i
        exact ⟨[], rfl⟩
      · simp [Action.phase, a, b]

theorem historical_after_completion :
    let done : List (Action Unit) := [.invoke 0, .order 0 (some (.floor 7)), .release 0, .receive 0]
    let xs := done ++ [.invoke 1, .order 1 none, .release 1, .receive 1]
    Valid xs ∧ serial xs = [0, 1] ∧ (project (events done)).floor = some 7 ∧
      (project ((events xs).take 0)).floor = none := by
  refine ⟨?_, rfl, rfl, rfl⟩
  intro i
  by_cases a : i = 0
  · subst i
    exact ⟨[], rfl⟩
  by_cases b : i = 1
  · subst i
    exact ⟨[], rfl⟩
  simp [Action.phase, a, b]

theorem receipt_without_order :
    ¬ Valid (A := Unit) [.invoke 0, .release 0, .receive 0] := by
  intro valid
  have point := received_order (xs := ([.invoke 0, .release 0, .receive 0] : List (Action Unit)))
    (ys := []) (i := 0) (by simpa using valid) (by simp)
  simp [serial, Action.attempt] at point

end RTDB.System.Execution.Concurrent
