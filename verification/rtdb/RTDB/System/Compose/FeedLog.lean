import RTDB.System.Compose.CatalogHistory
import RTDB.Read.FeedPage

set_option autoImplicit false

/-!
# RTDB.Read.FeedLog

See spec/read.allium.

What a feed page of one row table says of the log. `written` is the concatenation over the batches of their puts and deletes
of the table, each with the version of its batch. A page is `Changes.changes` over it
(`a_page_is_the_changes_of_the_log`), so the list `cs` of `FeedPage.a_served_page_is_changes` is the log and no choice.

* `kept_from_floor`: from the floor on, the rows of the files are the events of the history, each one. A read needs only the
  newest version at an instant, and `Holds` allows a merge to leave the others out. It does so only below the floor.
* `events_rise`: the events of the batches, joined in log order, are in the order of the page.
* `a_page_is_the_writes`: a page gives the writes of its window, each once, in log order. A batch that writes one row twice
  over the same valid time has two (`two_writes_of_a_row_are_two`).
* `a_staged_ordinal_ranks_as_its_operation`: the ordinal that a stored event has counts the rows staged before it, and the
  order of the ordinals is that of the operations.

## The range

The law is for a reader of the whole table, a selection of all rows and all columns, and a table without a series.
`h` is the line of the database through its serving head. For a fork it is the line of the ancestor up to the edge and then
the fork's own.

* The cursor is at or above the history floor (`admitted`). Every feed refuses an older one. A merge drops only what newer
  versions replaced before its horizon, and no horizon is above that floor.
* No batch of `h` erases a row of the table (`unerased`). An erase takes older versions out of the files.
* No drop of the table lies in the window. A merge drops the rows of a dropped generation.
* No restore undid a version of the window, since an undone batch is not in `h`.
* The database is no filtered fork, whose files hold only the rows that its filter selected.

`Read.FeedCopy` joins this law to what a reader then holds.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `rises` | `StampedHistory.served_monotone`, or `FeedPage.Rises` for the times. |
| `held` | `CatalogHistory.replayed_head`. Read: the feed reads the runs of the cold archive beside the catalog's files (`FeedReader.sources`). |
| `occupies` | Read: `effective_valid` and the typed `ValidTime::new` refuse an empty valid time. |
| `carried` | Read: the row of an event holds the cells of its operation. |
| `gathered`, `ordered` | The conclusion of the scan as `FeedPage.a_page_gives_each_stored_version` states it. Verus `window_events` (`oldest_first`): one delivery of each event that the page holds, none twice and none missing. Read: `project_row_touches` holds an event where the window, the cursor and the frontier keep it, and the page sorts them by version and receipt, whose first bytes are the phase and the ordinal. |
| the operations of a batch | Read: each effect of a record stages its own row or none (`RowStep`), and `TransactionBuffer` gives each staged row the next ordinal. |
-/

namespace RTDB.Read.FeedLog

open RTDB.System.Compose
open RTDB.System.Compose.StampedHistory (batchFrames eventsOf eventOf eventOf_stamps frameTime stamps batch_ascends)
open RTDB.Read.FileReach (Event Rank)
open RTDB.Read.CatalogHistory
open RTDB.Read.FeedPage (batches slots flat flat_batches a_served_page_is_changes)
open RTDB.Read.Changes

variable {V : Type}

/-! ## The order of the log -/

private theorem strengthen {α : Type} {R S : α → α → Prop} : ∀ xs : List α, (∀ a ∈ xs, ∀ b ∈ xs, R a b → S a b) →
    xs.Pairwise R → xs.Pairwise S
  | [], _, _ => List.Pairwise.nil
  | x :: rest, up, sorted => by
    obtain ⟨first, later⟩ := List.pairwise_cons.mp sorted
    exact List.pairwise_cons.mpr
      ⟨fun b member => up x (List.mem_cons_self ..) b (List.mem_cons_of_mem _ member) (first b member),
        strengthen rest (fun a am b bm => up a (List.mem_cons_of_mem _ am) b (List.mem_cons_of_mem _ bm)) later⟩

private theorem related {α : Type} {R : α → α → Prop} : ∀ xs : List α, xs.Pairwise R →
    ∀ a ∈ xs, ∀ b ∈ xs, a = b ∨ R a b ∨ R b a
  | [], _, _, am, _, _ => absurd am List.not_mem_nil
  | x :: rest, sorted, a, am, b, bm => by
    obtain ⟨first, later⟩ := List.pairwise_cons.mp sorted
    rcases List.mem_cons.mp am with asame | ar
    · rcases List.mem_cons.mp bm with bsame | br
      · exact Or.inl (asame.trans bsame.symm)
      · rw [asame]
        exact Or.inr (Or.inl (first b br))
    · rcases List.mem_cons.mp bm with bsame | br
      · rw [bsame]
        exact Or.inr (Or.inr (first a ar))
      · exact related rest later a ar b br

private theorem flatMap_same {α β : Type} {f g : α → List β} : ∀ xs : List α, (∀ x ∈ xs, f x = g x) →
    xs.flatMap f = xs.flatMap g
  | [], _ => rfl
  | x :: rest, same => by
    rw [List.flatMap_cons, List.flatMap_cons, same x (List.mem_cons_self ..),
      flatMap_same rest fun y member => same y (List.mem_cons_of_mem _ member)]

/-- **The events of the batches, joined in log order, rise by version and then by ordinal**, and their times do not fall. -/
theorem events_rise (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) : ∀ frames : List (RTDB.Core.Framed V),
    frames.Pairwise (fun a b => frameTime a ≤ frameTime b ∧ a.pos < b.pos) →
      (frames.flatMap (eventsOf iidOf table)).Pairwise fun a b => a.start ≤ b.start ∧ a.order < b.order
  | [], _ => by
    rw [List.flatMap_nil]
    exact List.Pairwise.nil
  | f :: rest, rises => by
    obtain ⟨first, later⟩ := List.pairwise_cons.mp rises
    rw [List.flatMap_cons]
    refine List.pairwise_append.mpr ⟨?_, events_rise iidOf table rest later, ?_⟩
    · refine strengthen (R := fun a b : Event => a.order < b.order) _ (fun a am b bm less => ⟨?_, less⟩) (batch_ascends iidOf table f)
      exact Int.le_of_eq ((stamps iidOf table f a am).1.trans (stamps iidOf table f b bm).1.symm)
    · intro a am b bm
      obtain ⟨g, gm, made⟩ := List.mem_flatMap.mp bm
      obtain ⟨astart, arank⟩ := stamps iidOf table f a am
      obtain ⟨bstart, brank⟩ := stamps iidOf table g b made
      obtain ⟨times, places⟩ := first g gm
      refine ⟨by rw [astart, bstart]; exact times, Rank.lt_def.mpr (Or.inl ?_)⟩
      rw [arank, brank]
      exact places

/-- The rows that a record stages before its effect `i`, which is the ordinal of the row that the effect stages. -/
def staged {α : Type} (writes : α → Bool) (effects : List α) (i : Nat) : Nat := ((effects.take i).filter writes).length

/-- **The ordinal counts rows and not operations, and orders them alike.** `eventOf` ranks by the operation, and
`EventHeader::ordinal` is the count. -/
theorem a_staged_ordinal_ranks_as_its_operation {α : Type} (writes : α → Bool) {a : α} : ∀ (effects : List α) (i j : Nat),
    i < j → effects[i]? = some a → writes a = true → staged writes effects i < staged writes effects j
  | [], _, _, _, found, _ => by simp at found
  | _ :: _, _, 0, before, _, _ => absurd before (Nat.not_lt_zero _)
  | x :: rest, 0, j + 1, _, found, own => by
    have same : x = a := by simpa using found
    rw [← same] at own
    simp only [staged, List.take_zero, List.filter_nil, List.length_nil, List.take_succ_cons, List.filter_cons, own, ite_true,
      List.length_cons]
    exact Nat.succ_pos _
  | x :: rest, i + 1, j + 1, before, found, own => by
    have further := a_staged_ordinal_ranks_as_its_operation writes rest i j (Nat.lt_of_succ_lt_succ before)
      (by simpa using found) own
    cases held : writes x with
    | false =>
      simp only [staged, List.take_succ_cons, List.filter_cons, held, Bool.false_eq_true, ite_false]
      exact further
    | true =>
      simp only [staged, List.take_succ_cons, List.filter_cons, held, ite_true, List.length_cons]
      exact Nat.succ_lt_succ further

/-! ## The puts and deletes of the batches -/

/-- A put or a delete of the table. -/
def writes (table : RTDB.Core.TableRef) : RTDB.Core.Op V → Bool
  | .put named _ _ _ => decide (named = table)
  | .delete named _ _ => decide (named = table)
  | _ => false

/-- The puts and deletes of one batch, each with the version of the batch. -/
def writesOf (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) : List (Nat × RTDB.Core.Op V) :=
  match f.stored.entry with
  | .batch b => (b.ops.filter (writes table)).map fun op => (f.pos, op)
  | _ => []

/-- **The list `cs` of a feed**: the puts and deletes of the table over the batches through position `n`. -/
def written (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (n : Nat) : List (Nat × RTDB.Core.Op V) :=
  (batchFrames (h.take n)).flatMap (writesOf table)

/-- The delivery that a page makes of a stored event: its version and what its row holds. -/
def delivery (cell : Event → RTDB.Core.Op V) (e : Event) : Nat × RTDB.Core.Op V := (e.order.position, cell e)

/-- `cell` gives each event of the frame the operation that made it. -/
def Carries (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (cell : Event → RTDB.Core.Op V)
    (f : RTDB.Core.Framed V) : Prop :=
  ∀ b, f.stored.entry = .batch b → ∀ x ∈ b.ops.zipIdx, ∀ e, eventOf iidOf table b.t f.pos x = some e → cell e = x.1

theorem writes_iff_event (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (t : Int) (pos : Nat)
    (op : RTDB.Core.Op V) (k : Nat) : writes table op = (eventOf iidOf table t pos (op, k)).isSome := by
  cases op with
  | put named iid valid value => by_cases same : named = table <;> simp [writes, eventOf, same]
  | delete named iid valid => by_cases same : named = table <;> simp [writes, eventOf, same]
  | _ => rfl

private theorem ops_told (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (t : Int) (pos : Nat)
    (cell : Event → RTDB.Core.Op V) : ∀ (ops : List (RTDB.Core.Op V)) (k : Nat),
    (∀ x ∈ ops.zipIdx k, ∀ e, eventOf iidOf table t pos x = some e → cell e = x.1) →
      ((ops.zipIdx k).filterMap (eventOf iidOf table t pos)).map (delivery cell) =
        (ops.filter (writes table)).map fun op => (pos, op)
  | [], _, _ => rfl
  | op :: rest, k, carried => by
    rw [List.zipIdx_cons] at carried ⊢
    have later := ops_told iidOf table t pos cell rest (k + 1) fun x member => carried x (List.mem_cons_of_mem _ member)
    cases made : eventOf iidOf table t pos (op, k) with
    | none =>
      have out : writes table op = false := (writes_iff_event iidOf table t pos op k).trans (congrArg Option.isSome made)
      rw [List.filterMap_cons_none made]
      simp only [List.filter_cons, out, Bool.false_eq_true, ite_false]
      exact later
    | some e =>
      have into : writes table op = true := (writes_iff_event iidOf table t pos op k).trans (congrArg Option.isSome made)
      have own : delivery cell e = (pos, op) :=
        Prod.ext (congrArg Rank.position (eventOf_stamps made).2) (carried (op, k) (List.mem_cons_self ..) e made)
      rw [List.filterMap_cons_some made]
      simp only [List.filter_cons, into, ite_true]
      exact congr (congrArg List.cons own) later

theorem frame_told {iidOf : RTDB.Core.Iid → Nat} {table : RTDB.Core.TableRef} {cell : Event → RTDB.Core.Op V}
    {f : RTDB.Core.Framed V} (carried : Carries iidOf table cell f) :
    (eventsOf iidOf table f).map (delivery cell) = writesOf table f := by
  unfold eventsOf writesOf
  cases entry : f.stored.entry with
  | batch b => exact ops_told iidOf table b.t f.pos cell b.ops 0 (carried b entry)
  | _ => rfl

theorem log_told {iidOf : RTDB.Core.Iid → Nat} {table : RTDB.Core.TableRef} {h : List (Database.Slot V)} {n : Nat}
    {cell : Event → RTDB.Core.Op V} (carried : ∀ f ∈ batchFrames (h.take n), Carries iidOf table cell f) :
    ((batchFrames (h.take n)).flatMap (eventsOf iidOf table)).map (delivery cell) = written table h n := by
  unfold written
  rw [List.map_flatMap]
  exact flatMap_same _ fun f member => frame_told (carried f member)

/-! ## What the files keep -/

/-- **From the floor on, the files hold each event and not only the newest.** A version that they lack was replaced before the
floor, and so it is older than the floor. This is the premise `stored` of `FeedPage.a_page_gives_each_stored_version`. -/
theorem kept_from_floor {erases : Event → Bool} {floor : Int} {events rows : List Event} (held : Holds erases floor events rows)
    (plain : ∀ x ∈ events, erases x = false) (ranked : ∀ a ∈ events, ∀ b ∈ events, a.order < b.order → a.start ≤ b.start)
    {e : Event} (occupied : e.lo < e.hi) (late : floor ≤ e.start) : e ∈ rows ↔ e ∈ events := by
  refine ⟨held.real e, fun member => Classical.byContradiction fun absent => ?_⟩
  rcases held.lost e member absent with gone | ⟨_, replaced⟩
  · obtain ⟨o, om, marks, _⟩ := gone
    rw [plain o om] at marks
    cases marks
  · obtain ⟨o, om, _, _, _, start, above⟩ := replaced e.lo (Int.le_refl _) occupied
    have := ranked e member o om above
    omega

/-- A cursor at or above a batch that reaches the time floor has only such batches after it. -/
theorem a_live_cursor_is_admitted {frames : List (RTDB.Core.Framed V)} {floor : Int} {after : Nat}
    (rises : frames.Pairwise fun a b => frameTime a ≤ frameTime b ∧ a.pos < b.pos) {g : RTDB.Core.Framed V} (gm : g ∈ frames)
    (below : g.pos ≤ after) (reaches : floor ≤ frameTime g) : ∀ f ∈ frames, after < f.pos → floor ≤ frameTime f := by
  intro f fm later
  rcases related _ rises g gm f fm with same | up | down
  · rw [← same]
    exact reaches
  · exact Int.le_trans reaches up.1
  · exact False.elim (Nat.lt_irrefl _ (Nat.lt_trans later (Nat.lt_of_lt_of_le down.2 below)))

/-! ## The page -/

section Page
variable {iidOf : RTDB.Core.Iid → Nat} {table : RTDB.Core.TableRef} {h : List (Database.Slot V)} {n after through : Nat}
  {floor : Int} {rows served : List Event} {cell : Event → RTDB.Core.Op V}

/-- **A page gives the writes of its window, each once, in log order.** -/
theorem a_page_is_the_writes
    (rises : (batchFrames (h.take n)).Pairwise fun a b => frameTime a ≤ frameTime b ∧ a.pos < b.pos)
    (unerased : ∀ f ∈ batchFrames h, erasuresOf iidOf table f = [])
    (occupies : ∀ f ∈ batchFrames (h.take n), ∀ e ∈ eventsOf iidOf table f, e.lo < e.hi)
    (held : Holds (erasesIn iidOf table h) floor (prefixEvents iidOf table h n) rows)
    (admitted : ∀ f ∈ batchFrames (h.take n), after < f.pos → floor ≤ frameTime f)
    (carried : ∀ f ∈ batchFrames (h.take n), Carries iidOf table cell f)
    (ordered : served.Pairwise fun a b => a.order < b.order)
    (gathered : ∀ e, e ∈ served ↔ e ∈ rows ∧ after < e.order.position ∧ e.order.position ≤ through) :
    served.map (delivery cell) = (written table h n).filter fun c => !decide (c.1 ≤ after) && decide (c.1 ≤ through) := by
  have within : ∀ f ∈ batchFrames (h.take n), f ∈ batchFrames h := by
    intro f member
    have parts := batchFrames_append (h.take n) (h.drop n)
    rw [List.take_append_drop] at parts
    rw [parts]
    exact List.mem_append_left _ member
  have line : prefixEvents iidOf table h n = (batchFrames (h.take n)).flatMap (eventsOf iidOf table) :=
    flatMap_same _ fun f member => by
      unfold storedOf
      rw [unerased f (within f member), List.append_nil]
  have plain : ∀ e, erasesIn iidOf table h e = false := by
    intro e
    unfold erasesIn
    refine decide_eq_false fun member => ?_
    obtain ⟨f, fm, made⟩ := List.mem_flatMap.mp member
    rw [unerased f fm] at made
    cases made
  have sorted := events_rise iidOf table _ rises
  rw [line] at held
  have ranked : ∀ a ∈ (batchFrames (h.take n)).flatMap (eventsOf iidOf table),
      ∀ b ∈ (batchFrames (h.take n)).flatMap (eventsOf iidOf table), a.order < b.order → a.start ≤ b.start := by
    intro a am b bm less
    rcases related _ sorted a am b bm with same | up | down
    · rw [same]
      exact Int.le_refl _
    · exact up.1
    · exact absurd down.2 (Rank.lt_asymm less)
  have same : served = ((batchFrames (h.take n)).flatMap (eventsOf iidOf table)).filter
      fun e => !decide (e.order.position ≤ after) && decide (e.order.position ≤ through) := by
    refine RTDB.Read.KeyLog.sorted_same (newer := fun a b : Event => a.order < b.order) (fun a b less => Rank.lt_asymm less)
      served _ ordered ((sorted.imp fun rise => rise.2).filter _) fun e => ?_
    rw [gathered e, List.mem_filter]
    simp only [Bool.and_eq_true, Bool.not_eq_true', decide_eq_false_iff_not, decide_eq_true_eq]
    constructor
    · intro ⟨present, low, high⟩
      exact ⟨held.real e present, Nat.not_le_of_lt low, high⟩
    · intro ⟨member, low, high⟩
      have later : after < e.order.position := Nat.lt_of_not_le low
      obtain ⟨f, fm, made⟩ := List.mem_flatMap.mp member
      obtain ⟨start, rank⟩ := stamps iidOf table f e made
      have late : floor ≤ e.start := by
        rw [start]
        exact admitted f fm (by rw [← rank]; exact later)
      exact ⟨(kept_from_floor held (fun x _ => plain x) ranked (occupies f fm e made) late).mpr member, later, high⟩
  rw [same, ← log_told carried, List.filter_map] <;> rfl

/-- The log is in the order of its versions. -/
theorem written_rises (rises : (batchFrames (h.take n)).Pairwise fun a b => frameTime a ≤ frameTime b ∧ a.pos < b.pos)
    (carried : ∀ f ∈ batchFrames (h.take n), Carries iidOf table cell f) :
    (written table h n).Pairwise fun a b => a.1 ≤ b.1 := by
  rw [← log_told carried]
  refine List.pairwise_map.mpr ((events_rise iidOf table _ rises).imp fun {a b} rise => ?_)
  show a.order.position ≤ b.order.position
  have less := Rank.lt_def.mp rise.2
  omega

/-- **A page is the model's `changes` over the puts and deletes of the log**, for a reader of the whole table. -/
theorem a_page_is_the_changes_of_the_log {basis : Basis} {trimmed low seen : Nat}
    {classify : Basis → RTDB.Core.Op V → GroupAdmission}
    (rises : (batchFrames (h.take n)).Pairwise fun a b => frameTime a ≤ frameTime b ∧ a.pos < b.pos)
    (unerased : ∀ f ∈ batchFrames h, erasuresOf iidOf table f = [])
    (occupies : ∀ f ∈ batchFrames (h.take n), ∀ e ∈ eventsOf iidOf table f, e.lo < e.hi)
    (held : Holds (erasesIn iidOf table h) floor (prefixEvents iidOf table h n) rows)
    (admitted : ∀ f ∈ batchFrames (h.take n), after < f.pos → floor ≤ frameTime f)
    (carried : ∀ f ∈ batchFrames (h.take n), Carries iidOf table cell f)
    (ordered : served.Pairwise fun a b => a.order < b.order)
    (gathered : ∀ e, e ∈ served ↔ e ∈ rows ∧ after < e.order.position ∧ e.order.position ≤ through)
    (at_ : basis = ⟨through, seen⟩) (whole : ∀ p op, groupVisible basis p (classify basis op) = .ok true)
    (retained : max trimmed low ≤ after) (forward : after ≤ through) (applied : through ≤ seen) :
    changes (slots (written table h n) trimmed (seen - trimmed)) trimmed low after through seen classify =
        .ok (basis, batches (written table h n) (fun _ _ => true) after (through - after)) ∧
      flat (batches (written table h n) (fun _ _ => true) after (through - after)) = served.map (delivery cell) := by
  subst at_
  refine ⟨a_served_page_is_changes (written table h n) whole retained forward applied, ?_⟩
  have reach : after + (through - after) = through := by omega
  have laid := flat_batches (written_rises rises carried) (fun _ _ => true) (through - after) after
  rw [reach] at laid
  have all : (written table h n).filter (fun _ => true) = written table h n := List.filter_eq_self.mpr fun _ _ => rfl
  have page := a_page_is_the_writes rises unerased occupies held admitted carried ordered gathered
  exact laid.trans ((congrArg (List.filter fun c => !decide (c.1 ≤ after) && decide (c.1 ≤ through)) all).trans page.symm)

end Page

/-! ## Controls -/

/-- A batch that writes one row twice over the same valid time has two entries in the log. A feed that reports each instant
once, as the SQL feed does, is not this one. -/
theorem two_writes_of_a_row_are_two (table : RTDB.Core.TableRef) (iid : RTDB.Core.Iid) (valid : RTDB.Core.Span) (a b : V) :
    ([.put table iid valid a, .put table iid valid b] : List (RTDB.Core.Op V)).filter (writes table) =
      [.put table iid valid a, .put table iid valid b] := by
  simp [writes]

/-- Below the floor the files lack a write of the log, so `admitted` cannot go. -/
theorem below_the_floor_a_write_is_missing :
    Holds (fun _ => false) 30 [replacedVersion, newerVersion] [newerVersion] ∧
      replacedVersion ∈ [replacedVersion, newerVersion] ∧ replacedVersion ∉ [newerVersion] :=
  ⟨a_read_below_the_horizon_misses_a_version.1, List.mem_cons_self .., a_read_below_the_horizon_misses_a_version.2.2⟩

/-- Control: an effect that stages no row takes no ordinal, so the ordinal of a row is not the place of its operation. -/
theorem an_effect_without_a_row_takes_no_ordinal :
    staged (fun writes : Bool => writes) [true, false, true] 2 = 1 ∧ staged (fun writes : Bool => writes) [true, true] 1 = 1 := by
  decide

#print axioms events_rise
#print axioms a_staged_ordinal_ranks_as_its_operation
#print axioms kept_from_floor
#print axioms a_page_is_the_writes
#print axioms a_page_is_the_changes_of_the_log

end RTDB.Read.FeedLog
