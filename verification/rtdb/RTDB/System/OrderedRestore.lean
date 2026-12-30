import RTDB.System.RecordEffect

set_option autoImplicit false

/-!
# RTDB.System.OrderedRestore

An order at the head appends nothing. An earlier cut requires one marker.

`order` is the rule of `writer/src/restore_plan/order_step.rs`, bound by the link area `restore_order`. `appended` gives
the records of an order as `RecordEffect` reads them, so `one_record` and `what_stands` say what they do to the answers.

* `one_marker_with_the_ordered_cap`: a cut below the head gets exactly one marker, with that cut as its cap. A second order of
  the same cut gets a second one, since the first marker is above the cut.
* An order that reaches the head appends nothing.
* `an_ordered_restore_answers_its_cut`: after the marker, each cut from the ordered one on answers what the ordered one did.

The implementation must append exactly the ordered record, and a
retry of one order finds the record of the first attempt instead of ordering again.

Lean was not run on this file.
-/

namespace RTDB.System.OrderedRestore

/-- The first write and a retry reserve only the physical position of the signed database. -/
def publicationSlot (target owner slot : Nat) : Option Nat :=
  if owner = target then some slot else none

theorem publication_exact {target owner slot atSlot : Nat} :
    publicationSlot target owner slot = some atSlot ↔ target = owner ∧ slot = atSlot := by
  by_cases same : owner = target
  · subst owner
    simp [publicationSlot]
  · simp [publicationSlot, same, Ne.symm same]

#print axioms publication_exact

open RTDB.Read.VisibleWindow (Version show_)
open RTDB.Read.KeyLog (recordLog)
open CommittedRead (judge)
open RecordEffect (Record answer)

variable {K V : Type}

inductive Order where
  | nothing
  | rewind (cap : Nat)
  | unrooted
  deriving DecidableEq

/-- `cut` is the ordered version and `head` that of the head it meets. -/
def order (cut head : Nat) (rooted : Bool) : Order :=
  if head ≤ cut then .nothing
  else if rooted then .rewind cut else .unrooted

/-- The records that an order appends. -/
def appended : Order → List (Record K V)
  | .nothing => []
  | .rewind cap => [.restore cap]
  | .unrooted => []

theorem one_marker_with_the_ordered_cap {cut head : Nat} (below : cut < head) :
    appended (K := K) (V := V) (order cut head true) = [.restore cut] ∧
      ∀ later, head ≤ later → appended (K := K) (V := V) (order cut later true) = [.restore cut] := by
  have rewinds : ∀ h, cut < h → appended (K := K) (V := V) (order cut h true) = [.restore cut] := by
    intro h under
    have not : ¬ h ≤ cut := Nat.not_le_of_lt under
    simp [order, not, appended]
  exact ⟨rewinds head below, fun later up => rewinds later (Nat.lt_of_lt_of_le below up)⟩

theorem no_marker_at_the_head {cut head : Nat} (reaches : head ≤ cut) (rooted : Bool) :
    (∀ r ∈ appended (K := K) (V := V) (order cut head rooted), r.undoes = none) ∧
      appended (K := K) (V := V) (order cut head rooted) = [] := by
  simp [order, reaches, appended]

/-- The selected time and retained coordinate must still name a surviving cut. -/
def restoreTarget (own : Bool) (cap head floor : Nat) (undone sameTime : Bool) : Prop :=
  own = true ∧ floor ≤ cap ∧ cap ≤ head ∧ undone = false ∧ sameTime = true

/-- A local rewind needs one representable position beyond the old head. -/
def restoreMarker (cap head marker : Nat) : Prop :=
  cap < head ∧ head < 18446744073709551615 ∧ marker = head + 1

def markedBy (marker cut : Nat) : Prop := marker ≤ cut

def sameReading (stored : Option (Option Int)) (selected : Option Int) : Prop :=
  stored = some selected

theorem marker_enters_at_successor {cap head marker cut : Nat}
    (step : restoreMarker cap head marker) : markedBy marker cut ↔ head < cut := by
  unfold restoreMarker at step
  unfold markedBy
  omega

theorem retained_reading_unique {stored : Option (Option Int)} {a b : Option Int}
    (first : sameReading stored a) (second : sameReading stored b) :
    stored ≠ none ∧ a = b := by
  unfold sameReading at *
  exact ⟨by simp [first], Option.some.inj (first.symm.trans second)⟩

/-- The local marker denotes exactly the rooted restore of the hosted writer.
-/
theorem local_marker_is_ordered {own undone sameTime : Bool} {cap head floor marker : Nat}
    (target : restoreTarget own cap head floor undone sameTime)
    (step : restoreMarker cap head marker) :
    appended (K := K) (V := V) (order cap head true) = [.restore cap] ∧
    floor ≤ cap ∧ cap < head ∧ marker ≤ 18446744073709551615 ∧
      ∀ pos, (cap < pos ∧ pos < marker) ↔ (cap < pos ∧ pos ≤ head) := by
  obtain ⟨behind, room, rfl⟩ := step
  exact ⟨(one_marker_with_the_ordered_cap (K := K) (V := V) behind).1, target.2.1, behind, room, fun _ => by omega⟩

/-- An order that appends no record and is no refusal had reached the head. -/
theorem nothing_is_the_head {cut head : Nat} {rooted : Bool} (told : order cut head rooted = .nothing) :
    head ≤ cut := by
  by_cases reaches : head ≤ cut
  · exact reaches
  · cases rooted <;> simp [order, reaches] at told

/-- **An ordered restore below the head.** The next record is its marker, and each cut from the ordered one on then answers
what the ordered cut answered before. -/
theorem an_ordered_restore_answers_its_cut [DecidableEq K] (old : Version V → Bool) {f : Nat → Record K V} {n cut : Nat}
    (below : cut < n) (next : appended (order cut n true) = [f (n + 1)]) (k : K) (t : Int)
    {later : Nat} (above : cut ≤ later) :
    answer old f k (n + 1) later t = answer old f k n cut t := by
  have marker : [Record.restore cut] = [f (n + 1)] := (one_marker_with_the_ordered_cap below).1.symm.trans next
  have same : f (n + 1) = Record.restore cut := (List.cons.inj marker).1.symm
  have undoes : (f (n + 1)).undoes = some cut := by rw [same]; rfl
  exact RecordEffect.a_restore_answers_its_cap old undoes above t

/-- Control: a decision that calls the cut before the head the head would append nothing, and the head would stay readable. -/
theorem a_cut_one_below_the_head_is_not_the_head : order 6 7 true = .rewind 6 ∧ order 7 7 true = .nothing := by
  decide

#print axioms one_marker_with_the_ordered_cap
#print axioms no_marker_at_the_head
#print axioms an_ordered_restore_answers_its_cut

/-- A seal compares all coordinates of the closing and reserved cuts, including genesis. -/
def sameFamilyCut (database position : Nat) (time : Option Int)
    (other through : Nat) (reading : Option Int) : Prop :=
  (database, position, time) = (other, through, reading)

theorem unstamped_is_distinct (database position : Nat) (stamp : Int) :
    ¬ sameFamilyCut database position none database position (some stamp) := by
  simp [sameFamilyCut]

#print axioms unstamped_is_distinct

/-- The order on an open predecessor. The relation includes publication,
whole-fork purpose and the exact authenticated parent cut. Only then may a
caller learn a candidate's suspension evidence. -/
inductive Succession (Fence : Type) where
  | suspended (fence : Fence)
  | headMoved
  | wrongParent
  | advanced
  | outstanding
  | admitted

def succession {Fence : Type} (parent : Option Fence) (sameHead related : Bool)
    (child : Option Fence) (atBirth duties : Bool) : Succession Fence :=
  match parent with
  | some fence => .suspended fence
  | none =>
    if !sameHead then .headMoved
    else if !related then .wrongParent
    else match child with
      | some fence => .suspended fence
      | none =>
        if !atBirth then .advanced
        else if duties then .outstanding
        else .admitted

theorem candidate_hidden_before_relation {Fence : Type} (parent : Option Fence)
    (sameHead related : Bool) (left right : Option Fence) (born other duties pending : Bool)
    (ineligible : sameHead = false ∨ related = false) :
    succession parent sameHead related left born duties =
      succession parent sameHead related right other pending := by
  cases parent
  · rcases ineligible with h | h
    · simp [succession, h]
    · cases sameHead <;> simp [succession, h]
  · rfl

theorem candidate_fence_exact {Fence : Type} (fence : Fence)
    (sameHead related born duties : Bool) :
    succession none sameHead related (some fence) born duties = .suspended fence ↔
      sameHead = true ∧ related = true := by
  cases sameHead <;> cases related <;> simp [succession]

theorem succession_requires_running_writers {Fence : Type}
    {parent child : Option Fence} {sameHead related born duties : Bool}
    (sealed : succession parent sameHead related child born duties = .admitted) :
    parent = none ∧ child = none ∧ sameHead = true ∧ related = true ∧ born = true ∧ duties = false := by
  cases parent <;> cases sameHead <;> cases related <;> cases child <;>
    cases born <;> cases duties <;> simp_all [succession]

#print axioms candidate_hidden_before_relation
#print axioms candidate_fence_exact
#print axioms succession_requires_running_writers

/-- Both the closing cut and the chosen source must name stamped decisions.
Only a caller supplying a source may replace the parent with a single child. -/
def splitShape (explicitSource : Bool) (children closing : Nat) (closingTimed : Bool)
    (source : Nat) (sourceTimed : Bool) : Prop :=
  0 < children ∧ children ≤ 16 ∧ (explicitSource = true ∨ 2 ≤ children) ∧
    0 < closing ∧ closingTimed = true ∧ 0 < source ∧ sourceTimed = true

def splitLineage (inherited own : Bool) (source head : Nat) : Prop :=
  inherited = true ∧ (own = false ∨ source ≤ head)

theorem single_replacement {explicitSource closingTimed sourceTimed inherited own : Bool}
    {closing source : Nat}
    (shape : splitShape explicitSource 1 closing closingTimed source sourceTimed)
    (lineage : splitLineage inherited own source closing) :
    explicitSource = true ∧ inherited = true ∧ (own = true → source ≤ closing) := by
  obtain ⟨_, _, one, _⟩ := shape
  refine ⟨one.resolve_right (by decide), lineage.1, ?_⟩
  intro same
  rcases lineage.2 with other | bound
  · simp [same] at other
  · exact bound

/-- The first fact is native attachment. The engine checks the physical
parent cut and compares the filter recorded for this exact child. -/
def splitChild (reserved atSource sameFilter : Bool) : Prop :=
  reserved = true ∧ atSource = true ∧ sameFilter = true

/-- All reservations are checked before the predecessor can become terminal. -/
def splitReady {Child : Type} (facts : Child → Bool × Bool × Bool) (children : List Child) : Prop :=
  children ≠ [] ∧ children.Nodup ∧ ∀ child ∈ children,
    splitChild (facts child).1 (facts child).2.1 (facts child).2.2

theorem pending_blocks_split {Child : Type} {facts : Child → Bool × Bool × Bool}
    {children : List Child} {child : Child} (selected : child ∈ children)
    (pending : (facts child).1 = false) : ¬ splitReady facts children := by
  intro ready
  have good := (ready.2.2 child selected).1
  rw [pending] at good
  contradiction

theorem wrong_filter_blocks_split {Child : Type} {facts : Child → Bool × Bool × Bool}
    {children : List Child} {child : Child} (selected : child ∈ children)
    (wrong : (facts child).2.2 = false) : ¬ splitReady facts children := by
  intro ready
  have good := (ready.2.2 child selected).2.2
  rw [wrong] at good
  contradiction

/-- The order time of a member with outstanding work and a previous stamp. -/
def settlementTime (required previous stamp : Int) : Prop :=
  previous < 9223372036854775807 ∧
    (if required > previous then stamp = required else stamp = previous + 1)

theorem settlement_is_least {required previous stamp : Int}
    (ordered : settlementTime required previous stamp) :
    previous < stamp ∧ required ≤ stamp ∧
      ∀ candidate, previous < candidate → required ≤ candidate → stamp ≤ candidate := by
  unfold settlementTime at ordered
  obtain ⟨_, chosen⟩ := ordered
  split at chosen <;> subst stamp <;> refine ⟨by omega, by omega, ?_⟩ <;>
    intro candidate later covers <;> omega

/-- Resolution discharges only the member for which installation succeeded.
The pending map is an observation of the shared ledger. -/
def remaining {Member : Type} (pending : Member → Option Int) (installed : Member → Bool)
    (member : Member) : Option Int :=
  if installed member then none else pending member

theorem settlement_redrive {Member : Type} (pending : Member → Option Int)
    (first retry : Member → Bool) :
    remaining (remaining pending first) retry =
      remaining pending (fun member => first member || retry member) := by
  funext member
  cases h : first member <;> cases k : retry member <;> simp [remaining, h, k]

theorem deferred_still_owed {Member : Type} {pending : Member → Option Int}
    {installed : Member → Bool} {member : Member} {stamp : Int}
    (was : pending member = some stamp) (failed : installed member = false) :
    remaining pending installed member = some stamp := by
  simp [remaining, failed, was]

/-- Observable state of an admitted restore. A copy has its own birth
position in the child's history, even if its parent did not rewind. -/
structure FamilyEffect where
  head : Nat
  incarnation : Nat
  intake : Nat
  marker : Option Nat
  birth : Option Nat
  deriving DecidableEq

def familyEffect (cap head incarnation intake : Nat) (keep : Bool) : FamilyEffect :=
  let copy := if keep then some (head + 1) else none
  if cap < head then
    ⟨head + 1, incarnation + 1, intake + 1, some (head + 1), copy⟩
  else
    ⟨head, incarnation, if keep then intake + 1 else intake, none, copy⟩

theorem restore_current (head incarnation intake : Nat) (keep : Bool) :
    familyEffect head head incarnation intake keep =
      ⟨head, incarnation, if keep then intake + 1 else intake, none,
        if keep then some (head + 1) else none⟩ ∧
    order head head true = .nothing := by
  simp [familyEffect, order]

theorem rewind_and_copy_share_intake {cap head marker incarnation intake : Nat}
    (step : restoreMarker cap head marker) :
    familyEffect cap head incarnation intake true =
      ⟨marker, incarnation + 1, intake + 1, some marker, some marker⟩ ∧
    order cap head true = .rewind cap := by
  obtain ⟨below, _, rfl⟩ := step
  simp [familyEffect, order, below, Nat.not_le.mpr below]

#print axioms restore_current
#print axioms rewind_and_copy_share_intake
#print axioms settlement_is_least
#print axioms settlement_redrive
#print axioms deferred_still_owed
#print axioms wrong_filter_blocks_split

end RTDB.System.OrderedRestore
