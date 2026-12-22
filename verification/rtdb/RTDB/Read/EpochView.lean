import Logkeeper.Catalog
import Logkeeper.Spending
import RTDB.Read.CutView
import RTDB.Core.Resolve

set_option autoImplicit false

/-!
# RTDB.Read.EpochView

Freshness is one CutView floor whose coordinate is the epoch (RTDB Phase 21
lane 19, owner unification 3). RTDB's one freshness primitive is the structural
epochs (`spec/writer.allium` `StructuralEpochs`, `rtdb_value::epochs`); no
committed position or request header stands in for an epoch.

A read with an expectation `e` of one epoch composes two catalog CutViews:
* in the cut coordinate, the epoch history's view: the epoch in force at the
  read's cut is the Fold read of the history's advances at that cut, refused
  below the history's base (`rtdb_fold_persisted::history::structural_epochs`
  `StructuralEpochHistory::at`, through `cut_retired`);
* in the epoch coordinate, the expectation's view `⟨observed, e, e⟩`: the
  expected epoch is both floor and head (`RTDB.Read.CutView.epochSelect`,
  `rtdb_value::cut_selection::select_epoch`, Link `select_epoch_spec`).

Laws (each through the catalog's stated laws, no CutView unfold):
* `select_admitted_iff_catalog`: RTDB's cut selection admits exactly what
  `Catalog.CutView.admitted` admits (`admitted_iff`);
* `epoch_admitted_catalog`: the epoch selection is the catalog view
  `⟨observed, e, e⟩`;
* `epoch_view_iff`: that view admits exactly the expected epoch;
* `fresh_iff`: a fresh read is a read admitted by the history view whose
  epoch read is the expected one (`fresh_read_iff`, `read_eq_some_iff`);
* `fresh_stricter_floor`: a stricter history floor only refuses more;
* `allFresh_iff`: the structural epochs are one view per named epoch, admitted
  when every one admits (the conjunction is the predicate; no vector-clock
  shape), as `StructuralEpochs::check` refuses when any entry differs;
* `evicted_reads`: a full history folds its oldest change into its base for a
  new one (`Logkeeper.Spending.evict`), and every cut that it still reaches
  reads the same epochs.

`EpochMismatch` is the epoch view's refusal on either side of
`read_isSome_iff`: below the floor (`BelowFloor`, as `law::trimmed_read`
names it: the cut is older than what the caller derived from) and past the
head (`PastEnd`: a change advanced the epoch since). Both bounds are needed
(`RTDB.Read.CutView.Controls.epoch_needs_both_bounds`).
-/

namespace RTDB.Read.EpochView

/-- RTDB's cut selection is an instance of the catalog CutView admission. -/
theorem select_admitted_iff_catalog (floor head position : Nat) :
    RTDB.Read.CutView.select floor head position = .admitted ↔
      Logkeeper.Catalog.CutView.admitted ⟨position, floor, head⟩ = true :=
  (RTDB.Read.CutView.select_admitted_iff floor head position).trans
    (Logkeeper.Catalog.CutView.admitted_iff ⟨position, floor, head⟩).symm

/-- The epoch selection is the catalog view whose coordinate is the epoch. -/
theorem epoch_admitted_catalog (expected observed : Nat) :
    RTDB.Read.CutView.epochSelect expected observed = .admitted ↔
      Logkeeper.Catalog.CutView.admitted ⟨observed, expected, expected⟩ = true :=
  select_admitted_iff_catalog expected expected observed

/-- The expectation's view admits exactly the expected epoch. -/
theorem epoch_view_iff (observed expected : Nat) :
    Logkeeper.Catalog.CutView.admitted ⟨observed, expected, expected⟩ = true ↔ observed = expected :=
  (Logkeeper.Catalog.CutView.admitted_iff ⟨observed, expected, expected⟩).trans
    ⟨fun h => Nat.le_antisymm h.2 h.1, fun h => ⟨Nat.le_of_eq h.symm, Nat.le_of_eq h⟩⟩

/-- A read of one epoch with expectation `e`: the history view `v` reads the
epoch at its cut, and the expectation's view admits what it read. -/
def fresh {E : Type} (F : Logkeeper.Fold.Fold E Nat) (at_ : E → Nat)
    (v : Logkeeper.Catalog.CutView.View) (e : Nat) (s : List E) : Bool :=
  match Logkeeper.Catalog.CutView.read F at_ v s with
  | some observed => Logkeeper.Catalog.CutView.admitted ⟨observed, e, e⟩
  | none => false

/-- The complete observation for a supported checked coordinate. The
captured history must answer, and it must answer this particular epoch. -/
theorem fresh_read_iff {E : Type} (F : Logkeeper.Fold.Fold E Nat) (at_ : E → Nat)
    (v : Logkeeper.Catalog.CutView.View) (e : Nat) (s : List E) :
    fresh F at_ v e s = true ↔ Logkeeper.Catalog.CutView.read F at_ v s = some e := by
  unfold fresh
  cases Logkeeper.Catalog.CutView.read F at_ v s with
  | none => simp
  | some observed => simpa only [Option.some.injEq] using epoch_view_iff observed e

/-- **Freshness is one composition**: a read is fresh exactly when the history
view admits its cut and the epoch it reads there is the expected one. -/
theorem fresh_iff {E : Type} (F : Logkeeper.Fold.Fold E Nat) (at_ : E → Nat)
    (v : Logkeeper.Catalog.CutView.View) (e : Nat) (s : List E) :
    fresh F at_ v e s = true ↔ (v.floor ≤ v.cut ∧ v.cut ≤ v.head) ∧ F.readCut at_ v.cut s = e := by
  rw [fresh_read_iff, Logkeeper.Catalog.CutView.read_eq_some_iff]

/-- At fixed domain, scope and authority, a cache can replace the source
for every equality check exactly when it preserves the optional epoch.
This is about the hit bit alone, not the reason for a miss. -/
theorem substitute_iff {E : Type} (F : Logkeeper.Fold.Fold E Nat) (at_ : E → Nat)
    (v w : Logkeeper.Catalog.CutView.View) (s t : List E) :
    (∀ e, fresh F at_ v e s = true ↔ fresh F at_ w e t = true) ↔
      Logkeeper.Catalog.CutView.read F at_ v s = Logkeeper.Catalog.CutView.read F at_ w t := by
  simp only [fresh_read_iff]
  constructor
  · intro h
    cases hv : Logkeeper.Catalog.CutView.read F at_ v s with
    | some e => exact ((h e).mp hv).symm
    | none =>
      cases hw : Logkeeper.Catalog.CutView.read F at_ w t with
      | none => rfl
      | some e => exact hv.symm.trans ((h e).mpr hw)
  · intro h e
    rw [h]

/-- The captured register can replace replay for any subsequent check on
that register, including refusal details. The applied cut must cover the
entire retained suffix. The caller supplies the same base interpretation,
ancestry and checker on both sides. -/
theorem head_reuse {E M Q A : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat)
    (v : Logkeeper.Catalog.CutView.View) (s : List E)
    (lo : v.floor ≤ v.cut) (hi : v.cut ≤ v.head)
    (covered : ∀ e ∈ s, at_ e ≤ v.cut)
    (check : Option M → Q → Option A) :
    Logkeeper.Catalog.Factors.Equivalent check
      (Logkeeper.Catalog.CutView.read F at_ v s) (some (F.run s)) := by
  have all : s.filter (fun e => decide (at_ e ≤ v.cut)) = s :=
    List.filter_eq_self.mpr (fun e mem => by simpa using covered e mem)
  rw [Logkeeper.Catalog.CutView.read_admitted F at_ v s lo hi, F.readCut_eq, all]
  intro q
  rfl

/-- Visibility may shrink to a common subset, including a set with holes.
A newly visible cut requires separate evidence. -/
theorem restrict_visibility {E M : Type} (F : Logkeeper.Fold.Fold E M) (at_ : E → Nat)
    {wide narrow : Nat → Bool} (sub : ∀ c, narrow c = true → wide c = true)
    {s t : List E}
    (same : Logkeeper.Catalog.Factors.Equivalent
      (fun log c => Logkeeper.Catalog.CutView.readIn F at_ wide c log) s t) :
    Logkeeper.Catalog.Factors.Equivalent
      (fun log c => Logkeeper.Catalog.CutView.readIn F at_ narrow c log) s t := by
  intro c
  have eq := same c
  cases h : narrow c with
  | false => simp [Logkeeper.Catalog.CutView.readIn, h]
  | true => simpa [Logkeeper.Catalog.CutView.readIn, h, sub c h] using eq

theorem widening_distinguishes :
    let F := Logkeeper.Fold.tally (fun _ : Nat => 1)
    let read := Logkeeper.Catalog.CutView.readIn F id
    Logkeeper.Catalog.Factors.Equivalent
      (fun log c => read (fun k => k == 2) c log) [1] [2] ∧
    read (fun _ => true) 1 [1] ≠ read (fun _ => true) 1 [2] := by
  constructor
  · intro c
    by_cases h : c = 2
    · subst c
      decide
    · simp [Logkeeper.Catalog.CutView.readIn, h]
  · decide

/-- A catalog change at version one and a history with no catalog change
both miss epoch two. Only the former hits epoch one. Raising the floor
past the same cut also loses the hit, even on identical events. -/
theorem one_miss_is_insufficient :
    let F := Logkeeper.Fold.tally (fun _ : Nat => 1)
    let v : Logkeeper.Catalog.CutView.View := ⟨1, 0, 2⟩
    fresh F id v 2 [1] = false ∧ fresh F id v 2 [] = false ∧
    fresh F id v 1 [1] = true ∧ fresh F id v 1 [] = false ∧
    fresh F id { v with floor := 2 } 1 [1] = false := by
  decide

/-- A stricter history floor only refuses more (`Catalog.CutView.stricter_floor`):
where the stricter view still answers, both read the same epoch. -/
theorem fresh_stricter_floor {E : Type} (F : Logkeeper.Fold.Fold E Nat) (at_ : E → Nat)
    {v w : Logkeeper.Catalog.CutView.View} (cut : w.cut = v.cut) (head : w.head = v.head)
    (le : v.floor ≤ w.floor) (e : Nat) (s : List E)
    (h : (Logkeeper.Catalog.CutView.read F at_ w s).isSome = true) :
    fresh F at_ v e s = fresh F at_ w e s := by
  unfold fresh
  rw [Logkeeper.Catalog.CutView.stricter_floor F at_ cut head le s h]

/-- The register that a history keeps for a cut: its base, advanced by each kept
change up to that cut (`StructuralEpochHistory::select`). -/
def retained {E M : Type} (step : M → E → M) (at_ : E → Nat) (base : M) (cut : Nat) (kept : List E) : M :=
  (kept.filter (fun e => decide (at_ e ≤ cut))).foldl step base

/-- **Eviction loses no answer.** A full history takes a new change in the place
of its oldest one, which its base takes over (`StructuralEpochHistory::advance`).
Each cut from the new base on reads what the longer history reads. -/
theorem evicted_reads {E M : Type} (step : M → E → M) (at_ : E → Nat) (base : M) (n cut : Nat)
    (oldest newest : E) (kept : List E) (full : ¬ (oldest :: kept).length < n) (reached : at_ oldest ≤ cut) :
    retained step at_ (step base oldest) cut (Logkeeper.Spending.evict n (oldest :: kept) newest) =
      retained step at_ base cut ((oldest :: kept) ++ [newest]) := by
  unfold Logkeeper.Spending.evict
  rw [ite_eq_right full]
  show ((kept ++ [newest]).filter (fun e => decide (at_ e ≤ cut))).foldl step (step base oldest) =
    ((oldest :: (kept ++ [newest])).filter (fun e => decide (at_ e ≤ cut))).foldl step base
  rw [List.filter_cons_of_pos (p := fun e => decide (at_ e ≤ cut)) (decide_eq_true reached), List.foldl_cons]

/-- Below the new base the two differ, so such a cut must be refused
(`cut_retired`). -/
theorem evicted_below_base_differs :
    retained Nat.add id 1 0 (Logkeeper.Spending.evict 1 [1] 2) ≠ retained Nat.add id 0 0 [1, 2] := by
  decide

/-- The structural epochs an expectation names, each paired as
`(expected, observed)`: one epoch view per entry, admitted when all admit. -/
def allFresh (entries : List (Nat × Nat)) : Bool :=
  entries.all fun p => Logkeeper.Catalog.CutView.admitted ⟨p.2, p.1, p.1⟩

/-- An expectation holds exactly when every epoch it names is the one observed. -/
theorem allFresh_iff (entries : List (Nat × Nat)) :
    allFresh entries = true ↔ ∀ p ∈ entries, p.2 = p.1 := by
  unfold allFresh
  rw [List.all_eq_true]
  constructor
  · intro h p hp
    exact (epoch_view_iff p.2 p.1).mp (h p hp)
  · intro h p hp
    exact (epoch_view_iff p.2 p.1).mpr (h p hp)

/-- Once the checked coordinates resolve, each changed index is determined
by the aligned reply. Observe-only entries have no checked index.
The payload still carries their observations for later requests. -/
theorem changed_iff (entries : List (Nat × Nat)) (i : Fin entries.length) :
    Logkeeper.Catalog.CutView.admitted
      ⟨(entries.get i).2, (entries.get i).1, (entries.get i).1⟩ = false ↔
      (entries.get i).2 ≠ (entries.get i).1 := by
  change _ ↔ ¬ ((entries.get i).2 = (entries.get i).1)
  rw [← epoch_view_iff]
  cases Logkeeper.Catalog.CutView.admitted
    ⟨(entries.get i).2, (entries.get i).1, (entries.get i).1⟩ <;> decide

/-- Extensional uniqueness leaves no independent mask on the wire. -/
theorem changed_unique (entries : List (Nat × Nat)) (mask : Fin entries.length → Prop)
    (exactMask : ∀ i, mask i ↔ Logkeeper.Catalog.CutView.admitted
      ⟨(entries.get i).2, (entries.get i).1, (entries.get i).1⟩ = false) :
    mask = fun i => (entries.get i).2 ≠ (entries.get i).1 := by
  funext i
  exact propext ((exactMask i).trans (changed_iff entries i))

section Submit
open RTDB.Core.Resolve.Retained

variable {A K : Type}

/-- Checked coordinates only. The lookup is partial at the selected predecessor.
A missing domain, unsupported shape, exhausted coordinate or ancestor-dependent
erasure cannot furnish an equality. Observe-only payloads remain outside this
projection, which concerns permission to record, not refusal diagnostics. -/
def commitHit (atHead : K → Option Nat) (expected : List (K × Nat)) : Bool :=
  expected.all fun p => match atHead p.1 with
    | none => false
    | some n => Logkeeper.Catalog.CutView.admitted ⟨n, p.2, p.2⟩

theorem commitHit_iff (atHead : K → Option Nat) (expected : List (K × Nat)) :
    commitHit atHead expected = true ↔ ∀ p ∈ expected, atHead p.1 = some p.2 := by
  unfold commitHit
  rw [List.all_eq_true]
  constructor
  · intro pwise p mem
    have h := pwise p mem
    cases obs : atHead p.1 with
    | none => simp [obs] at h
    | some n =>
      rw [obs] at h
      exact congrArg some ((epoch_view_iff n p.2).mp h)
  · intro eq p mem
    rw [eq p mem]
    exact (epoch_view_iff p.2 p.2).mpr rfl

/-- Specialize the existing ordered turn's fresh result, leaving the slot,
pending set, receipt read, clock and window untouched. This is the recording
projection of retry_transaction / require_fresh_premises and
submit_ordered_with_epochs. A refusal here contributes no transaction. -/
def withEpochs (t : Turn A) (lookup : Predecessor → K → Option Nat)
    (expected : List (K × Nat)) : Turn A :=
  { t with result := if commitHit (lookup t.predecessor) expected then t.result else none }

theorem commit_append_iff (s : State A) (t : Turn A) (tx : Tx A)
    (lookup : Predecessor → K → Option Nat) (expected : List (K × Nat)) :
    judge s (withEpochs t lookup expected) = .append tx ↔
      judge s t = .append tx ∧ ∀ p ∈ expected, lookup t.predecessor p.1 = some p.2 := by
  rw [← commitHit_iff]
  cases hit : commitHit (lookup t.predecessor) expected with
  | true => simp [withEpochs, hit]
  | false =>
    constructor
    · intro made
      have result := (judge_append _ _ _ made).2.2.2.2.2.1
      simp [withEpochs, hit] at result
    · simp

/-- Recover both the bounded fresh slot and the exact prefetch cut from
an append. No client-supplied claim of absence or freshness is needed. -/
theorem commit_predecessor (s : State A) (t : Turn A) (tx : Tx A)
    (lookup : Predecessor → K → Option Nat) (expected : List (K × Nat))
    (made : judge s (withEpochs t lookup expected) = .append tx) :
    freshAt s tx.request.slot tx.admittedAt t.window ∧
    ∃ r, t.reads = some r ∧ r.slot = tx.request.slot ∧ r.cut = t.predecessor ∧
      ∀ p ∈ expected, lookup r.cut p.1 = some p.2 := by
  obtain ⟨issued, hit⟩ := (commit_append_iff s t tx lookup expected).mp made
  obtain ⟨r, reads, cut, slot, _⟩ := ordered_read s t tx issued
  refine ⟨(judge_append s t tx issued).2.2.2.2.2.2.2.2, r, reads, slot, cut, ?_⟩
  rw [cut]
  exact hit

theorem commit_join (s : State A) (t : Turn A) (lookup : Predecessor → K → Option Nat)
    (expected : List (K × Nat)) (pending : t.request.slot ∈ t.pending) :
    judge s (withEpochs t lookup expected) = .join := by
  have wait : t.pending.any (joins t.request.slot) = true :=
    List.any_eq_true.mpr ⟨t.request.slot, pending, by simp [joins]⟩
  simp [judge, withEpochs, wait]

/-- After settlement even unavailable epoch coordinates leave an exact
live retry's original answer unchanged. Disclosure remains a later check. -/
theorem commit_replay (s : State A) (first retry : Turn A) (tx : Tx A)
    (lookup : Predecessor → K → Option Nat) (expected : List (K × Nat))
    (made : judge s first = .append tx) (same : retry.request = tx.request)
    (clear : retry.pending.any (joins retry.request.slot) = false)
    (ready : retry.ready (step s (.tx tx)) = true)
    (live : lapsed s.floor tx.request.slot tx.time retry.retention = false) :
    judge (step s (.tx tx)) (withEpochs retry lookup expected) = .answer (.original tx.pos tx.decision) := by
  have freshSlot := (judge_append s first tx made).2.2.2.2.2.2.2.2
  have prior := «exact» s tx retry.retention freshSlot.1 live
  rw [← same] at prior
  have usable : (withEpochs retry lookup expected).ready (step s (.tx tx)) = true := ready
  unfold judge
  rw [usable]
  simp [withEpochs, clear, prior]

theorem staged_and_partial_distinguish :
    commitHit (fun _ : Nat => some 1) [(0, 1)] = true ∧
    commitHit (fun _ : Nat => some 2) [(0, 1)] = false ∧
    commitHit (fun k : Nat => if k = 0 then some 1 else none) [(0, 1), (1, 0)] = false ∧
    commitHit (fun k : Nat => if k = 0 then some 1 else none) [(0, 1)] = true := by
  decide

end Submit

end RTDB.Read.EpochView
