import Logkeeper.Catalog
import RTDB.Read.CutView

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
  shape), as `StructuralEpochs::check` refuses when any entry differs.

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

end RTDB.Read.EpochView
