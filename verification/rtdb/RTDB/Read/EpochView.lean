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
  epoch read is the expected one (`read_admitted`, `read_isSome_iff`);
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

/-- **Freshness is one composition**: a read is fresh exactly when the history
view admits its cut and the epoch it reads there is the expected one. -/
theorem fresh_iff {E : Type} (F : Logkeeper.Fold.Fold E Nat) (at_ : E → Nat)
    (v : Logkeeper.Catalog.CutView.View) (e : Nat) (s : List E) :
    fresh F at_ v e s = true ↔ (v.floor ≤ v.cut ∧ v.cut ≤ v.head) ∧ F.readCut at_ v.cut s = e := by
  by_cases adm : v.floor ≤ v.cut ∧ v.cut ≤ v.head
  · have hr := Logkeeper.Catalog.CutView.read_admitted F at_ v s adm.1 adm.2
    unfold fresh
    rw [hr]
    exact (epoch_view_iff (F.readCut at_ v.cut s) e).trans ⟨fun h => ⟨adm, h⟩, fun h => h.2⟩
  · have hn : Logkeeper.Catalog.CutView.read F at_ v s = none := by
      cases hr : Logkeeper.Catalog.CutView.read F at_ v s with
      | none => rfl
      | some _ => exact absurd ((Logkeeper.Catalog.CutView.read_isSome_iff F at_ v s).mp (by simp [hr])) adm
    unfold fresh
    rw [hn]
    exact ⟨fun h => absurd h Bool.false_ne_true, fun h => absurd h.1 adm⟩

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

end RTDB.Read.EpochView
