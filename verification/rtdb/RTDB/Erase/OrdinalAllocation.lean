set_option autoImplicit false

/-!
Ordinal allocation on a shared keyring (RTDB Phase 21 lane 14, census K2).

A compartment keyring is shared: every publication of a compartment seals its cold runs under one keyring,
each run under its own ordinal (its GGM object subtree). Two units sealed under one ordinal share their page
keys, so puncturing one destroys the other. Before lane 14 each `PublicationKeys` allocated ordinals in memory
and the next publication inferred the ordinals already used from the names the keyring held
(`adopt_existing_ordinals`), but names are written only at `publish`, so a publication that sealed a run and
died before `publish`, or one running concurrently, left an ordinal used but unnamed: two owners of one
invariant. Now the keyring is the one owner: `UnitKeyrings::reserve_ordinal` names the ordinal in the key home
by compare-and-set before the unit is sealed under it.

Code map: `reserve` is `UnitKeyrings::reserve_ordinal` (`Keyrings::update_in_step`, whose compare-and-set
reapplies the change to the base that won); `seal` is `UnitStore` sealing under `PublicationKeys::assign`'s
seal; `sealUnreserved` is the deleted allocation from the in-memory list and a snapshot of the names;
`publish` is `PublicationKeys::publish`.
-/

namespace RTDB.Erase.OrdinalAllocation

/-- A shared keyring's names (ordinal to object name) and the units sealed under it, by ordinal and name. -/
structure State (N : Type) where
  names : Nat → Option N
  sealed : List (Nat × N)

def setName {N : Type} (names : Nat → Option N) (o : Nat) (n : N) : Nat → Option N :=
  fun j => if j = o then some n else names j

theorem setName_ne {N : Type} {names : Nat → Option N} {o j : Nat} {n : N} (h : j ≠ o) :
    setName names o n j = names j := by
  unfold setName
  rw [ite_eq_right h]

/-- The revisions the control separates. -/
inductive Revision where
  /-- Before lane 14: ordinals inferred from the names a snapshot of the keyring held. -/
  | inferred
  /-- Lane 14: ordinals reserved in the keyring before sealing. -/
  | reserved
  deriving DecidableEq

inductive Step {N : Type} (rev : Revision) : State N → State N → Prop where
  /-- A compare-and-set on the keyring names a free ordinal for `n`. -/
  | reserve (s : State N) (o : Nat) (n : N) (free : s.names o = none) (h : rev = .reserved) :
      Step rev s { s with names := setName s.names o n }
  /-- A unit is sealed under the ordinal the keyring reserved for it. -/
  | seal (s : State N) (o : Nat) (n : N) (reserved : s.names o = some n) (h : rev = .reserved) :
      Step rev s { s with sealed := (o, n) :: s.sealed }
  /-- A unit is sealed under an ordinal a snapshot of the names showed free, writing nothing. -/
  | sealUnreserved (s : State N) (o : Nat) (n : N) (free : s.names o = none) (h : rev = .inferred) :
      Step rev s { s with sealed := (o, n) :: s.sealed }
  /-- A publication names a unit it sealed. -/
  | publish (s : State N) (o : Nat) (n : N) (mem : (o, n) ∈ s.sealed) (free : s.names o = none) :
      Step rev s { s with names := setName s.names o n }

inductive Reachable {N : Type} (rev : Revision) : State N → Prop where
  | init : Reachable rev ⟨fun _ => none, []⟩
  | step {s t : State N} : Reachable rev s → Step rev s t → Reachable rev t

/-- Every sealed unit's ordinal is named, for that unit, by the keyring. -/
def Inv {N : Type} (s : State N) : Prop :=
  ∀ o n, (o, n) ∈ s.sealed → s.names o = some n

/-- No two units are sealed under one ordinal. -/
def Distinct {N : Type} (s : State N) : Prop :=
  ∀ o n m, (o, n) ∈ s.sealed → (o, m) ∈ s.sealed → n = m

theorem step_inv {N : Type} {s t : State N} (inv : Inv s) (step : Step .reserved s t) : Inv t := by
  cases step with
  | reserve o n free _ =>
    intro p m hm
    have hp : p ≠ o := by
      intro e
      rw [e] at hm
      have named := inv o m hm
      rw [free] at named
      cases named
    show setName s.names o n p = some m
    rw [setName_ne hp]
    exact inv p m hm
  | «seal» o n reserved _ =>
    intro p m hm
    have hm' : (p, m) ∈ (o, n) :: s.sealed := hm
    rcases List.mem_cons.mp hm' with e | e
    · cases e
      exact reserved
    · exact inv p m e
  | sealUnreserved _ _ _ h => cases h
  | publish o n _ free =>
    intro p m hm
    have hp : p ≠ o := by
      intro e
      rw [e] at hm
      have named := inv o m hm
      rw [free] at named
      cases named
    show setName s.names o n p = some m
    rw [setName_ne hp]
    exact inv p m hm

theorem reachable_inv {N : Type} {s : State N} (h : Reachable .reserved s) : Inv s := by
  induction h with
  | init =>
    intro _ _ hm
    simp at hm
  | @step _ _ _ st ih => exact step_inv ih st

/-- Census K2. On every interleaving of reservations, seals and publications, crashed and concurrent ones
included, no two units are sealed under one ordinal of a shared keyring. -/
theorem reserved_ordinals_are_distinct {N : Type} {s : State N} (h : Reachable .reserved s) : Distinct s := by
  intro o n m hn hm
  have a := reachable_inv h o n hn
  have b := reachable_inv h o m hm
  rw [a] at b
  exact Option.some.inj b

section Controls

/-- The history the inferred allocation admits: one publication seals a run under ordinal 0 and dies before
`publish`; the next reads no name at 0 and seals another run there. Rejected by lane 14's parent. -/
theorem inferred_ordinals_collide : ∃ s : State Bool, Reachable .inferred s ∧ ¬ Distinct s := by
  have r1 := Reachable.step (Reachable.init (rev := .inferred) (N := Bool)) (Step.sealUnreserved _ 0 true rfl rfl)
  have r2 := Reachable.step r1 (Step.sealUnreserved _ 0 false rfl rfl)
  refine ⟨_, r2, ?_⟩
  intro distinct
  exact absurd (distinct 0 true false (by decide) (by decide)) (by decide)

end Controls

end RTDB.Erase.OrdinalAllocation
