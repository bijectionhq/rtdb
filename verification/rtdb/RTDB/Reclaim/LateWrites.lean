import Std

set_option autoImplicit false

namespace RTDB.Reclaim.LateWrites

inductive Owner where
  | writer
  | erase
  | tail

inductive Action (R : Type) where
  | release
  | hold (ring : Option R)
  | destroy (ring : R)

def claim {R : Type} (owner : Owner) (ring : Option R) (closed : Bool) : Action R :=
  match owner with
  | .writer => match ring with
    | none => .release
    | some id => .destroy id
  | .erase => if closed then .release else .hold ring
  | .tail => .release

/-- Only writers can send a ring to destruction.
An erase that can still write protects its exact ring, even if a writer named it too. -/
theorem ring_custody {R : Type} (owner : Owner) (ring : Option R) (closed : Bool) (id : R) :
    (claim owner ring closed = .destroy id ↔ owner = .writer ∧ ring = some id) ∧
    (claim owner ring closed = .hold (some id) ↔ owner = .erase ∧ closed = false ∧ ring = some id) := by
  cases owner <;> cases ring <;> cases closed <;> simp [claim]

inductive Report (E : Type) where
  | failed (reason : E)
  | damaged
  | destroyed

def report {E : Type} (failed : Option E) (damaged : Bool) : Report E :=
  match failed with
  | some reason => .failed reason
  | none => if damaged then .damaged else .destroyed

inductive Home where
  | live
  | retired
  | behind
  | absent

inductive Cut where
  | none
  | object
  | family

def Gone (cut : Cut) (home : Home) : Prop :=
  cut = .family ∨ home = .retired ∨ (cut = .object ∧ home = .live)

inductive First where
  | done
  | puncture
  | retry

def beforeCut : Home → First
  | .retired => .done
  | .live => .puncture
  | .behind | .absent => .retry

def recover {E : Type} (error : E) (retired : Option Bool) : Except E Unit :=
  match retired with
  | some true => .ok ()
  | _ => .error error

def Settled {E : Type} (first last : Home) (cut : Except E Unit) (family : Option Bool) : Prop :=
  match beforeCut first with
  | .done => True
  | .retry => False
  | .puncture => match cut with
    | .ok _ => Gone .object last
    | .error e => recover e family = .ok ()

/-- A live key needs evidence after the cut.
A failed cut can use only a positive answer from that key's family. -/
theorem settled_iff {E : Type} (first last : Home) (cut : Except E Unit) (family : Option Bool) :
    Settled first last cut family ↔ first = .retired ∨
      (first = .live ∧ match cut with
        | .ok _ => last = .retired ∨ last = .live
        | .error _ => family = some true) := by
  cases first with
  | retired | behind | absent => simp [Settled, beforeCut]
  | live =>
    cases cut with
    | ok => simp [Settled, beforeCut, Gone]
    | error =>
      cases family with
      | none => simp [Settled, beforeCut, recover]
      | some answer => cases answer <;> simp [Settled, beforeCut, recover]

/-- The scan must record every unsettled key as either a failed operation or a damaged address. -/
theorem destroyed_needs_every_key {I E : Type} (first last : I → Home)
    (cut : I → Except E Unit) (family : I → Option Bool) {failed : Option E} {damaged : Bool}
    (recorded : ∀ i, ¬ Settled (first i) (last i) (cut i) (family i) → failed ≠ none ∨ damaged = true)
    (done : report failed damaged = .destroyed) :
    ∀ i, first i = .retired ∨ (first i = .live ∧ match cut i with
      | .ok _ => last i = .retired ∨ last i = .live
      | .error _ => family i = some true) := by
  have clear : failed = none ∧ damaged = false := by
    cases failed <;> cases damaged <;> simp_all [report]
  intro i
  apply (settled_iff (first i) (last i) (cut i) (family i)).mp
  apply Classical.byContradiction
  intro refused
  rcases recorded i refused with err | damage
  · exact err clear.1
  · exact Bool.noConfusion (damage.symm.trans clear.2)

inductive Probe where
  | uploaded
  | missing
  | punctured
  | present

inductive Evidence where
  | absent
  | relinquished
  | lost
  | unclaimed

def nameDecision (probe : Probe) (opens : Bool) : Evidence :=
  match probe with
  | .uploaded | .punctured => .relinquished
  | .missing => if opens then .lost else .absent
  | .present => .unclaimed

theorem other_names_cannot_open (probe : Probe) (opens : Bool)
    (other : probe ≠ .uploaded) (intact : probe ≠ .punctured)
    (judged : nameDecision probe opens = .absent ∨ nameDecision probe opens = .relinquished) :
    probe = .missing ∧ opens = false := by
  cases probe <;> cases opens <;> simp_all [nameDecision]

end RTDB.Reclaim.LateWrites
