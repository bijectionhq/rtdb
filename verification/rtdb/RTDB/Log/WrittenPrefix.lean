import RTDB.Log.Logkeeper

set_option autoImplicit false

/-!
# From one check at each append to the whole log

A writer checks a record when it appends it. The laws speak of the installed history and of every installed
segment. `kept` carries a property of log prefixes from the one to the other. It asks for four things:
an empty prefix has the property, a shorter prefix keeps it, it depends only on the records, and each
written position extends it (`Extends`).

`Extends` is read in one state, not at each step. A written position never changes
(`Step.keeps_written`), so what a writer checked against its log at the time is still a fact about the
first positions of that log. Seals, wakes, terminal cuts and declared losses are steps of the induction, so
a writer replacement needs no premise.

Every log is born empty, that of a fork child too, so `Extends` speaks only of records that this database wrote.
The records of an ancestor are in the image that the child was born on, and this file says nothing of them.

Lean was not run on this file.
-/

namespace RTDB.Log.WrittenPrefix

open _root_.Logkeeper.Ideal
open RTDB.Log.Logkeeper (journalCovered)

variable {W R D X : Type} {H : ChainHash D R} {d0 : D}

/-- A property of the first `n` records of a log. -/
structure Prefixed (G : (Nat → R) → Nat → Prop) : Prop where
  empty : ∀ f, G f 0
  shorter : ∀ {f : Nat → R} {n m : Nat}, G f n → m ≤ n → G f m
  agrees : ∀ {f g : Nat → R} {n : Nat}, Agree f g n → G g n → G f n

/-- Each position that a segment's own writer wrote extends the property. -/
def Extends (G : (Nat → R) → Nat → Prop) (s : Sys Nat W R X) : Prop :=
  ∀ S g, s.gen S = some g → ∀ p, g.base ≤ p → p ≤ s.wlen S → G (s.log S) (p - 1) → G (s.log S) p

/-- What the steps preserve. -/
structure Kept (G : (Nat → R) → Nat → Prop) (s : Sys Nat W R X) : Prop where
  writers : ∀ S t, s.installed S = some t → G (s.log S) (s.wlen S)
  past : G s.hist s.frontier
  /-- Nobody writes to a segment before it is installed. -/
  idle : ∀ S g, s.gen S = some g → s.installed S = none → s.wlen S = g.base - 1

variable {G : (Nat → R) → Nat → Prop}

/-- A segment installed at the frontier starts as a copy of the history. -/
theorem fresh_segment (shape : Prefixed G) {s : Sys Nat W R X} (inv : Inv s) {S : Nat}
    (hot : s.head = .hot S) (past : G s.hist s.frontier)
    (start : ∀ g, s.gen S = some g → s.wlen S = g.base - 1) : G (s.log S) (s.wlen S) := by
  have ok := inv.head_ok
  unfold HeadOk at ok
  rw [hot] at ok
  obtain ⟨-, -, ⟨g, gen, base⟩, agree⟩ := ok
  have size : s.wlen S = s.frontier := by
    rw [start g gen, base]
    exact Nat.add_sub_cancel _ _
  rw [size]
  exact shape.agrees agree past

theorem Kept.step (shape : Prefixed G) {s t : Sys Nat W R X} (kept : Kept G s) (before : Inv s)
    (after : Inv t) (step : Step H d0 s t)
    (extend : ∀ S τ, s.installed S = some τ → t.wlen S = s.wlen S + 1 →
      Agree (t.log S) (s.log S) (s.wlen S) → G (s.log S) (s.wlen S) →
      G (t.log S) (s.wlen S + 1)) : Kept G t := by
  cases step with
  | genesis S g pre undeclared _ =>
    refine ⟨fun T τ installed => ?_, kept.past, fun T g' gen free => ?_⟩
    · have other : T ≠ S := by
        intro same
        subst same
        obtain ⟨_, declared⟩ := before.inst_gen T τ installed
        rw [undeclared] at declared
        cases declared
      show G (upd s.log S pre T) (upd s.wlen S (g.base - 1) T)
      rw [upd_apply, upd_apply, ite_eq_right other, ite_eq_right other]
      exact kept.writers T τ installed
    · have gen : upd s.gen S (some g) T = some g' := gen
      show upd s.wlen S (g.base - 1) T = g'.base - 1
      rw [upd_apply] at gen ⊢
      by_cases same : T = S
      · rw [ite_eq_left same] at gen ⊢
        rw [Option.some.inj gen]
      · rw [ite_eq_right same] at gen ⊢
        exact kept.idle T g' gen free
  | write S r g τ gen installed fits =>
    refine ⟨fun T τ' there => ?_, kept.past, fun T g' gen' free => ?_⟩
    · by_cases same : T = S
      · subst same
        have longer : upd s.wlen T (s.wlen T + 1) T = s.wlen T + 1 := upd_same _ _ _
        show G (fun p => if T = T ∧ p = s.wlen T + 1 then r else s.log T p)
          (upd s.wlen T (s.wlen T + 1) T)
        rw [longer]
        refine extend T τ installed longer (fun p _ within => ?_) (kept.writers T τ installed)
        show (if T = T ∧ p = s.wlen T + 1 then r else s.log T p) = s.log T p
        refine ite_eq_right fun both => ?_
        have at_ : p = s.wlen T + 1 := both.2
        omega
      · show G (fun p => if T = S ∧ p = s.wlen S + 1 then r else s.log T p)
          (upd s.wlen S (s.wlen S + 1) T)
        have log : (fun p => if T = S ∧ p = s.wlen S + 1 then r else s.log T p) = s.log T :=
          funext fun p => ite_eq_right fun both => same both.1
        rw [log, upd_apply, ite_eq_right same]
        exact kept.writers T τ' there
    · have other : T ≠ S := by
        intro same
        subst same
        have free : s.installed T = none := free
        rw [installed] at free
        cases free
      show upd s.wlen S (s.wlen S + 1) T = g'.base - 1
      rw [upd_apply, ite_eq_right other]
      exact kept.idle T g' gen' free
  | sealTo S F cut next destination hot _ _ ok _ =>
    have current := before.head_ok
    unfold HeadOk at current
    rw [hot] at current
    obtain ⟨⟨τ, installed⟩, -, ⟨g, gen, -⟩, -⟩ := current
    have inside : cut ≤ s.wlen S :=
      (after.sealed_shape S ⟨cut, F, s.now⟩ g (upd_same _ _ _) gen).2.1
    have past : G (s.log S) cut := shape.shorter (kept.writers S τ installed) inside
    cases next with
    | hot T =>
      obtain ⟨_, _, _, free, _⟩ := ok
      refine ⟨fun T' τ' there => ?_, past, fun T' g' gen' vacant => ?_⟩
      · by_cases same : T' = T
        · subst same
          exact fresh_segment shape after rfl past fun g' gen' => kept.idle T' g' gen' free
        · have there : upd s.installed T (some s.now) T' = some τ' := there
          rw [upd_apply, ite_eq_right same] at there
          exact kept.writers T' τ' there
      · have vacant : upd s.installed T (some s.now) T' = none := vacant
        rw [upd_apply] at vacant
        split at vacant
        · cases vacant
        · exact kept.idle T' g' gen' vacant
    | cold root => exact ⟨kept.writers, past, kept.idle⟩
    | done expected => exact ⟨kept.writers, past, kept.idle⟩
  | endCold through root next parked _ =>
    have current := before.head_ok
    unfold HeadOk at current
    rw [parked] at current
    have same : through = s.frontier := current.1
    refine ⟨kept.writers, ?_, kept.idle⟩
    show G s.hist through
    rw [same]
    exact kept.past
  | wake T through root g parked gen base free _ _ =>
    refine ⟨fun T' τ' there => ?_, kept.past, fun T' g' gen' vacant => ?_⟩
    · by_cases same : T' = T
      · subst same
        exact fresh_segment shape after rfl kept.past fun g' gen' => kept.idle T' g' gen' free
      · have there : upd s.installed T (some s.now) T' = some τ' := there
        rw [upd_apply, ite_eq_right same] at there
        exact kept.writers T' τ' there
    · have vacant : upd s.installed T (some s.now) T' = none := vacant
      rw [upd_apply] at vacant
      split at vacant
      · cases vacant
      · exact kept.idle T' g' gen' vacant
  | declareLoss S g c hot _ _ _ _ _ =>
    have current := before.head_ok
    unfold HeadOk at current
    rw [hot] at current
    obtain ⟨⟨τ, installed⟩, -⟩ := current
    obtain ⟨-, -, -, -, -, -, -, -, inside⟩ := after.lost_ok S _ (upd_same _ _ _)
    exact ⟨kept.writers, shape.shorter (kept.writers S τ installed) inside, kept.idle⟩
  | _ => exact ⟨kept.writers, kept.past, kept.idle⟩

/-- What holds of the written positions of a later state holds of those of an earlier one. -/
theorem Extends.earlier (shape : Prefixed G) {s t : Sys Nat W R X} (step : Step H d0 s t)
    (every : Extends G t) : Extends G s := by
  intro S g gen p low high prior
  have same : Agree (t.log S) (s.log S) p := fun q _ le =>
    (step.keeps_written gen (Nat.le_trans le high)).1
  exact shape.agrees same.symm (every S g (step.keeps_genesis gen) p low
    (step.keeps_written gen high).2 (shape.agrees (same.mono (Nat.sub_le p 1)) prior))

/-- **What each written position extends, every log has**, and the history has it as well. -/
theorem kept (shape : Prefixed G) (inj : ChainInjective H) {t : Sys Nat W R X}
    (reach : Reachable H d0 t) : Extends G t → Kept G t := by
  induction reach with
  | init root log0 =>
    intro _
    refine ⟨fun S time installed => ?_, shape.empty _, fun S g gen => ?_⟩
    · cases (show (none : Option Nat) = some time from installed)
    · cases (show (none : Option (Genesis Nat W)) = some g from gen)
  | step past step ih =>
    intro every
    have inv := reachable_inv inj past
    refine (ih (every.earlier shape step)).step shape inv (reachable_inv inj (.step past step))
      step fun S τ installed longer same prior => ?_
    obtain ⟨g, gen⟩ := inv.inst_gen S τ installed
    have base := inv.wlen_base S g gen
    refine every S g (step.keeps_genesis gen) _ (by omega) (Nat.le_of_eq longer.symm) ?_
    rw [Nat.add_sub_cancel]
    exact shape.agrees same prior

/-- The history has the property up to each position that the journal covers. -/
theorem Kept.covered (shape : Prefixed G) {s : Sys Nat W R X} (kept : Kept G s) (inv : Inv s) {p : Nat}
    (reach : journalCovered s p) : G (history s) p := by
  have ok := inv.head_ok
  unfold HeadOk at ok
  unfold history
  cases head : s.head with
  | hot S =>
    rw [head] at ok
    obtain ⟨⟨τ, installed⟩, -, ⟨g, gen, base⟩, -⟩ := ok
    refine shape.shorter (kept.writers S τ installed) ?_
    rcases reach with below | ⟨T, hot, effective⟩
    · have start := inv.wlen_base S g gen
      omega
    · rw [head] at hot
      cases hot
      exact inv.effective_written effective
  | cold through root =>
    refine shape.shorter kept.past ?_
    rcases reach with below | ⟨T, hot, _⟩
    · exact below
    · rw [head] at hot
      cases hot
  | done =>
    refine shape.shorter kept.past ?_
    rcases reach with below | ⟨T, hot, _⟩
    · exact below
    · rw [head] at hot
      cases hot

#print axioms Kept.step
#print axioms kept
#print axioms Kept.covered

end RTDB.Log.WrittenPrefix
