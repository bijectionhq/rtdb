import RTDB.Log.Contract
import Logkeeper.PublicReads

set_option autoImplicit false

/-!
# Public reads around a restore that publishes

`PrivateView` gives such a restore two executions: `v`, whose register is the working head, and `o`, that of
everybody else, whose register stays the parked base. The publication puts the working head into the public
register. So `o` is the public execution before the publication and `v` is the public one from there on. A read is
of the execution that is public when it answers (`Read`).

| Question | Theorem |
| --- | --- |
| What can a reader see while the restore works? | `while_private`: nothing past the parked base, and exactly its end if the read began after the claim. `base_only`: every admitted record is in the parked image |
| What does a reader see after the publication? | `after_publication`: a read that begins then answers at or past the end that was published. `published_cold`: the history of a parked publication |
| Does a read ever go back? | `reads_in_order`: no |

Logkeeper's `PublicReads` orders the reads of one execution. What RTDB shows a reader beside that register is RTDB's,
so the laws of the two executions are proved here. The theorems say what an answer is, not that one comes.

## Premises

* `Published.base`: no public head write lands between the claim and the publication. `PublishedRestore.published`
  derives it from the rule of that object.
* `Published.before`: before the claim nothing was private, so both executions have the same events.
* `Published.parked`: the view starts from the same parked head.
* That a move of the view is `Event.rest` for everybody else (`PrivateView.rest_of_private`) is part of saying that
  `o` is an execution.
* That the head which the publication writes is the working head of `v` at that instant.

Lean was not run on this file.
-/

namespace RTDB.System.PublicView

open _root_.Logkeeper
open _root_.Logkeeper.Ideal
open _root_.Logkeeper.ReplacedWriter
open _root_.Logkeeper.NativeRun (Ledger Built Native)
open _root_.Logkeeper.AcknowledgedRecord (answered_past parked_reaches)
open _root_.Logkeeper.PublicReads (history_kept parked_end at_most at_least in_order)

set_option linter.unusedSectionVars false
variable {K W R D X : Type} [DecidableEq K] {H : ChainHash D R} {d0 : D}

/-- A restore that claimed its view at `claim` over the head parked at `through` and published at `pub`. `v` is the
execution of the view, and `o` that of everybody else. -/
structure Published (o v : NativeRun.Trace K W R X) (claim pub through : Nat) (root : Nat → R) : Prop where
  order : claim ≤ pub
  base : ∀ i, claim ≤ i → i ≤ pub → (o.state i).head = .cold through root
  parked : (v.state claim).head = .cold through root
  before : ∀ i, i < claim → v.event i = o.event i

/-- A public read: round `q` began at `a` and answered `x` at `e`. -/
inductive Read (o v : NativeRun.Trace K W R X) (pub a e q x : Nat) : Prop
  /-- It answered before the publication, from what was public then. -/
  | old (early : e < pub) (began : a < e) (asked : o.event a = .ask q) (answer : o.event e = .answer q x)
  /-- It answered from the published head. -/
  | new (late : pub ≤ e) (began : a < e) (asked : v.event a = .ask q) (answer : v.event e = .answer q x)

section
variable {o v : NativeRun.Trace K W R X} {A G : Nat → Ledger K R X}
  {claim pub through m n : Nat} {root : Nat → R}

/-- **While the restore works, a reader sees the parked base.** Whatever answers before the publication is at or
below its end, and a read that began after the claim answers exactly there. -/
theorem while_private (over : Published o v claim pub through root) (hash : ChainInjective H)
    (native : Native H d0 o) (b : Built H d0 o m A) (length : m ≤ o.length) (reaches : pub ≤ m)
    {a e q x : Nat} (early : e < pub) (began : a < e) (asked : o.event a = .ask q)
    (answer : o.event e = .answer q x) : x ≤ through ∧ (claim ≤ a → x = through) := by
  have below : x ≤ through := at_most hash native b (Nat.le_of_lt early) reaches (by omega) answer
    (over.base pub over.order (Nat.le_refl _))
  refine ⟨below, fun late => ?_⟩
  have head := over.base a late (by omega)
  have above := (at_least hash native b length (Nat.le_refl a) began (by omega) asked answer).2
    (fun final => by rw [head] at final; cases final)
  rw [parked_end hash b (by omega) head] at above
  exact Nat.le_antisymm below above

/-- **No record of the restore is public before the publication.** Each position that a quorum admitted on a
segment which the public register had named is in the parked image, with the same record. -/
theorem base_only (over : Published o v claim pub through root) (hash : ChainInjective H)
    (b : Built H d0 o m A) (reaches : pub ≤ m) {i T time q : Nat} (low : claim ≤ i) (high : i ≤ pub)
    (installed : (inRun o A i).installed T = some time) (admitted : Committed (o.state i) T q) (positive : 0 < q) :
    q ≤ through ∧ root q = (o.state i).log T q := by
  have reach := b.reachable (i := i) (by omega)
  have inv := reachable_inv hash reach
  have parked : (inRun o A i).head = .cold through root := over.base i low high
  have ok := inv.head_ok
  unfold HeadOk at ok
  rw [parked] at ok
  obtain ⟨_, image, closed⟩ := ok
  obtain ⟨sr, ended⟩ := closed T time installed
  have within : q ≤ through := parked_reaches hash reach installed admitted parked
  have agrees := (inv.history_agree ended).1 q positive (inv.committed_le_E ended admitted)
  have began : history (inRun o A i) = (inRun o A i).hist := by
    unfold history
    rw [parked]
  rw [began] at agrees
  exact ⟨within, (image q positive within).trans agrees⟩

/-- **After the publication no read answers from the state before it.** A read that begins then answers at or past
the end of the published head, and past each position that a quorum had admitted on a segment of the view. -/
theorem after_publication (over : Published o v claim pub through root) (hash : ChainInjective H)
    (native : Native H d0 v) (b : Built H d0 v n G) (length : n ≤ v.length) (live : (v.state pub).head ≠ .done)
    {a e q x : Nat} (late : pub ≤ a) (began : a < e) (last : e < n) (asked : v.event a = .ask q)
    (answer : v.event e = .answer q x) :
    through ≤ (v.state pub).frontier ∧ (v.state pub).frontier ≤ x ∧
      ∀ S time p, (inRun v G pub).installed S = some time → Committed (v.state pub) S p → p ≤ x := by
  have order := over.order
  have grows : (v.state claim).frontier ≤ (v.state pub).frontier :=
    (history_kept hash (b.reachable (i := claim) (by omega)) (b.between order (by omega))).1
  rw [parked_end hash b (by omega) over.parked] at grows
  exact ⟨grows, (at_least hash native b length late began last asked answer).2 live,
    fun S time p there admitted => answered_past hash native b length late began last asked answer there admitted⟩

/-- **What the publication of a parked head shows.** `image` is its image and `end_` its end. Every later state has
this history through `end_`, and through the end of the base it is the history that was public before. -/
theorem published_cold (over : Published o v claim pub through root) (hash : ChainInjective H)
    (b : Built H d0 v n G) {end_ : Nat} {image : Nat → R} (head : (v.state pub).head = .cold end_ image)
    {j : Nat} (later : pub ≤ j) (last : j ≤ n) :
    through ≤ end_ ∧ Agree image root through ∧ Agree (history (inRun v G j)) image end_ := by
  have order := over.order
  have here := b.reachable (i := pub) (by omega)
  have shown : ∀ {i c : Nat} {r : Nat → R}, i ≤ n → (v.state i).head = .cold c r →
      Agree r (history (inRun v G i)) c := by
    intro i c r inside cold
    have parked : (inRun v G i).head = .cold c r := cold
    have ok := (reachable_inv hash (b.reachable inside)).head_ok
    unfold HeadOk at ok
    rw [parked] at ok
    unfold history
    rw [parked]
    exact ok.2.1
  obtain ⟨grows, same⟩ := history_kept hash (b.reachable (i := claim) (by omega))
    (b.between (j := pub) order (by omega))
  have start : (inRun v G claim).frontier = through := parked_end hash b (by omega) over.parked
  have stop : (inRun v G pub).frontier = end_ := parked_end hash b (by omega) head
  rw [start] at grows same
  rw [stop] at grows
  have kept := (history_kept hash here (b.between later last)).2
  rw [stop] at kept
  exact ⟨grows, ((shown (by omega) head).mono grows).trans (same.trans (shown (by omega) over.parked).symm),
    kept.trans (shown (by omega) head).symm⟩

/-- **No public read goes back.** The second read begins after the first one answered. Then it does not answer below
it, whether they are before the claim, in the restore, after the publication, or across any of these. -/
theorem reads_in_order (over : Published o v claim pub through root) (hash : ChainInjective H)
    (public_ : Native H d0 o) (view : Native H d0 v) (bo : Built H d0 o m A) (bv : Built H d0 v n G)
    (lo : m ≤ o.length) (lv : n ≤ v.length) (reaches : pub ≤ m)
    {a₁ e₁ q₁ x₁ a₂ e₂ q₂ x₂ : Nat} (one : Read o v pub a₁ e₁ q₁ x₁) (two : Read o v pub a₂ e₂ q₂ x₂)
    (after : e₁ < a₂) (last : e₂ < n) : x₁ ≤ x₂ := by
  have order := over.order
  cases one with
  | old early began asked answer =>
    cases two with
    | old early' began' asked' answer' =>
      exact in_order hash public_ bo lo after began' (by omega) answer asked' answer'
    | new late began' asked' answer' =>
      by_cases inside : claim ≤ a₂
      · have below := (while_private over hash public_ bo lo reaches early began asked answer).1
        have above := (at_least hash view bv lv inside began' last asked' answer').2
          (fun final => by rw [over.parked] at final; cases final)
        rw [parked_end hash bv (by omega) over.parked] at above
        exact Nat.le_trans below above
      · -- Both began before the claim, when the two executions were one.
        have same : v.event e₁ = .answer q₁ x₁ := (over.before e₁ (by omega)).trans answer
        exact in_order hash view bv lv after began' last same asked' answer'
  | new late began asked answer =>
    cases two with
    | old early' began' _ _ => omega
    | new _ began' asked' answer' => exact in_order hash view bv lv after began' last answer asked' answer'

end

end RTDB.System.PublicView
