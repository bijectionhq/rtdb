import Std

set_option autoImplicit false

/-!
# A refusal that says its exchange appended nothing

`Refusal.appended_nothing` (rust/proto/data/refusal.proto) is set from the exchange's `AppendMark`
(rust/crates/tx/src/adapter.rs). An exchange is one send of a keyed write. The writer decides an append before it issues
one, and it decides none for an exchange it has answered. A claim is an answer given while no append was decided.

* `claim_excludes_append`: a claiming exchange has no entry in the log, then or later.
* `first_send_settles`: when no other exchange used the key, the claim proves that the log never applies the key.
* `shared_key_may_apply`: the claim says nothing of another exchange, which can append before or after it.

That the marked exchange is answered, and not abandoned while its work is still with the writer, is the premise of
`Step.answer`. The adapter makes no claim for a cancelled call or a lost reply of a call it handed to a peer.
-/

namespace RTDB.Transaction.AppendedNothing

/-- The exchanges in the log, and what each has reached. -/
structure World where
  log : List Nat
  decided : Nat → Bool
  answered : Nat → Bool
  claimed : Nat → Bool

def World.start : World := ⟨[], fun _ => false, fun _ => false, fun _ => false⟩

def set (f : Nat → Bool) (e : Nat) (b : Bool) : Nat → Bool := fun x => if x = e then b else f x

inductive Step (w : World) : World → Prop
  | decide (e : Nat) (waiting : w.answered e = false) :
      Step w { w with decided := set w.decided e true }
  | append (e : Nat) (decided : w.decided e = true) :
      Step w { w with log := e :: w.log }
  | answer (e : Nat) (waiting : w.answered e = false) :
      Step w { w with answered := set w.answered e true, claimed := set w.claimed e (!w.decided e) }

inductive Reaches (w : World) : World → Prop
  | refl : Reaches w w
  | step {a b : World} (before : Reaches w a) (next : Step a b) : Reaches w b

def Sound (w : World) : Prop :=
  (∀ e, e ∈ w.log → w.decided e = true) ∧
  (∀ e, w.claimed e = true → w.answered e = true ∧ w.decided e = false)

theorem start_sound : Sound World.start := by
  constructor
  · intro e logged
    simp [World.start] at logged
  · intro e claim
    simp [World.start] at claim

theorem Step.sound {a b : World} (next : Step a b) (held : Sound a) : Sound b := by
  obtain ⟨logged, claims⟩ := held
  cases next with
  | decide e waiting =>
    refine ⟨fun x entry => ?_, fun x claim => ?_⟩
    · by_cases same : x = e
      · simp [set, same]
      · simpa [set, same] using logged x entry
    · have state := claims x claim
      by_cases same : x = e
      · rw [same, waiting] at state
        exact absurd state.1 (by decide)
      · simpa [set, same] using state
  | append e decided =>
    refine ⟨fun x entry => ?_, claims⟩
    rcases List.mem_cons.mp entry with same | entry
    · rw [same]
      exact decided
    · exact logged x entry
  | answer e waiting =>
    refine ⟨logged, fun x claim => ?_⟩
    by_cases same : x = e
    · have undecided : a.decided x = false := by simpa [set, same] using claim
      exact ⟨by simp [set, same], undecided⟩
    · have state := claims x (by simpa [set, same] using claim)
      exact ⟨by simpa [set, same] using state.1, state.2⟩

theorem Step.claim_lasts {a b : World} (next : Step a b) (held : Sound a) {e : Nat}
    (claim : a.claimed e = true) : b.claimed e = true := by
  cases next with
  | decide x waiting => exact claim
  | append x decided => exact claim
  | answer x waiting =>
    by_cases same : e = x
    · have answered := (held.2 e claim).1
      rw [same, waiting] at answered
      exact absurd answered (by decide)
    · simpa [set, same] using claim

theorem Reaches.sound {a b : World} (path : Reaches a b) (held : Sound a) : Sound b := by
  induction path with
  | refl => exact held
  | step _ next ih => exact next.sound ih

theorem Reaches.claim_lasts {a b : World} (path : Reaches a b) (held : Sound a) {e : Nat}
    (claim : a.claimed e = true) : b.claimed e = true := by
  induction path with
  | refl => exact claim
  | step before next ih => exact next.claim_lasts (before.sound held) ih

/-- An exchange that claimed to have appended nothing has no entry in any later log. -/
theorem claim_excludes_append {w later : World} (reached : Reaches World.start w) {e : Nat}
    (claim : w.claimed e = true) (path : Reaches w later) : e ∉ later.log := by
  intro entry
  have held := path.sound (reached.sound start_sound)
  have decided := held.1 e entry
  rw [(held.2 e (path.claim_lasts (reached.sound start_sound) claim)).2] at decided
  exact absurd decided (by decide)

/-- A caller whose exchange is the only one of its key concludes from the claim that the key never applied. -/
theorem first_send_settles {K : Type} (key : Nat → K) {w later : World} (reached : Reaches World.start w)
    {e : Nat} (claim : w.claimed e = true) (path : Reaches w later)
    (only : ∀ x, key x = key e → x = e) : ∀ x, x ∈ later.log → key x ≠ key e := by
  intro x entry sameKey
  rw [only x sameKey] at entry
  exact claim_excludes_append reached claim path entry

/-- Exchanges 0 and 1 may carry one key: 0 claims to have appended nothing and 1 applies. -/
theorem shared_key_may_apply :
    ∃ w, Reaches World.start w ∧ w.claimed 0 = true ∧ 1 ∈ w.log := by
  have refused : Reaches World.start _ := .step .refl (.answer 0 rfl)
  have decided : Reaches World.start _ := .step refused (.decide 1 rfl)
  exact ⟨_, .step decided (.append 1 rfl), rfl, by simp⟩

end RTDB.Transaction.AppendedNothing
