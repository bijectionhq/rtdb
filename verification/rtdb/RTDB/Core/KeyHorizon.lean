import RTDB.Core.Resolve

set_option autoImplicit false

/-!
# The horizon of a retry key and the history window of its database

A bounded key is admitted only if its horizon lies at most one hour and at most one history window ahead (`Retained.Turn.window`).
A pool therefore gives no database a window below that hour (`cell-registers/src/records/history_window.rs`, link area
`history_policy`). A database that kept a shorter window before that rule goes on with it, so `admit_key` still cuts at both
(`tx-contract/src/ledger/key_admission.rs`, link area `key_admission`).

| Key | Its row | Its answer | Afterwards |
|---|---|---|---|
| bounded | stays until a folded bound reaches the horizon | as long as the row | refused as expired without a row (`a_reached_key_is_never_decided`) |
| without a horizon | is never dropped | lapses after the retention, at most 24 hours or the history window | refused as expired, and never decided again (`an_occupied_key_is_never_decided`) |

What a caller may conclude from the refusal `expired`:

* It says nothing of what was decided before. The same refusal hides an applied write and a refused one
  (`an_expired_key_hides_its_decision`).
* If the bound of the head or the row of the key gave it, nothing is decided under the key from then on
  (`an_expired_key_is_closed`).
* If only the fresh sample of the writer has reached the horizon, not even that holds. The next writer can hold a weaker sample
  (`a_sample_closes_no_key`). A caller cannot tell the two apart, so for a bounded key the refusal settles nothing.

Lean was not run on this file.
-/

namespace RTDB.Core.KeyHorizon

open RTDB.Core.Resolve.Retained

/-- The longest horizon of a key, in microseconds. -/
def hour : Nat := 3600000000

/-- A database may be given this window. -/
def windowWithin (shortest longest window : Nat) : Prop := shortest ≤ window ∧ window ≤ longest

/-- A pool may have this default window and this longest one. `most` is what storage keeps. -/
def policyHolds (shortest most default longest : Nat) : Prop := windowWithin shortest longest default ∧ longest ≤ most

variable {A : Type}

/-- **A window that a pool lets a database have cuts no horizon.** -/
theorem a_set_window_leaves_the_hour {longest : Nat} (t : Turn A) (set : windowWithin hour longest t.historyWindow) :
    t.window = hour :=
  Nat.min_eq_left set.1

/-- So a key whose horizon lies at most one hour after the sample is never refused as too long. -/
theorem an_hour_is_admitted (s : State A) (t : Turn A) {longest : Nat} (set : windowWithin hour longest t.historyWindow)
    {h : Int} (bounded : t.request.slot.horizon = some h) (near : h - t.sample ≤ Int.ofNat hour) :
    checkWindow s t ≠ .tooLong := by
  have whole := a_set_window_leaves_the_hour t set
  have above : t.sample ≤ max t.sample (s.floor.getD t.sample) := Int.le_max_left _ _
  unfold checkWindow
  rw [bounded, whole]
  dsimp only
  split
  · exact fun other => by cases other
  · rw [ite_eq_right (by simp only [Time, Int.ofNat_eq_natCast] at *; omega)]
    exact fun other => by cases other

/-- `checkWindow` over its inputs alone. -/
def judged (horizon : Option Int) (sample : Int) (folded : Option Int) (cap : Nat) : WindowCheck :=
  match horizon with
  | none => .valid
  | some h =>
    let lower := max sample (folded.getD sample)
    if h ≤ lower then .expired
    else if Int.ofNat cap < h - lower then .tooLong
    else .valid

/-- What `admit_key` answers for a key that no receipt answers. -/
def admission (horizon : Option Int) (sample : Int) (folded : Option Int) (longest history : Nat) : WindowCheck :=
  judged horizon sample folded (min longest history)

/-- The order stamp supplies a logical clock only in the absence of both witnesses. -/
def localLower (stamp : Int) (folded incoming : Option Int) : Int :=
  match incoming with
  | none => folded.getD stamp
  | some sample => max sample (folded.getD sample)

/-- Once a witness exists, any two commit assignments give the same expiry verdict.
This covers an idle host clock and a sibling advancing the family clock. -/
theorem witnessed_expiry_ignores_order (a b : Int) (folded incoming horizon : Option Int)
    (physical : folded ≠ none ∨ incoming ≠ none) :
    reached (some (localLower a folded incoming)) horizon =
      reached (some (localLower b folded incoming)) horizon := by
  cases incoming <;> cases folded <;> simp_all [localLower]

/-- At the same sample the expiry branch of hosted admission agrees with local routing,
whether the local key is occupied or vacant. The upper window limit is a separate check. -/
theorem same_expiry_at_sample (stamp sample : Int) (folded horizon : Option Int) (cap history : Nat) :
    reached (some (localLower stamp folded (some sample))) horizon = true ↔
      admission horizon sample folded cap history = .expired := by
  cases horizon with
  | none => simp [reached, admission, judged]
  | some h =>
    by_cases closed : h ≤ max sample (folded.getD sample)
    · simp [localLower, reached, admission, judged, closed]
    · simp [localLower, reached, admission, judged, closed]
      <;> split <;> simp

/-- It is the check of the ordering turn. -/
theorem admission_is_the_check (s : State A) (t : Turn A) :
    checkWindow s t = admission t.request.slot.horizon t.sample s.floor hour t.historyWindow := by
  unfold checkWindow admission judged
  cases t.request.slot.horizon <;> rfl

/-- **The horizon of an admitted key lies past every bound, and at most one hour and one history window ahead.** -/
theorem an_admitted_horizon_is_inside_both (s : State A) (t : Turn A) {h : Int} (bounded : t.request.slot.horizon = some h)
    (ok : checkWindow s t = .valid) :
    max t.sample (s.floor.getD t.sample) < h ∧
      h - max t.sample (s.floor.getD t.sample) ≤ hour ∧
      h - max t.sample (s.floor.getD t.sample) ≤ t.historyWindow := by
  have first : t.window ≤ hour := Nat.min_le_left _ _
  have second : t.window ≤ t.historyWindow := Nat.min_le_right _ _
  unfold checkWindow at ok
  rw [bounded] at ok
  dsimp only at ok
  split at ok
  · cases ok
  · rename_i live
    split at ok
    · cases ok
    · rename_i near
      simp only [Time, Int.ofNat_eq_natCast] at live near ⊢
      omega

/-! ## A key is decided at most once -/

/-- **A key that holds a row is never decided**, whatever its horizon, the time and the retention are. A key without a horizon
holds its row for good. -/
theorem an_occupied_key_is_never_decided (s : State A) (t : Turn A) (used : (s.rows t.request.slot).isSome = true)
    (tx : Tx A) : judge s t ≠ .append tx := by
  intro made
  have empty := (miss_vacant _ _ _ ((judge_append_iff s t tx).mp made).2.2.1).2
  cases row : s.rows t.request.slot <;> simp [row] at used empty

/-- **Nor is one whose horizon a bound of the head has reached**, although its row may be gone. -/
theorem a_reached_key_is_never_decided (s : State A) (t : Turn A)
    (passed : reached s.floor t.request.slot.horizon = true) (tx : Tx A) : judge s t ≠ .append tx := by
  intro made
  have live := (miss_vacant _ _ _ ((judge_append_iff s t tx).mp made).2.2.1).1
  rw [passed] at live
  cases live

/-! ## What the refusal `expired` says -/

/-- It has one of two causes at the head. A key without a horizon gets it only for a row that holds it. -/
theorem expired_has_a_cause (s : State A) (r : Request) (d : Nat)
    (told : observe s (.retry r) d true true = .expired) :
    reached s.floor r.slot.horizon = true ∨ (s.rows r.slot).isSome = true := by
  cases floor : reached s.floor r.slot.horizon with
  | true => exact .inl rfl
  | false =>
    cases row : s.rows r.slot with
    | none => simp [observe, Query.slot, floor, row] at told
    | some _ => exact .inr rfl

/-- **A key that the head refuses as expired is closed.** Whatever is ordered later, nothing is decided under it. -/
theorem an_expired_key_is_closed (s : State A) (r : Request) (d : Nat)
    (told : observe s (.retry r) d true true = .expired) (es : List (Event A)) (t : Turn A)
    (same : t.request.slot = r.slot) (tx : Tx A) : judge (es.foldl step s) t ≠ .append tx := by
  rcases expired_has_a_cause s r d told with passed | used
  · intro made
    have vacant := miss_vacant _ _ _ ((judge_append_iff _ t tx).mp made).2.2.1
    rw [same] at vacant
    exact (expired_without_row s es (.retry r) d true passed).2 vacant
  · apply an_occupied_key_is_never_decided
    rw [same]
    exact occupied_suffix s r.slot es used

/-- **It does not tell what was decided.** Once the answer has lapsed, a write that was applied and one that was refused answer
alike. -/
theorem an_expired_key_hides_its_decision (s : State A) (tx : Tx A) (other : Decision A) (d : Nat)
    (fresh : admissible s tx.request.slot) (late : lapsed s.floor tx.request.slot tx.time d = true) :
    observe (step s (.tx tx)) (.retry tx.request) d true true = .expired ∧
      observe (step s (.tx { tx with decision := other })) (.retry tx.request) d true true = .expired :=
  ⟨(key_only_after_lapse s tx d fresh late).1, (key_only_after_lapse s { tx with decision := other } d fresh late).1⟩

/-- **A sample closes no key.** One writer refuses the key as expired at its own sample. The next one holds a weaker sample over
the same head and admits it. -/
theorem a_sample_closes_no_key :
    admission (some 10) 10 none hour hour = .expired ∧ admission (some 10) 9 none hour hour = .valid := by
  decide

end RTDB.Core.KeyHorizon
