import Std

/-!
# No kept root holds what a turn read before a purged erase

See spec/erasure.allium `PurgeWaitsForTurns`.

A dedicated turn stores the footprint of the attempt that lost, and a footprint names keys. The erase does not edit it. So a
member retires its images for an erase only once no root that it keeps holds a turn issued at or before the erase. A conflict
that was decided before the erase and redeemed after it is stored without a key (`Writer.WidenedTurn` says what it still
holds back).

* `a_retired_member_names_nothing_from_before`: from then on no kept root, and no later one, holds a turn that names what
  was read before the erase.
* `a_root_past_the_lapses_holds_no_old_turn`: a root cut after a step recorded every turn that had lapsed at one reading of the
  clock holds no old turn, if the old turns had lapsed at that reading. So the wait ends.
* `an_older_root_still_holds_the_turn`, `an_unwidened_turn_names_the_erased_key`, `a_lapsed_turn_stays_without_its_record`:
  one separating case for each guard.

`retire` is `review_images` with `turns_before`, `redeem` is `redeem_local_conflict` and `cut` is any root of the head. Only
a fresh cut of a live writer (`begin_cut` with `FlushStart::Fresh`) and `open_for_checkpoint` record the lapses first, at one
reading of the clock at the start of that step. A cut that is taken up again was recorded at its earlier reading. A boundary
root and the root of a parked restore record none. Such a root can hold a lapsed turn, and the review then waits for a later
root. Premises, by reading: `redeem_local_conflict` gives a turn the position after the head
that it read, so that head reflects every erase below the turn; the holder, the lapse and the footprint of a stored turn never
change; a newer root is cut from the head; the
newest root is always kept.
-/

namespace RTDB.Erase.HeldTurns

/-- `decided` is the position through which the lost attempt read. `whole` says that the footprint names tables only. -/
structure Turn where
  sequence : Nat
  decided : Nat
  lapse : Int
  whole : Bool

structure Root where
  cut : Nat
  turns : List Turn

/-- `erased` are the positions from which the member reflects an erase, `retired` those of them that it reported. The newest
root comes first. -/
structure State where
  head : Nat
  clock : Int
  turns : List Turn
  roots : List Root
  erased : List Nat
  retired : List Nat

/-- The turn names nothing that was read before the erase at `erase`. -/
def Turn.Clean (turn : Turn) (erase : Nat) : Prop := turn.whole = true ∨ erase ≤ turn.decided

/-- An erase that the head reflects lies above the decision (`reflects_erase_above`). -/
def widens (erased : List Nat) (decided : Nat) : Bool := erased.any fun e => decide (decided < e)

inductive Step : State → State → Prop
  /-- `reservation_now`. Another host can read an earlier time, and then a lapse is only recorded later. -/
  | tick (s : State) (now : Int) : Step s { s with clock := now }
  | write (s : State) : Step s { s with head := s.head + 1 }
  | erase (s : State) : Step s { s with head := s.head + 1, erased := (s.head + 1) :: s.erased }
  /-- The grant and the lapses that it records share one group. -/
  | redeem (s : State) (decided lapses : Nat) (lapse : Int) :
      Step s { s with
        head := s.head + 1 + lapses
        turns := ⟨s.head + 1, decided, lapse, widens s.erased decided⟩ :: s.turns }
  /-- Turns end: settled, lapsed, or fenced by a restore. -/
  | leave (s : State) (keep : Turn → Bool) : Step s { s with head := s.head + 1, turns := s.turns.filter keep }
  | cut (s : State) : Step s { s with roots := ⟨s.head, s.turns⟩ :: s.roots }
  | collect (s : State) (newest : Root) (rest : List Root) (kept : s.roots = newest :: rest) (keep : Root → Bool) :
      Step s { s with roots := newest :: rest.filter keep }
  | retire (s : State) (erase : Nat) (reflected : erase ∈ s.erased) (newest : Root) (rest : List Root)
      (kept : s.roots = newest :: rest)
      (free : ∀ r ∈ s.roots, erase ≤ r.cut ∧ ∀ t ∈ r.turns, erase < t.sequence) :
      Step s { s with retired := erase :: s.retired }

inductive Reach : State → State → Prop
  | refl (s : State) : Reach s s
  | step {s t u : State} (run : Reach s t) (next : Step t u) : Reach s u

/-- A turn that names keys was decided at or above every erase below it. -/
def Named (erased : List Nat) (turn : Turn) : Prop :=
  turn.whole = false → ∀ e ∈ erased, e < turn.sequence → e ≤ turn.decided

structure Inv (s : State) : Prop where
  issued : ∀ t ∈ s.turns, t.sequence ≤ s.head
  below : ∀ r ∈ s.roots, r.cut ≤ s.head ∧ ∀ t ∈ r.turns, t.sequence ≤ s.head
  reflects : ∀ e ∈ s.erased, e ≤ s.head
  named : ∀ t ∈ s.turns, Named s.erased t
  rootNamed : ∀ r ∈ s.roots, ∀ t ∈ r.turns, Named s.erased t
  carried : ∀ newest rest, s.roots = newest :: rest → ∀ t ∈ s.turns, t.sequence ≤ newest.cut → t ∈ newest.turns
  known : ∀ e ∈ s.retired, e ∈ s.erased
  gone : ∀ e ∈ s.retired, (∀ t ∈ s.turns, e < t.sequence) ∧ ∀ r ∈ s.roots, ∀ t ∈ r.turns, e < t.sequence

theorem newest_is_kept {roots rest : List Root} {newest : Root} (kept : roots = newest :: rest) : newest ∈ roots := by
  rw [kept]
  exact List.mem_cons.mpr (Or.inl rfl)

theorem named_past_a_new_erase {erased : List Nat} {head : Nat} {turn : Turn} (named : Named erased turn)
    (issued : turn.sequence ≤ head) : Named ((head + 1) :: erased) turn := by
  intro whole e member below
  rcases List.mem_cons.mp member with rfl | old
  · exact absurd below (by omega)
  · exact named whole e old below

theorem widens_false {erased : List Nat} {decided : Nat} (none : widens erased decided = false) :
    ∀ e ∈ erased, e ≤ decided := by
  intro e member
  rcases Nat.lt_or_ge decided e with above | within
  · have found : widens erased decided = true := List.any_eq_true.mpr ⟨e, member, decide_eq_true above⟩
    rw [none] at found
    cases found
  · exact within

theorem step_inv {s t : State} (inv : Inv s) (step : Step s t) : Inv t := by
  cases step with
  | tick now =>
    exact ⟨inv.issued, inv.below, inv.reflects, inv.named, inv.rootNamed, inv.carried, inv.known, inv.gone⟩
  | write =>
    exact ⟨fun t h => Nat.le_succ_of_le (inv.issued t h),
      fun r h => ⟨Nat.le_succ_of_le (inv.below r h).1, fun t g => Nat.le_succ_of_le ((inv.below r h).2 t g)⟩,
      fun e h => Nat.le_succ_of_le (inv.reflects e h), inv.named, inv.rootNamed, inv.carried, inv.known, inv.gone⟩
  | erase =>
    refine ⟨fun t h => Nat.le_succ_of_le (inv.issued t h),
      fun r h => ⟨Nat.le_succ_of_le (inv.below r h).1, fun t g => Nat.le_succ_of_le ((inv.below r h).2 t g)⟩, ?_,
      fun t h => named_past_a_new_erase (inv.named t h) (inv.issued t h),
      fun r h t g => named_past_a_new_erase (inv.rootNamed r h t g) ((inv.below r h).2 t g), inv.carried,
      fun e h => List.mem_cons_of_mem _ (inv.known e h), inv.gone⟩
    intro e h
    rcases List.mem_cons.mp h with rfl | old
    · exact Nat.le_refl _
    · exact Nat.le_succ_of_le (inv.reflects e old)
  | redeem decided lapses lapse =>
    refine ⟨?_, ?_, ?_, ?_, inv.rootNamed, ?_, inv.known, ?_⟩
    · intro t h
      show t.sequence ≤ s.head + 1 + lapses
      rcases List.mem_cons.mp h with rfl | old
      · exact Nat.le_add_right _ _
      · have := inv.issued t old
        omega
    · intro r h
      refine ⟨?_, fun t g => ?_⟩
      · show r.cut ≤ s.head + 1 + lapses
        have := (inv.below r h).1
        omega
      · show t.sequence ≤ s.head + 1 + lapses
        have := (inv.below r h).2 t g
        omega
    · intro e h
      show e ≤ s.head + 1 + lapses
      have := inv.reflects e h
      omega
    · intro t h
      rcases List.mem_cons.mp h with rfl | old
      · intro whole e member _
        exact widens_false whole e member
      · exact inv.named t old
    · intro newest rest roots t h within
      rcases List.mem_cons.mp h with rfl | old
      · have bound := (inv.below newest (newest_is_kept roots)).1
        have reached : s.head + 1 ≤ newest.cut := within
        exact absurd (Nat.le_trans reached bound) (Nat.not_succ_le_self _)
      · exact inv.carried newest rest roots t old within
    · intro e h
      refine ⟨?_, (inv.gone e h).2⟩
      intro t g
      rcases List.mem_cons.mp g with rfl | old
      · exact Nat.lt_succ_of_le (inv.reflects e (inv.known e h))
      · exact (inv.gone e h).1 t old
  | leave keep =>
    exact ⟨fun t h => Nat.le_succ_of_le (inv.issued t (List.mem_filter.mp h).1),
      fun r h => ⟨Nat.le_succ_of_le (inv.below r h).1, fun t g => Nat.le_succ_of_le ((inv.below r h).2 t g)⟩,
      fun e h => Nat.le_succ_of_le (inv.reflects e h), fun t h => inv.named t (List.mem_filter.mp h).1, inv.rootNamed,
      fun newest rest roots t h => inv.carried newest rest roots t (List.mem_filter.mp h).1, inv.known,
      fun e h => ⟨fun t g => (inv.gone e h).1 t (List.mem_filter.mp g).1, (inv.gone e h).2⟩⟩
  | cut =>
    refine ⟨inv.issued, ?_, inv.reflects, inv.named, ?_, ?_, inv.known, ?_⟩
    · intro r h
      rcases List.mem_cons.mp h with rfl | old
      · exact ⟨Nat.le_refl _, inv.issued⟩
      · exact inv.below r old
    · intro r h
      rcases List.mem_cons.mp h with rfl | old
      · exact inv.named
      · exact inv.rootNamed r old
    · intro newest rest roots t h _
      have same : (⟨s.head, s.turns⟩ : Root) = newest := (List.cons.inj roots).1
      rw [← same]
      exact h
    · intro e h
      refine ⟨(inv.gone e h).1, ?_⟩
      intro r g
      rcases List.mem_cons.mp g with rfl | old
      · exact (inv.gone e h).1
      · exact (inv.gone e h).2 r old
  | collect newest rest kept keep =>
    have stays : ∀ r ∈ newest :: rest.filter keep, r ∈ s.roots := by
      intro r h
      rcases List.mem_cons.mp h with rfl | old
      · exact newest_is_kept kept
      · rw [kept]
        exact List.mem_cons_of_mem _ (List.mem_filter.mp old).1
    refine ⟨inv.issued, fun r h => inv.below r (stays r h), inv.reflects, inv.named,
      fun r h => inv.rootNamed r (stays r h), ?_, inv.known,
      fun e h => ⟨(inv.gone e h).1, fun r g => (inv.gone e h).2 r (stays r g)⟩⟩
    intro first others roots t h within
    have same : newest = first := (List.cons.inj roots).1
    rw [← same] at within ⊢
    exact inv.carried newest rest kept t h within
  | retire erase reflected newest rest kept free =>
    refine ⟨inv.issued, inv.below, inv.reflects, inv.named, inv.rootNamed, inv.carried, ?_, ?_⟩
    · intro e h
      rcases List.mem_cons.mp h with same | old
      · rw [same]
        exact reflected
      · exact inv.known e old
    · intro e h
      rcases List.mem_cons.mp h with same | old
      · rw [same]
        refine ⟨?_, fun r g => (free r g).2⟩
        intro t g
        have here := free newest (newest_is_kept kept)
        rcases Nat.lt_or_ge erase t.sequence with above | within
        · exact above
        · exact here.2 t (inv.carried newest rest kept t g (Nat.le_trans within here.1))
      · exact inv.gone e old

theorem reach_inv {s t : State} (inv : Inv s) (run : Reach s t) : Inv t := by
  induction run with
  | refl => exact inv
  | step _ next ih => exact step_inv ih next

/-- A database before its first erase and its first turn, over the root it was born with. -/
theorem born_inv (head : Nat) (clock : Int) : Inv ⟨head, clock, [], [⟨head, []⟩], [], []⟩ := by
  constructor <;> simp

/-- **After a member retired its images for an erase, nothing that it keeps or publishes later names what a turn read before
the erase.** -/
theorem a_retired_member_names_nothing_from_before {s t : State} {erase : Nat} (inv : Inv s) (run : Reach s t)
    (retired : erase ∈ t.retired) {root : Root} (kept : root ∈ t.roots) {turn : Turn} (held : turn ∈ root.turns) :
    turn.Clean erase := by
  have now := reach_inv inv run
  rcases Bool.eq_false_or_eq_true turn.whole with whole | keyed
  · exact Or.inl whole
  · exact Or.inr (now.rootNamed root kept turn held keyed erase (now.known erase retired)
      ((now.gone erase retired).2 root kept turn held))

/-- **A root cut after a step recorded every turn that had lapsed at `read` holds no old turn, once the old turns had lapsed at
that reading.** -/
theorem a_root_past_the_lapses_holds_no_old_turn {s : State} {erase : Nat} {read : Int}
    (recorded : ∀ t ∈ s.turns, read < t.lapse)
    (lapsed : ∀ t ∈ s.turns, t.sequence ≤ erase → t.lapse ≤ read) : ∀ t ∈ s.turns, erase < t.sequence := by
  intro t held
  rcases Nat.lt_or_ge erase t.sequence with above | within
  · exact above
  · exact absurd (Int.lt_of_lt_of_le (recorded t held) (lapsed t held within)) (Int.lt_irrefl _)

/-- The newest root alone is no evidence. The root below it holds the turn issued at 3, before the erase at 5. -/
theorem an_older_root_still_holds_the_turn :
    (∀ t ∈ (⟨7, []⟩ : Root).turns, 5 < t.sequence) ∧
      ¬ ∀ t ∈ (⟨6, [⟨3, 2, 100, false⟩]⟩ : Root).turns, 5 < t.sequence := by
  constructor <;> simp

/-- Without the widening, a turn issued at 6 names what its conflict read at 2, below the erase at 5. The review passes it. -/
theorem an_unwidened_turn_names_the_erased_key :
    5 < (⟨6, 2, 100, false⟩ : Turn).sequence ∧ ¬ (⟨6, 2, 100, false⟩ : Turn).Clean 5 ∧ widens [5] 2 = true := by
  refine ⟨by decide, ?_, by decide⟩
  simp [Turn.Clean]

/-- A turn that lapsed at 100 and was not recorded is still in a root cut at 200, and the review waits for another root. -/
theorem a_lapsed_turn_stays_without_its_record :
    (∀ t ∈ ([⟨3, 2, 100, false⟩] : List Turn), t.lapse ≤ 200) ∧
      ¬ ∀ t ∈ ([⟨3, 2, 100, false⟩] : List Turn), 5 < t.sequence := by
  constructor <;> simp

end RTDB.Erase.HeldTurns
