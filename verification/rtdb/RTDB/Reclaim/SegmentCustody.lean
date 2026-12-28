import RTDB.Log.Contract
import Logkeeper.Ideal.Term

/-!
Every segment that ever held a row of an ended database is dropped by its keepers or still owed.

A segment is in one of three places from its installation on: the installed record in the head's annex
(`log/src/scoped_head/installed_keepers.rs`), a keeper-release row (`reclaim-ledger/src/collection/keeper_release.rs`),
or released, which means that the row was deleted because every genesis member settled.
The log is Logkeeper's own system, so an installation here is a head swap there.

The places where a segment could be missed, and what closes each:

- *Installation.* `commit_head` sends every head swap, and refuses one that opens a segment which neither the replaced
  object nor a `KeepersOnRecord` names (Verus `annex_step::installs`). This is the `gate` of `Move.log`.
- *A lost or crashed swap.* It leaves a record for a segment that was never installed, which only asks its keepers.
- *A predecessor that no keeper describes.* The walk of the ended log stops there. The record does not depend on it.
- *A key found by listing.* A listing names no member. `take_over_installed` and `take_over_listed` run before the sweeps
  delete such a key, and turn the record into a row (`Move.owe`).
- *The hand-over.* `hand_over_installed` is the only path that removes an entry, and it does so after its caller's store of
  the row succeeded (the premise of `Move.forget`).
- *The journal.* It can tile an ended log while a segment outside it still has a live key.
  `release::journal_settles_log` refuses that, and the key listing runs.
- *The row.* `release::release_complete` ends it only on a dead key and settled members (`Move.settle`).
- *The end.* `take_over_installed` empties the record after it read the `End`, and `finish_disposal` lists the rows after
  that. The two reads happen at different moments. `forgotten_segment_is_released` allows any steps in between.

The proof assumes a store that signs a final drop holds no record of the segment and an operator records a store as destroyed only when it is.
Logkeeper checks the exact genesis store in `ReleaseReply::absence` before returning `MemberAbsence::Empty`.
RTDB admits a destruction record only if the release attempt saw no answer attributable to that store.
A node's own served log has no record and is outside this law. It never ends.
-/

namespace RTDB.Reclaim.SegmentCustody

open _root_.Logkeeper.Ideal

variable {K W R D X : Type} [DecidableEq K] {H : ChainHash D R} {d0 : D}

/-- The log, and what RTDB stores beside it about each segment. -/
structure World (K W R X : Type) where
  log : Sys K W R X
  recorded : Nat → Prop
  row : Nat → Prop
  released : Nat → Prop

abbrev put (held : Nat → Prop) (S : Nat) : Nat → Prop := fun T => T = S ∨ held T

abbrev cut (held : Nat → Prop) (S : Nat) : Nat → Prop := fun T => T ≠ S ∧ held T

inductive Move (H : ChainHash D R) (d0 : D) (w : World K W R X) : World K W R X → Prop
  /-- Any Logkeeper step. A segment that it installs is on record already. -/
  | log (s : Sys K W R X) (step : Step H d0 w.log s)
      (gate : ∀ S t, s.installed S = some t → (∃ u, w.log.installed S = some u) ∨ w.recorded S) :
      Move H d0 w { w with log := s }
  | record (S : Nat) : Move H d0 w { w with recorded := put w.recorded S }
  | owe (S : Nat) : Move H d0 w { w with row := put w.row S }
  | forget (S : Nat) (held : w.row S ∨ w.released S) :
      Move H d0 w { w with recorded := cut w.recorded S }
  | settle (S : Nat) (owed : w.row S) :
      Move H d0 w { w with row := cut w.row S, released := put w.released S }

inductive Moves (H : ChainHash D R) (d0 : D) (w : World K W R X) : World K W R X → Prop
  | refl : Moves H d0 w w
  | tail {u v : World K W R X} (run : Moves H d0 w u) (move : Move H d0 u v) : Moves H d0 w v

theorem Moves.trans {u v w : World K W R X} (first : Moves H d0 u v) (second : Moves H d0 v w) :
    Moves H d0 u w := by
  induction second with
  | refl => exact first
  | tail _ move ih => exact .tail ih move

/-- What the log did during the run is a run of Logkeeper. -/
theorem Moves.logRun {w v : World K W R X} (run : Moves H d0 w v) : Steps H d0 w.log v.log := by
  induction run with
  | refl => exact .refl
  | tail _ move ih =>
    cases move with
    | log _ step _ => exact .tail ih step
    | record _ => exact ih
    | owe _ => exact ih
    | forget _ _ => exact ih
    | settle _ _ => exact ih

/-- Every installed segment is recorded, owed or released. -/
def Kept (w : World K W R X) : Prop :=
  ∀ S t, w.log.installed S = some t → w.recorded S ∨ w.row S ∨ w.released S

theorem Move.kept {w v : World K W R X} (move : Move H d0 w v) (kept : Kept w) : Kept v := by
  intro T t installed
  cases move with
  | log s step gate =>
    rcases gate T t installed with ⟨u, earlier⟩ | recorded
    · exact kept T u earlier
    · exact Or.inl recorded
  | record S =>
    rcases kept T t installed with recorded | held
    · exact Or.inl (Or.inr recorded)
    · exact Or.inr held
  | owe S =>
    rcases kept T t installed with recorded | owed | released
    · exact Or.inl recorded
    · exact Or.inr (Or.inl (Or.inr owed))
    · exact Or.inr (Or.inr released)
  | forget S held =>
    by_cases same : T = S
    · subst same
      exact Or.inr held
    · rcases kept T t installed with recorded | rest
      · exact Or.inl (And.intro same recorded)
      · exact Or.inr rest
  | settle S owed =>
    by_cases same : T = S
    · exact Or.inr (Or.inr (Or.inl same))
    · rcases kept T t installed with recorded | row | released
      · exact Or.inl recorded
      · exact Or.inr (Or.inl (And.intro same row))
      · exact Or.inr (Or.inr (Or.inr released))

theorem Moves.kept {w v : World K W R X} (run : Moves H d0 w v) (kept : Kept w) : Kept v := by
  induction run with
  | refl => exact kept
  | tail _ move ih => exact move.kept ih

/-- A row ends only by a release, whatever else happens. -/
theorem Moves.owed {w v : World K W R X} (run : Moves H d0 w v) {T : Nat}
    (held : w.row T ∨ w.released T) : v.row T ∨ v.released T := by
  induction run with
  | refl => exact held
  | tail _ move ih =>
    cases move with
    | log _ _ _ => exact ih
    | record _ => exact ih
    | owe S =>
      rcases ih with row | released
      · exact Or.inl (Or.inr row)
      · exact Or.inr released
    | forget _ _ => exact ih
    | settle S _ =>
      by_cases same : T = S
      · exact Or.inr (Or.inl same)
      · rcases ih with row | released
        · exact Or.inl (And.intro same row)
        · exact Or.inr (Or.inr released)

theorem Moves.released {w v : World K W R X} (run : Moves H d0 w v) {T : Nat}
    (gone : w.released T) : v.released T := by
  induction run with
  | refl => exact gone
  | tail _ move ih =>
    cases move with
    | log _ _ _ => exact ih
    | record _ => exact ih
    | owe _ => exact ih
    | forget _ _ => exact ih
    | settle _ _ => exact Or.inr ih

/-- At every moment of a database's life, a segment that was ever installed is recorded, owed or released. -/
theorem installed_segment_is_kept {birth now : World K W R X} (born : ∀ S, birth.log.installed S = none)
    (run : Moves H d0 birth now) : Kept now :=
  run.kept fun S t installed => by rw [born S] at installed; cases installed

private theorem done_keeps_installed {s s' : Sys K W R X} (run : Steps H d0 s s')
    (done : s.head = .done) : s'.head = .done ∧ s'.installed = s.installed := by
  induction run with
  | refl => exact ⟨done, rfl⟩
  | tail _ step ih =>
    obtain ⟨hd, hi⟩ := ih
    obtain ⟨hd', hi', _⟩ := done_has_no_successor_step step hd
    exact ⟨hd', hi'.trans hi⟩

/-- **What `DropsCompleted` rests on.** The record was read empty at `ended`, after the head ended. The listing found no
row of `S` at a later moment, `seen`. Then the keepers released `S` if any head ever installed it, now and for good,
however many losing writers still ran. -/
theorem forgotten_segment_is_released {birth ended seen final : World K W R X}
    (born : ∀ S, birth.log.installed S = none)
    (life : Moves H d0 birth ended) (done : ended.log.head = .done) (emptied : ∀ S, ¬ ended.recorded S)
    {S t : Nat} (toListing : Moves H d0 ended seen) (unlisted : ¬ seen.row S)
    (after : Moves H d0 seen final) (installed : final.log.installed S = some t) :
    final.released S := by
  rw [(done_keeps_installed (toListing.trans after).logRun done).2] at installed
  rcases installed_segment_is_kept born life S t installed with recorded | held
  · exact absurd recorded (emptied S)
  · rcases toListing.owed held with row | released
    · exact absurd row unlisted
    · exact after.released released

/-- The same for every acknowledged batch: the keepers released the segment that holds it. -/
theorem forgotten_batch_is_released {birth ended seen final : World K W R X}
    (inj : ChainInjective H) (reach : Reachable H d0 final.log)
    (born : ∀ S, birth.log.installed S = none)
    (life : Moves H d0 birth ended) (done : ended.log.head = .done) (emptied : ∀ S, ¬ ended.recorded S)
    {f : Fact K} (acknowledged : f ∈ final.log.facts)
    (toListing : Moves H d0 ended seen) (unlisted : ¬ seen.row f.seg) (after : Moves H d0 seen final) :
    final.released f.seg := by
  obtain ⟨_, _, _, installed, _⟩ := (reachable_inv inj reach).facts_ok f acknowledged
  exact forgotten_segment_is_released born life done emptied toListing unlisted after installed

omit [DecidableEq K] in
/-- Control: a swap sent before its record is stored breaks the law, for a listing then finds a key and no member. -/
theorem unrecorded_install_is_missed (s : Sys K W R X) {S t : Nat} (installed : s.installed S = some t) :
    ¬ Kept (⟨s, fun _ => False, fun _ => False, fun _ => False⟩ : World K W R X) := by
  intro kept
  rcases kept S t installed with missed | missed | missed <;> exact missed

end RTDB.Reclaim.SegmentCustody
