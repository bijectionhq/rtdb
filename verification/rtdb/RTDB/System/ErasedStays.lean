import RTDB.System.Compose.EraseMark
import RTDB.System.RecordEffect

set_option autoImplicit false

/-!
# An erased row stays gone, whatever is replayed

A database is opened again from any of its roots: after a crash, for a restore, in a follower, in a branch. It folds the
records above that root. An erase at or below the root is in no record that it reads, and a restore can have undone the
commit that carried the erase. Two sources name the erased versions all the same: the erase ledger through its mark, and the
records above the root.

`replayHides` joins the two. `every_erase_is_hidden` says that nothing falls between them. `an_erased_row_stays_gone` says
what a reader sees: no version that an erase of this log took, at any cut and instant, after any number of restores, from any
root and over any stored rows. It asks nothing of the stored rows, so a file from before the erase is covered too.

`RecordEffect.a_restore_takes_back_no_erase` says it for one state that folded every record. Here the state folded only the
records above its root.

* `a_replay_without_the_ledger_shows_the_row`: the records above the root alone give the row back.
* `a_ledger_behind_the_root_shows_the_row`: so does a ledger whose mark had not reached the erase when the root was written.

## The premises

| Premise | What supplies it |
| --- | --- |
| `told` | `Compose.EraseMark.root_is_told`: a root is published only when the mark reached the newest erase that its state folded. The ledger drops an entry only by retiring it. |
| `entered` | `Compose.EraseMark.opened_enters`: a marked entry names each row and each unit of its record. |
| `gone` | An entry is retired only when no file of the family holds a row that it named: `erase_retirement.rs`, by reading (`HeldBy::Images`). |
| `wider`, for the records above the root | Read in the source: a state that folded an erase which its masks lack shows no head and decides nothing (`mask_own_erase` in the writer, `holds_back` in a follower). |
| `wider`, for a branch or a successor | Its readers hide what the entries of its ancestors name. Its own records add to that. |

The embedded store has no ledger and is not meant here. Lean was not run on this file.
-/

namespace RTDB.System.ErasedStays

open RTDB.Read.VisibleWindow (Version show_)
open RTDB.Read.PageLaws (shown_member)
open CommittedRead (admitted judge shown)
open RecordEffect (Record erasedThenRestored held)

variable {K V : Type}

/-- Whether a record above `root`, among the first `n`, erased the version `v` of `k`. -/
def above (f : Nat → Record K V) (k : K) (root : Nat) : Nat → Version V → Bool
  | 0, _ => false
  | n + 1, v => (decide (root < n + 1) && (f (n + 1)).takes k v) || above f k root n v

/-- What a state hides that opened the root `root` and folded the records through `n`. `ledger` is what the entries of the
erase ledger through its mark name of `k`. -/
def replayHides (ledger : Version V → Bool) (f : Nat → Record K V) (k : K) (root n : Nat) (v : Version V) : Bool :=
  ledger v || above f k root n v

theorem above_takes {f : Nat → Record K V} {k : K} {root e : Nat} {v : Version V} (late : root < e)
    (names : (f e).takes k v = true) : ∀ {n : Nat}, e ≤ n → above f k root n v = true
  | 0, within => absurd (Nat.lt_of_lt_of_le late within) (Nat.not_lt_zero root)
  | n + 1, within => by
    show ((decide (root < n + 1) && (f (n + 1)).takes k v) || above f k root n v) = true
    rcases Nat.lt_or_eq_of_le within with earlier | here
    · exact Bool.or_eq_true_iff.mpr (Or.inr (above_takes late names (Nat.le_of_lt_succ earlier)))
    · rw [← here]
      exact Bool.or_eq_true_iff.mpr (Or.inl (Bool.and_eq_true_iff.mpr ⟨decide_eq_true late, names⟩))

/-- **No erase falls between the ledger and the records above the root**, wherever the replay begins. -/
theorem every_erase_is_hidden {l : Compose.EraseMark.Ledger} {retired : Nat → Prop} {ledger : Version V → Bool}
    {f : Nat → Record K V} {k : K} {root n e : Nat} {v : Version V}
    (told : ∀ p, l.erased p → p ≤ root → l.Reads p ∨ retired p)
    (entered : ∀ p w, l.Reads p → (f p).takes k w = true → ledger w = true)
    (erased : l.erased e) (within : e ≤ n) (names : (f e).takes k v = true) :
    retired e ∨ replayHides ledger f k root n v = true := by
  rcases Nat.lt_or_ge root e with late | early
  · exact Or.inr (Bool.or_eq_true_iff.mpr (Or.inr (above_takes late names within)))
  · rcases told e erased early with read | over
    · exact Or.inr (Bool.or_eq_true_iff.mpr (Or.inl (entered e v read names)))
    · exact Or.inl over

/-- What is shown is a stored version that nothing hides. -/
theorem shown_is_not_hidden {hide : Version V → Bool} {cut : Nat} {versions : List (Version V)} {t : Int} {v : Version V}
    (found : shown hide cut versions t = some v) : v ∈ versions ∧ hide v = false := by
  unfold shown at found
  cases newest : show_ (CommittedRead.upto cut versions) t with
  | none =>
    rw [newest] at found
    simp [judge] at found
  | some w =>
    rw [newest] at found
    have member : w ∈ versions := (admitted (shown_member _ t w newest)).1
    cases gone : w.erases <;> cases taken : hide w <;> simp [judge, gone, taken] at found
    rw [← found]
    exact ⟨member, taken⟩

/-- **An erased row stays gone.** `hide` is what a reader hides, and it hides at least what the replay knows. `versions` are
any stored rows, `root` is any root and `cut` any cut, so no crash, restore, follower or branch shows the version again. -/
theorem an_erased_row_stays_gone {l : Compose.EraseMark.Ledger} {retired : Nat → Prop} {ledger hide : Version V → Bool}
    {f : Nat → Record K V} {k : K} {root n e : Nat} {v : Version V} {versions : List (Version V)}
    (told : ∀ p, l.erased p → p ≤ root → l.Reads p ∨ retired p)
    (entered : ∀ p w, l.Reads p → (f p).takes k w = true → ledger w = true)
    (gone : ∀ p w, retired p → (f p).takes k w = true → w ∉ versions)
    (wider : ∀ w, replayHides ledger f k root n w = true → hide w = true)
    (erased : l.erased e) (within : e ≤ n) (names : (f e).takes k v = true) (cut : Nat) (t : Int) :
    shown hide cut versions t ≠ some v := by
  intro found
  obtain ⟨member, visible⟩ := shown_is_not_hidden found
  rcases every_erase_is_hidden told entered erased within names with over | taken
  · exact gone e v over names member
  · rw [wider v taken] at visible
    cases visible

/-! ## Controls -/

/-- A row at 1, its erase at 2, a restore at 3 back to 1, and a root at 2. The replay reads the restore alone. Without the
ledger the restored head shows the row. With the entry of the erase it shows none. -/
theorem a_replay_without_the_ledger_shows_the_row :
    (shown (replayHides (fun _ => false) erasedThenRestored 0 2 3) 3 (held erasedThenRestored 0 3) 4).map
        Version.at_ = some 1 ∧
      (shown (replayHides (fun _ => true) erasedThenRestored 0 2 3) 3 (held erasedThenRestored 0 3) 4).map
        Version.at_ = none ∧
      (shown (replayHides (fun _ => false) erasedThenRestored 0 1 3) 3 (held erasedThenRestored 0 3) 4).map
        Version.at_ = none := by decide

/-- The same root over a ledger whose mark stands before the erase: the entry is stored, and no reader takes it. -/
theorem a_ledger_behind_the_root_shows_the_row :
    ¬ (⟨fun e => e = 2, fun e => e = 2, some 1⟩ : Compose.EraseMark.Ledger).Reads 2 ∧
      Compose.EraseMark.mayPass (some 1) (some 2) = false ∧
      (shown (replayHides (fun _ => Compose.EraseMark.reachesTo (some 1) 2) erasedThenRestored 0 2 3) 3
        (held erasedThenRestored 0 3) 4).map Version.at_ = some 1 :=
  ⟨fun read => absurd read.2 (by decide), by decide, by decide⟩

#print axioms every_erase_is_hidden
#print axioms an_erased_row_stays_gone

end RTDB.System.ErasedStays
