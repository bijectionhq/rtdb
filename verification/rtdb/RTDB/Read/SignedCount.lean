import Std

/-!
# A count adds signs and gets the number of rows

An index section asserts each version it holds with a plus entry at the commit that wrote it, and retracts it with a
minus entry at the commit that ended it. A count at a cut adds the signs of the entries at or below the cut. It never
pairs an assertion with its retraction, so it may add them in any order and from stored block sums
(Verus `section_blocks`).

The premise of `a_count_is_the_number_of_standing_versions` is `Kept`: every version of the range has its assertion, and
its retraction where it ended, each once and under the same key (`PairedEntries`). The entries an erase masks are absent
from both sides.

Compaction drops a version's two entries together where both lie at or below the oldest cut a reader takes
(`Section::merge`). `a_dropped_pair_changes_no_later_count` states why that is safe, and
`a_pair_dropped_too_early_loses_a_row` why the bound is needed.
-/

namespace RTDB.Read.SignedCount

structure Entry (Version : Type) where
  version : Version
  written : Nat
  asserts : Bool

/-- What one entry adds at a cut. -/
def weight {Version : Type} (cut : Nat) (entry : Entry Version) : Int :=
  if entry.written ≤ cut then (if entry.asserts then 1 else -1) else 0

def total {Version : Type} (cut : Nat) : List (Entry Version) → Int
  | [] => 0
  | entry :: rest => weight cut entry + total cut rest

/-- The absence gate imposes no extra restriction on other shapes. -/
def MayInspect (absence unrestricted : Bool) : Prop :=
  absence = true → unrestricted = true

/-- Only an answer without an occupied version can issue an absence witness. -/
def witnessAfter (after : Nat) (occupied : Option Nat) : Option Nat :=
  if occupied = none then some after else none

theorem held_absence (unrestricted : Bool) (after held : Nat) (occupied : Option Nat)
    (authorized : MayInspect true unrestricted) :
    witnessAfter after occupied = some held ↔
      unrestricted = true ∧ occupied = none ∧ after = held := by
  have full : unrestricted = true := authorized rfl
  cases occupied <;> simp [witnessAfter, full]

/-- EmptyRange opens just above the excluded version and includes the answering cut. -/
def intervalStart (after cut : Nat) (found : Option Nat) : Prop :=
  match found with
  | none => ¬ ∃ v, after < v ∧ v ≤ cut
  | some first => after < first ∧ first ≤ cut ∧ ∀ v, after < v → v ≤ cut → first ≤ v

/-- The initial count and the later commit counts cover all the versions an absence witness needs. -/
theorem empty_through_cut_iff {Version : Type} (entries : List (Entry Version)) (after cut first : Nat)
    (start : intervalStart after cut (some first)) :
    (∀ v, after < v → v ≤ cut → total v entries = 0) ↔
      total first entries = 0 ∧ ∀ v, first < v → v ≤ cut → total v entries = 0 := by
  change after < first ∧ first ≤ cut ∧ ∀ v, after < v → v ≤ cut → first ≤ v at start
  constructor
  · intro empty
    exact ⟨empty first start.1 start.2.1, fun v later => empty v (Nat.lt_trans start.1 later)⟩
  · rintro ⟨initial, later⟩ v above within
    rcases Nat.eq_or_lt_of_le (start.2.2 v above within) with same | past
    · exact same ▸ initial
    · exact later v past within

/-- What the entries of one version add. -/
def net {Version : Type} [DecidableEq Version] (cut : Nat) (version : Version) : List (Entry Version) → Int
  | [] => 0
  | entry :: rest => (if entry.version = version then weight cut entry else 0) + net cut version rest

def over {Version : Type} (value : Version → Int) : List Version → Int
  | [] => 0
  | version :: rest => value version + over value rest

theorem over_add {Version : Type} (f g : Version → Int) (versions : List Version) :
    over (fun version => f version + g version) versions = over f versions + over g versions := by
  induction versions with
  | nil => simp [over]
  | cons version rest ih =>
      simp only [over, ih]
      omega

theorem over_zero {Version : Type} (versions : List Version) : over (fun _ => 0) versions = 0 := by
  induction versions with
  | nil => rfl
  | cons version rest ih => simp [over, ih]

theorem over_absent {Version : Type} [DecidableEq Version]
    (held : Version) (value : Int) (versions : List Version) (absent : held ∉ versions) :
    over (fun version => if held = version then value else 0) versions = 0 := by
  induction versions with
  | nil => rfl
  | cons version rest ih =>
      simp only [List.mem_cons, not_or] at absent
      simp only [over, ite_eq_right absent.1, ih absent.2]
      all_goals omega

theorem over_one {Version : Type} [DecidableEq Version]
    (held : Version) (value : Int) (versions : List Version) (once : versions.Nodup) (present : held ∈ versions) :
    over (fun version => if held = version then value else 0) versions = value := by
  induction versions with
  | nil => cases present
  | cons version rest ih =>
      have parts := List.nodup_cons.mp once
      by_cases same : held = version
      · subst same
        simp only [over, ite_true, over_absent held value rest parts.1]
        omega
      · have later : held ∈ rest := by
          rcases List.mem_cons.mp present with here | there
          · exact absurd here same
          · exact there
        simp only [over, ite_eq_right same, ih parts.2 later]
        all_goals omega

/-- The sum over the entries is the sum over the versions of what each one's entries add. -/
theorem total_by_version {Version : Type} [DecidableEq Version]
    (cut : Nat) (versions : List Version) (once : versions.Nodup) :
    ∀ entries : List (Entry Version), (∀ entry ∈ entries, entry.version ∈ versions) →
      total cut entries = over (fun version => net cut version entries) versions := by
  intro entries
  induction entries with
  | nil =>
      intro _
      simp only [total, net, over_zero]
  | cons entry rest ih =>
      intro known
      have later := ih (fun other held => known other (List.mem_cons_of_mem entry held))
      have here := over_one entry.version (weight cut entry) versions once (known entry (List.mem_cons_self ..))
      have split : over (fun version =>
          (if entry.version = version then weight cut entry else 0) + net cut version rest) versions
          = over (fun version => if entry.version = version then weight cut entry else 0) versions
            + over (fun version => net cut version rest) versions := over_add _ _ versions
      show weight cut entry + total cut rest = over (fun version =>
        (if entry.version = version then weight cut entry else 0) + net cut version rest) versions
      rw [split, here, later]

/-- When a version was written and when it ended. -/
structure Life where
  born : Nat
  ended : Option Nat

def Life.stands (life : Life) (cut : Nat) : Bool :=
  decide (life.born ≤ cut) && (match life.ended with
    | none => true
    | some gone => decide (cut < gone))

/-- The entries of a version add its assertion, and its retraction where it ended after it was written. -/
def Kept {Version : Type} [DecidableEq Version]
    (cut : Nat) (entries : List (Entry Version)) (version : Version) (life : Life) : Prop :=
  match life.ended with
  | none => net cut version entries = weight cut ⟨version, life.born, true⟩
  | some gone => life.born < gone ∧
      net cut version entries = weight cut ⟨version, life.born, true⟩ + weight cut ⟨version, gone, false⟩

theorem a_version_adds_one_while_it_stands {Version : Type} [DecidableEq Version]
    (cut : Nat) (entries : List (Entry Version)) (version : Version) (life : Life) (kept : Kept cut entries version life) :
    net cut version entries = if life.stands cut then 1 else 0 := by
  rcases life with ⟨born, ended⟩
  cases ended with
  | none =>
      have adds : net cut version entries = weight cut ⟨version, born, true⟩ := kept
      rw [adds]
      by_cases before : born ≤ cut <;> simp [weight, Life.stands, before]
  | some gone =>
      have parts : born < gone ∧ net cut version entries
          = weight cut ⟨version, born, true⟩ + weight cut ⟨version, gone, false⟩ := kept
      rw [parts.2]
      have order := parts.1
      by_cases before : born ≤ cut
      · by_cases after : gone ≤ cut
        · have past : ¬ cut < gone := by omega
          simp [weight, Life.stands, before, after, past]
        · have next : cut < gone := by omega
          simp [weight, Life.stands, before, after, next]
      · have after : ¬ gone ≤ cut := by omega
        simp [weight, Life.stands, before, after]

/-- The count of a range at a cut is the number of its versions that stand there. -/
theorem a_count_is_the_number_of_standing_versions {Version : Type} [DecidableEq Version]
    (cut : Nat) (versions : List Version) (once : versions.Nodup)
    (entries : List (Entry Version)) (known : ∀ entry ∈ entries, entry.version ∈ versions)
    (lives : Version → Life) (kept : ∀ version ∈ versions, Kept cut entries version (lives version)) :
    total cut entries = ((versions.filter (fun version => (lives version).stands cut)).length : Int) := by
  rw [total_by_version cut versions once entries known]
  have counted : ∀ part : List Version, (∀ version ∈ part, version ∈ versions) →
      over (fun version => net cut version entries) part
        = ((part.filter (fun version => (lives version).stands cut)).length : Int) := by
    intro part
    induction part with
    | nil =>
        intro _
        rfl
    | cons version rest ih =>
        intro inside
        have later := ih (fun other held => inside other (List.mem_cons_of_mem version held))
        have here := a_version_adds_one_while_it_stands cut entries version (lives version)
          (kept version (inside version (List.mem_cons_self ..)))
        simp only [over]
        rw [here, later]
        cases stands : (lives version).stands cut with
        | true =>
            simp [stands]
            omega
        | false => simp [stands]
  exact counted versions (fun _ held => held)

/-- Compaction may drop a pair written at or below the oldest cut a reader takes. -/
theorem a_dropped_pair_changes_no_later_count {Version : Type}
    (cut oldest : Nat) (version : Version) (born ended : Nat)
    (entries : List (Entry Version)) (reader : oldest ≤ cut) (first : born ≤ oldest) (second : ended ≤ oldest) :
    total cut (⟨version, born, true⟩ :: ⟨version, ended, false⟩ :: entries) = total cut entries := by
  have one : born ≤ cut := Nat.le_trans first reader
  have two : ended ≤ cut := Nat.le_trans second reader
  simp [total, weight, one, two]
  all_goals omega

/-- A pair dropped although a reader may still take a cut between its two entries loses the row there. -/
theorem a_pair_dropped_too_early_loses_a_row :
    total 5 [(⟨(), 4, true⟩ : Entry Unit), ⟨(), 6, false⟩] = 1 ∧ total 5 ([] : List (Entry Unit)) = 0 := by
  constructor <;> rfl

end RTDB.Read.SignedCount
