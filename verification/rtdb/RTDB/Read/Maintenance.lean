import Std

set_option autoImplicit false

/-!
The grouped witness in typed/src/summary_witness.rs stores multiplicities
of admitted field tuples, with zero represented by absence.
An occurrence can contribute to several dependencies.
Coverage belongs to the source of the signed images, before aggregation.
All rows here have already passed selection and scope admission.
Integer arithmetic describes successful checked updates only.
-/
namespace RTDB.Read.Maintenance

variable {Row Key Group Answer : Type}

abbrev Bag (Key : Type) := Key → Int

def derive (weight : Row → Key → Int) (rows : List Row) (k : Key) : Int :=
  (rows.map (fun r => weight r k)).sum

structure Delta (Row : Type) where
  removed : List Row
  added : List Row

/-- The same untouched occurrences remain on both sides.
For a label or selection change this includes the induced exits and entries,
even for rows whose stored payload did not change.
Each side may also include the same transient occurrences, which cancel. -/
def Covers (before after : List Row) (d : Delta Row) : Prop :=
  ∃ shared transient : List Row,
    (before ++ transient).Perm (shared ++ d.removed) ∧
    (after ++ transient).Perm (shared ++ d.added)

def patch (weight : Row → Key → Int) (seed : Bag Key) (d : Delta Row) : Bag Key :=
  fun k => seed k + (derive weight d.added k - derive weight d.removed k)

private theorem perm_derive (weight : Row → Key → Int) (k : Key)
    {xs ys : List Row} (h : xs.Perm ys) : derive weight xs k = derive weight ys k := by
  induction h with
  | nil => rfl
  | cons _ _ ih => simp only [derive, List.map_cons, List.sum_cons] at *; omega
  | swap _ _ _ => simp only [derive, List.map_cons, List.sum_cons]; omega
  | trans _ _ left right => exact left.trans right

theorem patch_exact (weight : Row → Key → Int) (before after : List Row)
    (d : Delta Row) (coverage : Covers before after d) :
    patch weight (derive weight before) d = derive weight after := by
  obtain ⟨shared, transient, old, new⟩ := coverage
  funext k
  have a := perm_derive weight k old
  have b := perm_derive weight k new
  simp only [patch, derive, List.map_append, List.sum_append] at a b ⊢
  omega

/-- Section::summarize tests both signs in the selected commit and temporal prefix.
A full block passing that test retains even the order and multiplicity of the
freshly admitted stream. A partial block or a failed test uses the direct fold. -/
theorem selected_prefix_exact (entries : List Row) (selected admitted : Row → Bool)
    (observe : List Row → Answer)
    (gate : entries.all (fun e => !selected e || admitted e) = true) :
    observe (entries.filter selected) =
      observe ((entries.filter selected).filter admitted) := by
  have same : (entries.filter selected).filter admitted = entries.filter selected := by
    apply List.filter_eq_self.mpr
    intro e mem
    obtain ⟨inside, hit⟩ := List.mem_filter.mp mem
    have allowed := List.all_eq_true.mp gate e inside
    simpa [hit] using allowed
  rw [same]

/-- On one complete immutable section, compare each occurrence's old and
new selection (cut, window and authority). The difference includes both
newly visible and newly hidden signs, even without physical writes.
The observation can sort by full keys, test emptiness and retain evidence. -/
theorem selected_patch_exact (weight : Row → Key → Int) (read : Bag Key → Answer)
    (old new : Row → Bool) (entries : List Row) :
    read (patch weight (derive weight (entries.filter old))
      ⟨entries.filter (fun e => old e && !new e),
       entries.filter (fun e => new e && !old e)⟩) =
    read (derive weight (entries.filter new)) := by
  apply congrArg read
  funext k
  simp only [patch, derive]
  induction entries with
  | nil => simp
  | cons e rest ih =>
    cases ho : old e <;> cases hn : new e <;>
      simp [List.filter_cons, ho, hn] at ih ⊢ <;> omega

/-- Equal signed counts do not license carrying the old admission across
replacement. The newly hidden assertion cannot cancel the admitted exit. -/
theorem hidden_replacement :
    let edits : List (Bool × Int) := [(true, -1), (false, 1)]
    let rows := fun (xs : List (Bool × Int)) => (xs.map Prod.snd).sum
    rows edits = 0 ∧ rows (edits.filter Prod.fst) = -1 ∧
      edits.all (fun e => !true || e.1) = false := by
  decide

/-- After an accepted quiet update, the next edit uses the new dependencies.
The intermediate query result need not distinguish the two seeds. -/
theorem continue_exact (weight : Row → Key → Int) (a b c : List Row)
    (first second : Delta Row) (ab : Covers a b first) (bc : Covers b c second) :
    patch weight (patch weight (derive weight a) first) second = derive weight c := by
  rw [patch_exact weight a b first ab, patch_exact weight b c second bc]

def affected (weight : Row → Key → Int) (group : Key → Group) (d : Delta Row) (g : Group) :=
  ∃ k, group k = g ∧ derive weight d.added k ≠ derive weight d.removed k

/-- Each group observes only its own inputs.
Comparing the affected groups therefore suffices even for nonlinear extrema. -/
theorem quiet_exact (weight : Row → Key → Int) (group : Key → Group)
    (observe : Group → Bag Key → Answer)
    (locality : ∀ (g : Group) (x y : Bag Key), (∀ k, group k = g → x k = y k) → observe g x = observe g y)
    (before after : List Row) (d : Delta Row) (coverage : Covers before after d)
    (quiet : ∀ g, affected weight group d g →
      observe g (patch weight (derive weight before) d) = observe g (derive weight before)) :
    (fun g => observe g (derive weight after)) = (fun g => observe g (derive weight before)) := by
  rw [← patch_exact weight before after d coverage]
  funext g
  by_cases hit : affected weight group d g
  · exact quiet g hit
  · apply locality
    intro k member
    have same : derive weight d.added k = derive weight d.removed k := by
      exact Classical.byContradiction fun changed => hit ⟨k, member, changed⟩
    simp [patch, same]

/-- Collapse adjacent complete intervals, allowing arbitrary interleaving
of the signed occurrences within the resulting batch.
The observation can include the next dependency state, not just output. -/
theorem consolidated_exact (weight : Row → Key → Int) (read : Bag Key → Answer)
    (a b c : List Row) (first second batch : Delta Row)
    (ab : Covers a b first) (bc : Covers b c second)
    (exits : batch.removed.Perm (first.removed ++ second.removed))
    (entries : batch.added.Perm (first.added ++ second.added)) :
    read (patch weight (derive weight a) batch) = read (derive weight c) := by
  rw [← continue_exact weight a b c first second ab bc]
  apply congrArg read
  funext k
  have neg := perm_derive weight k exits
  have pos := perm_derive weight k entries
  simp only [patch, derive, List.map_append, List.sum_append] at neg pos ⊢
  omega

/-- Left changes see old right counts, right changes see new left counts.
For each admitted pair, including duplicates, this is the full product. -/
theorem join_pair_exact (left right dl dr : Int) :
    left * right + dl * right + (left + dl) * dr = (left + dl) * (right + dr) := by
  rw [Int.mul_add (left + dl), Int.add_mul left dl right]

/-- At one coordinate of either arrangement the signed difference
always narrows when both endpoint counts fit. No prefix bound follows. -/
theorem net_fits (prior delta : Int)
    (old : 0 ≤ prior ∧ prior ≤ 9223372036854775807)
    (new : 0 ≤ prior + delta ∧ prior + delta ≤ 9223372036854775807) :
    -9223372036854775808 ≤ delta ∧ delta ≤ 9223372036854775807 := by
  omega

/-- A distinct or semi-join observer with exact deletion continuations
must distinguish every two positive copy counts. Deleting the smaller
number is valid in both histories. -/
theorem copies_separate {State : Type} (retain : Nat → State)
    (present : State → Nat → Bool)
    (exactAfter : ∀ n d, d ≤ n → present (retain n) d = decide (d < n))
    (m n : Nat) (positive : 0 < m) (lt : m < n) :
    present (retain m) 0 = present (retain n) 0 ∧ retain m ≠ retain n := by
  constructor
  · rw [exactAfter m 0 (by omega), exactAfter n 0 (by omega)]
    simp [positive, Nat.lt_trans positive lt]
  · intro same
    have h := exactAfter m m (by omega)
    rw [same, exactAfter n m (by omega)] at h
    simp [lt] at h

/-- All two-row minima with winner zero agree. Removing that same
winner must expose the particular remaining candidate, or force a read. -/
theorem losers_separate {State : Type} (retain : Nat → State)
    (deleteZero : State → Nat) (exactAfter : ∀ n, deleteZero (retain n) = n)
    (x y : Nat) (different : x ≠ y) :
    min 0 x = min 0 y ∧ retain x ≠ retain y := by
  constructor
  · omega
  · intro same
    exact different ((exactAfter x).symm.trans ((congrArg deleteZero same).trans (exactAfter y)))

/-- Same payload, new visibility. An empty physical-write delta cannot
replace the exit from the old scope and entry to the new one. -/
theorem scope_move :
    let weight := fun (row key : Bool) => if row = key then (1 : Int) else 0
    let seed := derive weight [false]
    patch weight seed ⟨[false], [true]⟩ true = 1 ∧
    patch weight seed ⟨[], []⟩ true = 0 ∧
    patch weight seed ⟨[], [true]⟩ false = 1 ∧
    derive weight [true] false = 0 := by
  decide

theorem rollback (weight : Row → Key → Int) (seed : Bag Key) (d : Delta Row) :
    patch weight (patch weight seed d) ⟨d.added, d.removed⟩ = seed := by
  funext k
  simp only [patch]
  omega

/-- No empty payload can establish that no interval was lost.
The same initial count and received suffix suit both histories. -/
theorem lost_retraction :
    let weight := fun (_ : Unit) (_ : Unit) => (1 : Int)
    let seed := derive weight [()]
    patch weight seed ⟨[], []⟩ () = 1 ∧
    patch weight seed ⟨[()], []⟩ () = 0 ∧
    derive weight ([] : List Unit) () = 0 := by
  decide

theorem no_payload_only_repair (repair : Int → List Unit → Int) :
    ¬ (repair 1 [] = derive (fun (_ : Unit) (_ : Unit) => 1) [()] () ∧
       repair 1 [] = derive (fun (_ : Unit) (_ : Unit) => 1) [] ()) := by
  intro h
  have mismatch := h.1.symm.trans h.2
  simp [derive] at mismatch

end RTDB.Read.Maintenance
