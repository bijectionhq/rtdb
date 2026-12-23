import Std
import RTDB.Repr.Layout.LiveRowAddress

/-!
| Port source | Theorem mapping |
| --- | --- |
| retired standalone `MemoryTrie` model | `RTDB.MemoryTrie.<name>` → `RTDB.Repr.Layout.MemoryTrie.<name>` for each theorem below. |
-/

namespace RTDB.Repr.Layout.MemoryTrie

inductive Bucket where
  | zero | one | two | three
  deriving DecidableEq

inductive Trie (Row : Type) where
  | leaf (rows : List Row)
  | branch (zero one two three : Trie Row)

def contents : Trie Row → List Row
  | .leaf rows => rows
  | .branch zero one two three =>
      contents zero ++ (contents one ++ (contents two ++ contents three))

variable {Row Iid : Type}

/-- The rows of each leaf, in bucket order. A flush writes one page for each. -/
def leaves : Trie Row → List (List Row)
  | .leaf rows => [rows]
  | .branch zero one two three => leaves zero ++ (leaves one ++ (leaves two ++ leaves three))

theorem flatten_leaves (trie : Trie Row) : (leaves trie).flatten = contents trie := by
  induction trie with
  | leaf rows => simp [leaves, contents]
  | branch zero one two three iz io it ih =>
    simp only [leaves, contents, List.flatten_append, iz, io, it, ih]

def inBucket (bucketOf : Row → Nat → Bucket) (depth : Nat) (bucket : Bucket)
    (rows : List Row) : List Row :=
  rows.filter fun row => decide (bucketOf row depth = bucket)

theorem buckets_preserve_rows (bucketOf : Row → Nat → Bucket) (depth : Nat) (rows : List Row) :
    (inBucket bucketOf depth .zero rows ++ (inBucket bucketOf depth .one rows ++
      (inBucket bucketOf depth .two rows ++ inBucket bucketOf depth .three rows))).Perm rows := by
  induction rows with
  | nil => simp [inBucket]
  | cons row rest ih =>
      cases atBucket : bucketOf row depth with
      | zero => simpa [inBucket, atBucket] using ih.cons row
      | one =>
          simp only [inBucket, List.filter_cons, atBucket, reduceCtorEq, decide_false,
            decide_true, Bool.false_eq_true, ↓reduceIte]
          exact List.perm_middle.trans (ih.cons row)
      | two =>
          have move := List.perm_middle (a := row)
            (l₁ := inBucket bucketOf depth .zero rest ++ inBucket bucketOf depth .one rest)
            (l₂ := inBucket bucketOf depth .two rest ++ inBucket bucketOf depth .three rest)
          have cons := move.trans (by simpa only [List.append_assoc] using ih.cons row)
          simpa [inBucket, atBucket, List.append_assoc] using cons
      | three =>
          have move := List.perm_middle (a := row)
            (l₁ := inBucket bucketOf depth .zero rest ++ (inBucket bucketOf depth .one rest ++
              inBucket bucketOf depth .two rest))
            (l₂ := inBucket bucketOf depth .three rest)
          have cons := move.trans (by simpa only [List.append_assoc] using ih.cons row)
          simpa [inBucket, atBucket, List.append_assoc] using cons

def rebuild (bucketOf : Row → Nat → Bucket)
    (split : Nat → List Row → Bool) (depth : Nat) (remaining : Nat) (rows : List Row) : Trie Row :=
  match remaining with
  | 0 => .leaf rows
  | n + 1 =>
      if split depth rows then
        .branch (rebuild bucketOf split (depth + 1) n (inBucket bucketOf depth .zero rows))
          (rebuild bucketOf split (depth + 1) n (inBucket bucketOf depth .one rows))
          (rebuild bucketOf split (depth + 1) n (inBucket bucketOf depth .two rows))
          (rebuild bucketOf split (depth + 1) n (inBucket bucketOf depth .three rows))
      else .leaf rows

theorem rebuild_preserves_rows (bucketOf : Row → Nat → Bucket)
    (split : Nat → List Row → Bool) (depth remaining : Nat) (rows : List Row) :
    (contents (rebuild bucketOf split depth remaining rows)).Perm rows := by
  induction remaining generalizing depth rows with
  | zero => simp [rebuild, contents]
  | succ remaining ih =>
      by_cases h : split depth rows
      · simp only [rebuild, h, ↓reduceIte, contents]
        exact ((ih ..).append ((ih ..).append ((ih ..).append (ih ..)))).trans
          (buckets_preserve_rows bucketOf depth rows)
      · simp [rebuild, h, contents]

def addAll (bucketOf : Row → Nat → Bucket) (split : Nat → List Row → Bool) (maxDepth : Nat)
    (depth : Nat) (trie : Trie Row) (rows : List Row) : Trie Row :=
  match trie with
  | .leaf old => rebuild bucketOf split depth (maxDepth - depth) (old ++ rows)
  | .branch zero one two three =>
      .branch (addAll bucketOf split maxDepth (depth + 1) zero (inBucket bucketOf depth .zero rows))
        (addAll bucketOf split maxDepth (depth + 1) one (inBucket bucketOf depth .one rows))
        (addAll bucketOf split maxDepth (depth + 1) two (inBucket bucketOf depth .two rows))
        (addAll bucketOf split maxDepth (depth + 1) three (inBucket bucketOf depth .three rows))

private theorem collect_appended {left leftBefore leftAfter right rightBefore rightAfter : List Row}
    (l : left.Perm (leftBefore ++ leftAfter)) (r : right.Perm (rightBefore ++ rightAfter)) :
    (left ++ right).Perm ((leftBefore ++ rightBefore) ++ (leftAfter ++ rightAfter)) := by
  apply (l.append r).trans
  simpa only [List.append_assoc] using
    (List.perm_append_comm_assoc leftAfter rightBefore rightAfter).append_left leftBefore

theorem addAll_preserves_rows (bucketOf : Row → Nat → Bucket) (split : Nat → List Row → Bool)
    (maxDepth depth : Nat) (trie : Trie Row) (rows : List Row) :
    (contents (addAll bucketOf split maxDepth depth trie rows)).Perm (contents trie ++ rows) := by
  induction trie generalizing depth rows with
  | leaf =>
      exact rebuild_preserves_rows bucketOf split _ _ _
  | branch zero one two three iz io it ih =>
      simp only [addAll, contents]
      refine (collect_appended (iz ..) (collect_appended (io ..)
        (collect_appended (it ..) (ih ..)))).trans ?_
      exact (buckets_preserve_rows bucketOf depth rows).append_left _

variable [DecidableEq Iid]

def matching (iidOf : Row → Iid) (target : Iid) (rows : List Row) : List Row :=
  rows.filter fun row => decide (iidOf row = target)

def lookup (iidOf : Row → Iid) (route : Iid → Nat → Bucket) (target : Iid)
    (depth : Nat) : Trie Row → List Row
  | .leaf rows => matching iidOf target rows
  | .branch zero one two three =>
      match route target depth with
      | .zero => lookup iidOf route target (depth + 1) zero
      | .one => lookup iidOf route target (depth + 1) one
      | .two => lookup iidOf route target (depth + 1) two
      | .three => lookup iidOf route target (depth + 1) three

private theorem matching_routed (iidOf : Row → Iid) (route : Iid → Nat → Bucket)
    (target : Iid) (depth : Nat) (rows : List Row) :
    matching iidOf target (inBucket (fun row => route (iidOf row)) depth (route target depth) rows) =
      matching iidOf target rows := by
  simp only [matching, inBucket, List.filter_filter]
  apply List.filter_congr
  intro row _
  by_cases same : iidOf row = target <;> simp [same]

theorem lookup_rebuild (iidOf : Row → Iid) (route : Iid → Nat → Bucket)
    (split : Nat → List Row → Bool) (target : Iid) (depth remaining : Nat) (rows : List Row) :
    lookup iidOf route target depth (rebuild (fun row => route (iidOf row)) split depth remaining rows) =
      matching iidOf target rows := by
  induction remaining generalizing depth rows with
  | zero => simp [rebuild, lookup]
  | succ remaining ih =>
      by_cases h : split depth rows
      · cases bucket : route target depth <;>
          simpa [rebuild, h, lookup, bucket, ih] using
            matching_routed iidOf route target depth rows
      · simp [rebuild, h, lookup]

theorem lookup_addAll (iidOf : Row → Iid) (route : Iid → Nat → Bucket)
    (split : Nat → List Row → Bool) (target : Iid) (maxDepth depth : Nat)
    (trie : Trie Row) (rows : List Row) :
    lookup iidOf route target depth
        (addAll (fun row => route (iidOf row)) split maxDepth depth trie rows) =
      lookup iidOf route target depth trie ++ matching iidOf target rows := by
  induction trie generalizing depth rows with
  | leaf =>
      simp [addAll, lookup_rebuild, lookup, matching]
  | branch zero one two three iz io it ih =>
      cases bucket : route target depth <;>
        simp only [addAll, lookup, bucket, iz, io, it, ih] <;>
        rw [← bucket, matching_routed]

def insertBatches (bucketOf : Row → Nat → Bucket) (split : Nat → List Row → Bool)
    (maxDepth depth : Nat) (trie : Trie Row) (batches : List (List Row)) : Trie Row :=
  batches.foldl (addAll bucketOf split maxDepth depth) trie

theorem batched_lookup_matches_history (iidOf : Row → Iid) (route : Iid → Nat → Bucket)
    (split : Nat → List Row → Bool) (target : Iid) (maxDepth depth : Nat)
    (batches : List (List Row)) (trie : Trie Row) :
    lookup iidOf route target depth
        (insertBatches (fun row => route (iidOf row)) split maxDepth depth trie batches) =
      lookup iidOf route target depth trie ++ matching iidOf target batches.flatten := by
  induction batches generalizing trie with
  | nil => simp [insertBatches, matching]
  | cons rows rest ih =>
      simp [insertBatches, List.foldl_cons] at ih ⊢
      rw [ih, lookup_addAll, List.append_assoc]
      simp [matching]

theorem batched_rows_match_history (bucketOf : Row → Nat → Bucket)
    (split : Nat → List Row → Bool) (maxDepth depth : Nat) (batches : List (List Row)) (trie : Trie Row) :
    (contents (insertBatches bucketOf split maxDepth depth trie batches)).Perm
      (contents trie ++ batches.flatten) := by
  induction batches generalizing trie with
  | nil => simp [insertBatches]
  | cons rows rest ih =>
      simp only [insertBatches, List.foldl_cons, List.flatten_cons, ← List.append_assoc] at *
      exact (ih _).trans ((addAll_preserves_rows ..).append_right rest.flatten)

theorem regrouping_preserves_observations (iidOf : Row → Iid) (route : Iid → Nat → Bucket)
    (leftSplit rightSplit : Nat → List Row → Bool) (maxDepth depth : Nat)
    (left right : List (List Row)) (sameHistory : left.flatten = right.flatten) :
    let l := insertBatches (fun row => route (iidOf row)) leftSplit maxDepth depth (.leaf []) left
    let r := insertBatches (fun row => route (iidOf row)) rightSplit maxDepth depth (.leaf []) right
    (contents l).Perm (contents r) ∧
      ∀ target, lookup iidOf route target depth l = lookup iidOf route target depth r := by
  dsimp only
  constructor
  · apply (batched_rows_match_history ..).trans
    rw [sameHistory]
    exact (batched_rows_match_history ..).symm
  · intro target
    rw [batched_lookup_matches_history, batched_lookup_matches_history, sameHistory]

#print axioms rebuild_preserves_rows
#print axioms lookup_rebuild
#print axioms batched_lookup_matches_history
#print axioms batched_rows_match_history
#print axioms regrouping_preserves_observations

#print axioms buckets_preserve_rows
#print axioms collect_appended
#print axioms addAll_preserves_rows
#print axioms matching_routed
#print axioms lookup_addAll

/-! ### The live build reads IIDs through chunk addresses

In production the trie holds row ordinals of the live relation, and the build reads each ordinal's IID through its
chunk address (`live/state/table.rs` `FlatIids::iid`, which calls the verified
`row_address::last_started_chunk`, Verus `live_row_address`): the last chunk starting at or before the row, and the
row's offset in it. `Located` is that search's contract. With it, the IID the build reads for an ordinal is the flat
history's (`LiveRowAddress.last_start_reads_the_requested_row`), so a lookup on the live trie answers the rows of the
flat history whose IID is the target. -/

section LiveBuild

variable {R I : Type} [DecidableEq I]

/-- The IID the build reads for a row ordinal through its chunk address. -/
def chunkIid (chunks : List (List R)) (iid : R → I) (address : Nat → Option (Nat × Nat)) (row : Nat) : Option I :=
  match address row with
  | some (index, offset) => (chunks[index]?.bind (·[offset]?)).map iid
  | none => none

/-- The IID of a row ordinal in the flat history. -/
def flatIid (chunks : List (List R)) (iid : R → I) (row : Nat) : Option I :=
  (chunks.flatten[row]?).map iid

/-- The contract of the chunk search: every row of the table is addressed by the last chunk starting at or before it. -/
def Located (chunks : List (List R)) (address : Nat → Option (Nat × Nat)) : Prop :=
  ∀ row, row < chunks.flatten.length → ∃ index offset, address row = some (index, offset) ∧
    ∃ _present : index < chunks.length, LiveRowAddress.chunkStart chunks index + offset = row ∧
      ∀ next, index < next → next < chunks.length → row < LiveRowAddress.chunkStart chunks next

omit [DecidableEq I] in
/-- The IID read through a located chunk address is the flat history's. -/
theorem chunk_iid_is_flat (chunks : List (List R)) (iid : R → I) {address : Nat → Option (Nat × Nat)}
    (located : Located chunks address) (row : Nat) (inTable : row < chunks.flatten.length) :
    chunkIid chunks iid address row = flatIid chunks iid row := by
  obtain ⟨index, offset, addressed, present, relative, last⟩ := located row inTable
  obtain ⟨value, inChunk, inFlat⟩ :=
    LiveRowAddress.last_start_reads_the_requested_row chunks row index offset inTable present relative last
  have chunk : chunks[index]? = some chunks[index] := List.getElem?_eq_getElem present
  unfold chunkIid flatIid
  rw [addressed, inFlat]
  simp only [chunk, Option.bind, inChunk, Option.map]

/-- A lookup on the live trie, built with the IIDs read through chunk addresses, answers the rows added to it whose
flat-history IID is the target. -/
theorem live_lookup_reads_the_flat_history (chunks : List (List R)) (iid : R → I)
    {address : Nat → Option (Nat × Nat)} (located : Located chunks address)
    (route : Option I → Nat → Bucket) (split : Nat → List Nat → Bool) (target : Option I)
    (maxDepth depth : Nat) (trie : Trie Nat) (rows : List Nat)
    (inTable : ∀ row ∈ rows, row < chunks.flatten.length) :
    lookup (chunkIid chunks iid address) route target depth
        (addAll (fun row => route (chunkIid chunks iid address row)) split maxDepth depth trie rows) =
      lookup (chunkIid chunks iid address) route target depth trie ++ matching (flatIid chunks iid) target rows := by
  rw [lookup_addAll]
  congr 1
  unfold matching
  apply List.filter_congr
  intro row member
  simp only [chunk_iid_is_flat chunks iid located row (inTable row member)]

end LiveBuild

#print axioms chunk_iid_is_flat
#print axioms live_lookup_reads_the_flat_history

end RTDB.Repr.Layout.MemoryTrie
