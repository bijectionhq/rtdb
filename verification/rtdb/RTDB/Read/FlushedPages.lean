import RTDB.Read.PageBuilder
import RTDB.Repr.Layout.MemoryTrie
import RTDB.System.Compose.StampedHistory

set_option autoImplicit false

/-!
# RTDB.Read.FlushedPages

See spec/catalog.allium.

The runs that a flush cuts a table's events into, and the catalog that lists their pages. `PageBuilder` takes both as
premises (`Partitions`, `ListsBuilt`, `Addressable`). Here they are proved of the writer.

* `windowRuns`: one flush. The live index holds the events of the window `(lo, hi]` in the IID trie
  (`format/src/trie/memory.rs`), which grew by the events of one position at a time. `write_l0` (`writer/src/flush_cut.rs`)
  writes one file with one page for each leaf, its rows sorted by IID and then newest first.
* `flushChunks`: the runs of all flushes up to the newest cut, and the events above it, which stay live.
  `flushChunks_partitions` is `Partitions` for it, for every split rule and every list of cuts.
* `Flushed`: a catalog that flushes alone built, by `Catalog.publish`. `flushed_lists` and `checkpoint_lists` are
  `ListsBuilt` for it.
* `decoded_addressable`, `served_addressable`: an event whose ends come from two 64-bit fields is `Addressable`.

`split` stands for the writer's rule of when a leaf splits. It may differ at each position, since the rule counts the rows
that wait in a leaf. Verus `trie_insert` proves of the production tree what `mem_grownTree` states of this one: its leaves
hold each added row as often as it was added (`grown`, `a_new_tree_cuts_its_rows`).

`write_nodes` takes the leaves from `MemoryHashTrie::stored_order`, which lists each once and in order (Verus `trie_insert`,
`nodes_of`). That they cut the rows of the table is `the_listed_leaves_cut_the_rows`, which the link area `trie_insert` ties to
`PageBuilder.Cuts`.

Read, not proved: that `write_nodes` writes the sorted rows of the leaf it is given; that a stored file opens to the pages that
were written (`decoded`); and that the live index holds the events of the window (`Repr.Flush.freeze_equals_journal_window`
proves it of the model).

Not covered: a catalog in which a compaction replaced files. Its pages can be capped or dated and can lack rows that no
read needs, so `ListsBuilt` does not hold of it. Nor a table with an erase, whose rows `StampedHistory.eventsOf` leaves
out, nor a fork, whose catalog starts with the files of its parent.
-/

namespace RTDB.Read.FlushedPages

open RTDB.Read.FileReach
open RTDB.Read.PageBuilder
open RTDB.Repr.Layout
open RTDB.Repr.Catalog (TableCat Publication publish applied_live_membership)
open RTDB.System.Compose
open RTDB.System.Compose.StampedHistory (batchFrames eventsOf Positioned positioned_head positioned_tail stamps)

/-! ## One flush -/

/-- Two bits of the 128-bit IID, the highest first (`base4_bucket`). -/
def digit (e : Event) (depth : Nat) : MemoryTrie.Bucket :=
  match e.iid / 4 ^ (63 - depth) % 4 with
  | 0 => .zero
  | 1 => .one
  | 2 => .two
  | _ => .three

/-- The order of a page: by IID, then newest first. -/
def leafOrder (a b : Event) : Bool :=
  decide (a.iid < b.iid ∨ (a.iid = b.iid ∧ b.order ≤ a.order))

def atPosition (events : List Event) (p : Nat) : List Event := events.filter fun e => decide (e.order = p)

/-- `split p` says which leaves split when the events of position `p` enter the tree. -/
abbrev Splits := Nat → Nat → List Event → Bool

/-- `tree` with the events of each position added, one position after the other. -/
def grownTree (split : Splits) (events : List Event) (tree : MemoryTrie.Trie Event) (positions : List Nat) :
    MemoryTrie.Trie Event :=
  positions.foldl (fun tree p => MemoryTrie.addAll digit (split p) 64 0 tree (atPosition events p)) tree

theorem mem_grownTree (split : Splits) (events : List Event) (x : Event) :
    ∀ (positions : List Nat) (tree : MemoryTrie.Trie Event),
      x ∈ MemoryTrie.contents (grownTree split events tree positions) ↔
        x ∈ MemoryTrie.contents tree ∨ (x ∈ events ∧ x.order ∈ positions)
  | [], tree => by simp [grownTree]
  | p :: rest, tree => by
    have tail := mem_grownTree split events x rest
      (MemoryTrie.addAll digit (split p) 64 0 tree (atPosition events p))
    have step := (MemoryTrie.addAll_preserves_rows digit (split p) 64 0 tree (atPosition events p)).mem_iff (a := x)
    have here : x ∈ atPosition events p ↔ x ∈ events ∧ x.order = p := by
      simp only [atPosition, List.mem_filter, decide_eq_true_eq]
    change x ∈ MemoryTrie.contents (grownTree split events
      (MemoryTrie.addAll digit (split p) 64 0 tree (atPosition events p)) rest) ↔ _
    rw [tail, step, List.mem_append, here]
    simp only [List.mem_cons, and_or_left, or_assoc]

/-- The live index of the window `(lo, hi]`. -/
def windowTree (split : Splits) (lo hi : Nat) (events : List Event) : MemoryTrie.Trie Event :=
  grownTree split events (.leaf []) (List.range' (lo + 1) (hi - lo))

/-- The runs that one flush writes, a page each. -/
def windowRuns (split : Splits) (lo hi : Nat) (events : List Event) : List (List Event) :=
  (MemoryTrie.leaves (windowTree split lo hi events)).map fun rows => rows.mergeSort leafOrder

/-- **A flush writes exactly the events of its window.** -/
theorem mem_windowRuns (split : Splits) (lo hi : Nat) (events : List Event) (x : Event) :
    (∃ rows ∈ windowRuns split lo hi events, x ∈ rows) ↔ x ∈ events ∧ lo < x.order ∧ x.order ≤ hi := by
  have held : (∃ leaf, leaf ∈ MemoryTrie.leaves (windowTree split lo hi events) ∧ x ∈ leaf) ↔
      x ∈ MemoryTrie.contents (.leaf []) ∨ (x ∈ events ∧ x.order ∈ List.range' (lo + 1) (hi - lo)) := by
    rw [← List.mem_flatten, MemoryTrie.flatten_leaves]
    exact mem_grownTree split events x _ _
  have inside : x.order ∈ List.range' (lo + 1) (hi - lo) ↔ lo < x.order ∧ x.order ≤ hi := by
    rw [List.mem_range'_1]
    constructor <;> intro placed <;> omega
  rw [inside] at held
  constructor
  · rintro ⟨rows, member, has⟩
    obtain ⟨leaf, inTree, rfl⟩ := List.mem_map.mp member
    rcases held.mp ⟨leaf, inTree, List.mem_mergeSort.mp has⟩ with empty | here
    · exact False.elim (List.not_mem_nil empty)
    · exact here
  · intro here
    obtain ⟨leaf, inTree, has⟩ := held.mpr (Or.inr here)
    exact ⟨leaf.mergeSort leafOrder, List.mem_map.mpr ⟨leaf, inTree, rfl⟩, List.mem_mergeSort.mpr has⟩

/-! ## All flushes -/

/-- The runs of the flushes at `cuts`, newest first. Each flush starts after the cut before it, the first after 0. -/
def flushedRuns (split : Splits) : List Nat → List Event → List (List Event)
  | [], _ => []
  | hi :: earlier, events => flushedRuns split earlier events ++ windowRuns split (earlier.headD 0) hi events

private theorem flushedRuns_cons (split : Splits) (hi : Nat) (earlier : List Nat) (events : List Event) :
    flushedRuns split (hi :: earlier) events =
      flushedRuns split earlier events ++ windowRuns split (earlier.headD 0) hi events := rfl

private theorem flushed_are_events (split : Splits) (events : List Event) (x : Event) :
    ∀ cuts : List Nat, (∃ rows ∈ flushedRuns split cuts events, x ∈ rows) → x ∈ events
  | [], ⟨_, run, _⟩ => False.elim (List.not_mem_nil run)
  | hi :: earlier, ⟨rows, run, has⟩ => by
    rw [flushedRuns_cons] at run
    rcases List.mem_append.mp run with old | new
    · exact flushed_are_events split events x earlier ⟨rows, old, has⟩
    · exact ((mem_windowRuns split _ hi events x).mp ⟨rows, new, has⟩).1

private theorem events_are_flushed (split : Splits) (events : List Event) (x : Event) (member : x ∈ events)
    (positive : 0 < x.order) :
    ∀ cuts : List Nat, x.order ≤ cuts.headD 0 → ∃ rows ∈ flushedRuns split cuts events, x ∈ rows
  | [], reached => by
    have none' : x.order ≤ 0 := reached
    omega
  | hi :: earlier, reached => by
    have below : x.order ≤ hi := reached
    rw [flushedRuns_cons]
    by_cases before : x.order ≤ earlier.headD 0
    · obtain ⟨rows, run, has⟩ := events_are_flushed split events x member positive earlier before
      exact ⟨rows, List.mem_append_left _ run, has⟩
    · obtain ⟨rows, run, has⟩ :=
        (mem_windowRuns split (earlier.headD 0) hi events x).mpr ⟨member, Nat.lt_of_not_le before, below⟩
      exact ⟨rows, List.mem_append_right _ run, has⟩

/-- The events that no flush at `cuts` wrote. They stay in the live index. -/
def unflushed (cuts : List Nat) (events : List Event) : List Event :=
  events.filter fun e => decide (¬ (0 < e.order ∧ e.order ≤ cuts.headD 0))

/-- The writer's runs: those of its flushes, and what is still live. -/
def flushChunks (split : Splits) (cuts : List Nat) (events : List Event) : List (List Event) :=
  unflushed cuts events :: flushedRuns split cuts events

/-- **The writer's chunking keeps exactly its events**, wherever it cuts and whenever its leaves split. -/
theorem flushChunks_partitions (split : Splits) (cuts : List Nat) : Partitions (flushChunks split cuts) := by
  intro events x
  constructor
  · intro member
    by_cases placed : 0 < x.order ∧ x.order ≤ cuts.headD 0
    · obtain ⟨rows, run, has⟩ := events_are_flushed split events x member placed.1 cuts placed.2
      exact ⟨rows, List.mem_cons_of_mem _ run, has⟩
    · exact ⟨unflushed cuts events, List.mem_cons_self .., List.mem_filter.mpr ⟨member, decide_eq_true placed⟩⟩
  · rintro ⟨rows, run, has⟩
    rcases List.mem_cons.mp run with live | flushed
    · rw [live] at has
      exact (List.mem_filter.mp has).1
    · exact flushed_are_events split events x cuts ⟨rows, flushed, has⟩

/-! ## The catalog -/

/-- The pages of the file that the flush of `(lo, hi]` writes. -/
def windowPages (erases : Event → Bool) (split : Splits) (lo hi : Nat) (events : List Event) : List File :=
  (windowRuns split lo hi events).filterMap fun rows => page erases rows false none

/-- A table's catalog that flushes at `cuts` built, newest first. `put` gives the pages written under a record. A flush
of a window without events writes no file. -/
inductive Flushed (erases : Event → Bool) (split : Splits) (events : List Event)
    (put : RTDB.Repr.Catalog.File → List File) : List Nat → TableCat → Prop where
  | start {catalog : TableCat} (empty : catalog.live = []) : Flushed erases split events put [] catalog
  | flush {cuts : List Nat} {catalog next : TableCat} {position hi : Nat} {pub : Publication}
      {file : RTDB.Repr.Catalog.File} (before : Flushed erases split events put cuts catalog)
      (inputs : pub.inputs = []) (outputs : pub.outputs = [file])
      (written : put file = windowPages erases split (cuts.headD 0) hi events)
      (applied : publish catalog position pub = (next, .applied)) :
      Flushed erases split events put (hi :: cuts) next
  | idle {cuts : List Nat} {catalog : TableCat} {hi : Nat} (before : Flushed erases split events put cuts catalog)
      (quiet : ∀ e ∈ events, ¬ (cuts.headD 0 < e.order ∧ e.order ≤ hi)) :
      Flushed erases split events put (hi :: cuts) catalog

/-- The pages under the live records are those of the flushed runs. -/
theorem Flushed.pages {erases : Event → Bool} {split : Splits} {events : List Event}
    {put : RTDB.Repr.Catalog.File → List File} {cuts : List Nat} {catalog : TableCat}
    (run : Flushed erases split events put cuts catalog) :
    ∀ f, (∃ c ∈ catalog.live, f ∈ put c) ↔
      ∃ rows ∈ flushedRuns split cuts events, page erases rows false none = some f := by
  induction run with
  | start empty =>
    intro f
    rw [empty]
    constructor
    · rintro ⟨_, live, _⟩
      exact False.elim (List.not_mem_nil live)
    · rintro ⟨_, run, _⟩
      exact False.elim (List.not_mem_nil run)
  | @flush cuts catalog next position hi pub file before inputs outputs written applied ih =>
    intro f
    rw [flushedRuns_cons]
    constructor
    · rintro ⟨c, live, has⟩
      rcases (applied_live_membership applied c).mp live with ⟨old, _⟩ | new
      · obtain ⟨rows, run, built⟩ := (ih f).mp ⟨c, old, has⟩
        exact ⟨rows, List.mem_append_left _ run, built⟩
      · rw [outputs] at new
        rw [List.mem_singleton.mp new, written] at has
        obtain ⟨rows, run, built⟩ := List.mem_filterMap.mp has
        exact ⟨rows, List.mem_append_right _ run, built⟩
    · rintro ⟨rows, run, built⟩
      rcases List.mem_append.mp run with old | new
      · obtain ⟨c, live, has⟩ := (ih f).mpr ⟨rows, old, built⟩
        refine ⟨c, (applied_live_membership applied c).mpr (Or.inl ⟨live, ?_⟩), has⟩
        rw [inputs]
        exact List.not_mem_nil
      · refine ⟨file, (applied_live_membership applied file).mpr (Or.inr ?_), ?_⟩
        · rw [outputs]
          exact List.mem_singleton_self file
        · rw [written]
          exact List.mem_filterMap.mpr ⟨rows, new, built⟩
  | @idle cuts catalog hi before quiet ih =>
    intro f
    rw [ih f, flushedRuns_cons]
    constructor
    · rintro ⟨rows, run, built⟩
      exact ⟨rows, List.mem_append_left _ run, built⟩
    · rintro ⟨rows, run, built⟩
      rcases List.mem_append.mp run with old | new
      · exact ⟨rows, old, built⟩
      · obtain ⟨s, summarized, _⟩ := page_some built
        cases rows with
        | nil => simp [RTDB.Repr.Summary.summarize, RTDB.Repr.Summary.summarizeDerived] at summarized
        | cons first rest =>
          obtain ⟨member, window⟩ := (mem_windowRuns split (cuts.headD 0) hi events first).mp
            ⟨first :: rest, new, List.mem_cons_self ..⟩
          exact False.elim (quiet first member window)

/-- **A catalog that flushes alone built lists exactly the writer's pages.** `decoded` is the boundary of the object store:
a live record opens to the pages written under it. -/
theorem flushed_lists {erases : Event → Bool} {split : Splits} {events : List Event}
    {put opens : RTDB.Repr.Catalog.File → List File} {cuts : List Nat}
    {m : RTDB.System.Multi.RecoveredImage.Material}
    (run : Flushed erases split events put cuts m.catalog.hot)
    (decoded : ∀ c ∈ m.catalog.hot.live, opens c = put c)
    (placed : ∀ e ∈ events, 0 < e.order ∧ e.order ≤ cuts.headD 0) :
    ListsBuilt erases (flushChunks split cuts) events opens m where
  wrote := fun c live f has => by
    rw [decoded c live] at has
    obtain ⟨rows, chunk, built⟩ := (run.pages f).mp ⟨c, live, has⟩
    exact ⟨rows, List.mem_cons_of_mem _ chunk, built⟩
  named := fun rows chunk nonempty => by
    rcases List.mem_cons.mp chunk with live | flushed
    · obtain ⟨x, has⟩ := List.exists_mem_of_ne_nil rows nonempty
      rw [live] at has
      obtain ⟨member, above⟩ := List.mem_filter.mp has
      exact absurd (placed x member) (of_decide_eq_true above)
    · obtain ⟨f, built⟩ := page_exists erases rows false none nonempty
      obtain ⟨c, live, has⟩ := (run.pages f).mpr ⟨rows, flushed, built⟩
      exact ⟨c, live, f, by rw [decoded c live]; exact has, built⟩

/-! ## The events of a served history -/

variable {V : Type}

theorem batchFrames_placed : ∀ (h : List (Database.Slot V)) (n : Nat), Positioned n h →
    ∀ g ∈ batchFrames h, n < g.pos ∧ g.pos ≤ n + h.length
  | [], _, _, g, member => by simp [batchFrames] at member
  | none :: rest, n, placed, g, member => by
    have later := batchFrames_placed rest (n + 1) (positioned_tail placed) g member
    simp only [List.length_cons]
    omega
  | some f :: rest, n, placed, g, member => by
    have here := positioned_head placed
    have later := batchFrames_placed rest (n + 1) (positioned_tail placed) g
    simp only [List.length_cons]
    simp only [batchFrames] at member
    by_cases batch : f.stored.entry.isBatch = true
    · rw [ite_eq_left batch] at member
      rcases List.mem_cons.mp member with same | inRest
      · rw [same]
        omega
      · have bounds := later inRest
        omega
    · rw [ite_eq_right batch] at member
      have bounds := later member
      omega

theorem positioned_take {h : List (Database.Slot V)} {n : Nat} (placed : Positioned n h) (k : Nat) :
    Positioned n (h.take k) := by
  intro i f found
  rw [List.getElem?_take] at found
  by_cases inside : i < k
  · rw [ite_eq_left inside] at found
    exact placed i f found
  · rw [ite_eq_right inside] at found
    cases found

/-- The events of one table through position `n`. -/
def prefixEvents (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (n : Nat) :
    List Event :=
  (batchFrames (h.take n)).flatMap (eventsOf iidOf table)

theorem prefixEvents_placed (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef)
    {h : List (Database.Slot V)} (placed : Positioned 0 h) (n : Nat) :
    ∀ e ∈ prefixEvents iidOf table h n, 0 < e.order ∧ e.order ≤ n := by
  intro e member
  obtain ⟨f, frame, inFrame⟩ := List.mem_flatMap.mp member
  have ranked := (stamps iidOf table f e inFrame).2
  have bounds := batchFrames_placed (h.take n) 0 (positioned_take placed n) f frame
  rw [List.length_take] at bounds
  rw [ranked]
  omega

/-- **`ListsBuilt` for the checkpoint at the newest cut `n` of a served history.** Every run of the model places its frames
(`LogkeeperJournal.frameAtPosition`). -/
theorem checkpoint_lists (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef)
    {h : List (Database.Slot V)} (placed : Positioned 0 h) {n : Nat} {earlier : List Nat}
    {erases : Event → Bool} {split : Splits} {put opens : RTDB.Repr.Catalog.File → List File}
    {m : RTDB.System.Multi.RecoveredImage.Material}
    (run : Flushed erases split (prefixEvents iidOf table h n) put (n :: earlier) m.catalog.hot)
    (decoded : ∀ c ∈ m.catalog.hot.live, opens c = put c) :
    ListsBuilt erases (flushChunks split (n :: earlier)) (prefixEvents iidOf table h n) opens m :=
  flushed_lists run decoded (prefixEvents_placed iidOf table placed n)

/-! ## 64-bit times -/

/-- Both ends of the event are values of a stored 64-bit field (`Timestamp(i64)`, microseconds). -/
def Stored64 (e : Event) : Prop := ∃ lo hi : Int64, e.lo = lo.toInt ∧ e.hi = hi.toInt

/-- **An event decoded from 64-bit fields is addressable**, so also every erasing one. -/
theorem decoded_addressable {e : Event} (stored : Stored64 e) : Addressable e := by
  obtain ⟨lo, hi, low, high⟩ := stored
  have least := lo.le_toInt
  have most := hi.toInt_lt
  unfold Addressable
  rw [low, high]
  simp only [RTDB.Repr.Span.all]
  omega

/-- Every erasing event of a served history is addressable once each event is read from 64-bit fields. -/
theorem served_addressable {erases : Event → Bool} {events : List Event} (stored : ∀ e ∈ events, Stored64 e) :
    ∀ e ∈ events, erases e = true → Addressable e :=
  fun e member _ => decoded_addressable (stored e member)

#print axioms flushChunks_partitions
#print axioms flushed_lists
#print axioms checkpoint_lists
#print axioms served_addressable

end RTDB.Read.FlushedPages
