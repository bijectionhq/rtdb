import RTDB.Read.CatalogHistory
import RTDB.System.Multi.RecoveredImage
import RTDB.System.Compose.StampedHistory

set_option autoImplicit false

/-!
# RTDB.System.Compose.CatalogHistory

System composition of `RTDB.Read.PageBuilder` and `RTDB.Read.CatalogHistory` over
`RTDB.System.Multi.RecoveredImage.Material` and `RTDB.System.Compose.StampedHistory`.
Kept under `RTDB.System.Compose` so component modules under `RTDB.Read` stay outside the
`RTDB.System` composition boundary while preserving the `RTDB.Read.PageBuilder` and
`RTDB.Read.CatalogHistory` declaration namespaces.
-/

namespace RTDB.Read.PageBuilder

open RTDB.Read.FileReach (File)
open RTDB.System.Multi.RecoveredImage (Material)

/-- The pages a checkpoint's catalog lists: each live record of its hot catalog names one stored file, and `opens` gives
the pages of that file (read under its digest). A flushed file has a page for each leaf of its table's trie. -/
def listed (opens : RTDB.Repr.Catalog.File → List File) (m : Material) : List File :=
  m.catalog.hot.live.flatMap opens

end RTDB.Read.PageBuilder

namespace RTDB.Read.CatalogHistory

open RTDB.Read.FileReach
open RTDB.Read.PageBuilder
open RTDB.Repr.Catalog (TableCat Publication publish)
open RTDB.System.Multi.RecoveredImage (Material)

/-! ## After a recovery -/

private theorem same_pages {opens put : Pages} : ∀ records : List RTDB.Repr.Catalog.File,
    (∀ c ∈ records, opens c = put c) → records.flatMap opens = records.flatMap put
  | [], _ => rfl
  | c :: rest, same => by
    rw [List.flatMap_cons, List.flatMap_cons, same c (List.mem_cons_self ..),
      same_pages rest fun x member => same x (List.mem_cons_of_mem _ member)]

theorem listed_pages {opens put : Pages} {m : Material} (decoded : ∀ c ∈ m.catalog.hot.live, opens c = put c) :
    listed opens m = m.catalog.hot.live.flatMap put := same_pages _ decoded

/-- **A point read of a recovered checkpoint** shows what the events under its cut show. -/
theorem recovered_point_reads {erases : Event → Bool} {top : Int} {put opens : Pages} {horizon : Int}
    {events : List Event} {m : Material} (run : Catalogued erases top put horizon events m.catalog.hot)
    (decoded : ∀ c ∈ m.catalog.hot.live, opens c = put c) {opened : List File} {floor valid cut : Int} {iid : Nat}
    (sub : ∀ f ∈ opened, f ∈ listed opens m)
    (reaches : ∀ f ∈ listed opens m, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened)
    (before : cut < top) (admitted : horizon ≤ cut) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut)
    {e : Event} (asked : e.iid = iid) :
    Current (standing erases (rowsOf opened)) e valid cut ↔ Current (standing erases events) e valid cut := by
  rw [listed_pages decoded] at sub reaches
  exact catalog_point_reads run sub reaches before admitted fromValid fromCut asked

/-! ## The events of a served history -/

open RTDB.System.Compose
open RTDB.System.Compose.StampedHistory (batchFrames eventsOf)

variable {V : Type}

/-- The rank of an erase at `position`. One whose `bound` is its own position takes every version before it, those of its own
batch too. One with a lower `bound` takes the versions of the commits before `bound`. `Core.Temporal.History` lowers an
erase in the same way. -/
def eraseRank (bound position ordinal : Nat) : Rank := if bound < position then ⟨bound, 0⟩ else ⟨position, ordinal⟩

/-- The erases of `table` in a frame, one for each entity that they name. -/
def erasuresOf (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) : List Event :=
  match f.stored.entry with
  | .batch b => b.ops.zipIdx.flatMap fun x =>
      match x.1 with
      | .erase scope bound =>
        if scope.table = table then
          scope.iids.map fun iid => ⟨iidOf iid, RTDB.Repr.Span.all.lower, RTDB.Repr.Span.all.upper, b.t,
            eraseRank bound f.pos x.2⟩
        else []
      | _ => []
  | _ => []

theorem erasure_spans_all_time (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) :
    ∀ o ∈ erasuresOf iidOf table f, Addressable o := by
  unfold erasuresOf
  cases f.stored.entry with
  | batch b =>
    try dsimp only
    intro o member
    obtain ⟨_op, _, made⟩ := List.mem_flatMap.mp member
    split at made
    · split at made
      · obtain ⟨_, _, rfl⟩ := List.mem_map.mp made
        exact ⟨Int.le_refl _, Int.le_refl _⟩
      · cases made
    · cases made
  | _ =>
    intro o member
    simp at member

/-- What a frame stores of a table: its versions and its erases. -/
def storedOf (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) : List Event :=
  eventsOf iidOf table f ++ erasuresOf iidOf table f

/-- The events of one table through position `n`, erases included. -/
def prefixEvents (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (n : Nat) :
    List Event :=
  (batchFrames (h.take n)).flatMap (storedOf iidOf table)

/-- The events of the window `(n, m]`, which the flush at `m` writes. -/
def windowEvents (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (n m : Nat) :
    List Event :=
  (batchFrames ((h.take m).drop n)).flatMap (storedOf iidOf table)

/-- The erases of a whole history. -/
def erasesIn (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (e : Event) : Bool :=
  decide (e ∈ (batchFrames h).flatMap (erasuresOf iidOf table))

theorem erases_span_all_time (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) :
    ∀ e, erasesIn iidOf table h e = true → Addressable e := by
  intro e marks
  obtain ⟨f, _, member⟩ := List.mem_flatMap.mp (of_decide_eq_true marks)
  exact erasure_spans_all_time iidOf table f e member

theorem batchFrames_append : ∀ a b : List (Database.Slot V), batchFrames (a ++ b) = batchFrames a ++ batchFrames b
  | [], b => rfl
  | none :: rest, b => by
    simp only [List.cons_append, batchFrames]
    exact batchFrames_append rest b
  | some f :: rest, b => by
    simp only [List.cons_append, batchFrames]
    rw [batchFrames_append rest b]
    by_cases batch : f.stored.entry.isBatch = true
    · rw [ite_eq_left batch, ite_eq_left batch, List.cons_append]
    · rw [ite_eq_right batch, ite_eq_right batch]

theorem prefix_grows (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) {n m : Nat}
    (later : n ≤ m) : prefixEvents iidOf table h m = prefixEvents iidOf table h n ++ windowEvents iidOf table h n m := by
  have parts : h.take n ++ (h.take m).drop n = h.take m := by
    have whole := List.take_append_drop n (h.take m)
    rw [List.take_take, Nat.min_eq_left later] at whole
    exact whole
  unfold prefixEvents windowEvents
  rw [← List.flatMap_append, ← batchFrames_append, parts]

/-- **A flush of a served history** takes the catalog from the cut `n` to the cut `m`. -/
theorem flush_window (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) {h : List (Database.Slot V)} {n m : Nat}
    (later : n ≤ m) {top floor : Int} {put : Pages} {catalog next : TableCat} {position : Nat} {pub : Publication}
    {file : RTDB.Repr.Catalog.File} {runs : List (List Event)}
    (before : Catalogued (erasesIn iidOf table h) top put floor (prefixEvents iidOf table h n) catalog)
    (inputs : pub.inputs = []) (outputs : pub.outputs = [file]) (cut : Cuts runs (windowEvents iidOf table h n m))
    (written : put file = runs.filterMap fun rows => page (erasesIn iidOf table h) rows false none)
    (applied : publish catalog position pub = (next, .applied)) :
    Catalogued (erasesIn iidOf table h) top put floor (prefixEvents iidOf table h m) next := by
  rw [prefix_grows iidOf table h later]
  exact before.flush inputs outputs cut written (fun e _ marks => erases_span_all_time iidOf table h e marks) applied

/-- **What a serving head reads.** The catalog covers the history through `n`, and the pages of the replayed tail are cut from the
events of `(n, m]`. Together they hold the history through `m`, and their records describe it, which is what
`held_point_reads` and `held_scan_reads` take. -/
theorem served_head (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) {h : List (Database.Slot V)} {n m : Nat}
    (later : n ≤ m) {top floor : Int} {put : Pages} {catalog : TableCat} {runs : List (List Event)}
    (run : Catalogued (erasesIn iidOf table h) top put floor (prefixEvents iidOf table h n) catalog)
    (cut : Cuts runs (windowEvents iidOf table h n m)) :
    Holds (erasesIn iidOf table h) floor (prefixEvents iidOf table h m)
        (rowsOf (catalog.live.flatMap put ++ tailPages (erasesIn iidOf table h) runs)) ∧
      ∀ f ∈ catalog.live.flatMap put ++ tailPages (erasesIn iidOf table h) runs,
        Described (prefixEvents iidOf table h m) top f ∧ Unmarked (erasesIn iidOf table h) f := by
  rw [prefix_grows iidOf table h later]
  exact held_with_tail run.holds run.records cut fun e _ marks => erases_span_all_time iidOf table h e marks

/-- The leaves of the live index of a head that replayed `frames` over an empty index, one insert for each frame.
`grown` is what Verus `trie_insert` proves of an insert and of the leaves that a walk lists: the old rows and the new ones. -/
inductive LiveLeaves (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) :
    List (RTDB.Core.Framed V) → List (List Event) → Prop where
  | empty : LiveLeaves iidOf table [] []
  | insert {frames : List (RTDB.Core.Framed V)} {runs next : List (List Event)} (f : RTDB.Core.Framed V)
      (before : LiveLeaves iidOf table frames runs)
      (grown : ∀ x, (∃ run ∈ next, x ∈ run) ↔ (∃ run ∈ runs, x ∈ run) ∨ x ∈ storedOf iidOf table f) :
      LiveLeaves iidOf table (frames ++ [f]) next

/-- The leaves cut the events of the frames that were replayed. -/
theorem LiveLeaves.cuts {iidOf : RTDB.Core.Iid → Nat} {table : RTDB.Core.TableRef} {frames : List (RTDB.Core.Framed V)}
    {runs : List (List Event)} (live : LiveLeaves iidOf table frames runs) :
    Cuts runs (frames.flatMap (storedOf iidOf table)) := by
  induction live with
  | empty =>
    intro x
    constructor
    · intro member
      cases member
    · rintro ⟨_, member, _⟩
      cases member
  | insert f _ grown ih =>
    intro x
    rw [grown x, List.flatMap_append, List.mem_append, ← ih x, List.flatMap_cons, List.flatMap_nil, List.append_nil]

/-- **What a serving head reads, from the frames that it replayed**: `served_head`, where each frame of the window `(n, m]`
was inserted once into an index that was empty at `n`. -/
theorem replayed_head (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) {h : List (Database.Slot V)} {n m : Nat}
    (later : n ≤ m) {top floor : Int} {put : Pages} {catalog : TableCat} {runs : List (List Event)}
    (run : Catalogued (erasesIn iidOf table h) top put floor (prefixEvents iidOf table h n) catalog)
    (live : LiveLeaves iidOf table (batchFrames ((h.take m).drop n)) runs) :
    Holds (erasesIn iidOf table h) floor (prefixEvents iidOf table h m)
        (rowsOf (catalog.live.flatMap put ++ tailPages (erasesIn iidOf table h) runs)) ∧
      ∀ f ∈ catalog.live.flatMap put ++ tailPages (erasesIn iidOf table h) runs,
        Described (prefixEvents iidOf table h m) top f ∧ Unmarked (erasesIn iidOf table h) f :=
  served_head iidOf table later run live.cuts

theorem eraseRank_low (bound position ordinal : Nat) : (eraseRank bound position ordinal).position ≤ position := by
  unfold eraseRank
  split
  · exact Nat.le_of_lt (by assumption)
  · exact Nat.le_refl _

/-- An erase of a frame starts at the time of the frame, ranks no higher than its commit, and spans all time. -/
theorem erasure_stamps (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) :
    ∀ o ∈ erasuresOf iidOf table f, o.start = StampedHistory.frameTime f ∧ o.order.position ≤ f.pos ∧
      o.lo = RTDB.Repr.Span.all.lower ∧ o.hi = RTDB.Repr.Span.all.upper := by
  unfold erasuresOf StampedHistory.frameTime
  cases f.stored.entry with
  | batch b =>
    try dsimp only
    intro o member
    obtain ⟨_op, _, made⟩ := List.mem_flatMap.mp member
    split at made
    · split at made
      · obtain ⟨_, _, rfl⟩ := List.mem_map.mp made
        exact ⟨rfl, eraseRank_low _ _ _, rfl, rfl⟩
      · cases made
    · cases made
  | _ =>
    intro o member
    simp at member

/-- What a frame stores starts at its time and ranks no higher than its commit. Its versions rank at its commit. -/
theorem stored_stamps (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (f : RTDB.Core.Framed V) {e : Event}
    (member : e ∈ storedOf iidOf table f) :
    e.start = StampedHistory.frameTime f ∧ e.order.position ≤ f.pos ∧
      (e ∉ erasuresOf iidOf table f → e.order.position = f.pos) := by
  rcases List.mem_append.mp member with version | erase
  · obtain ⟨start, rank⟩ := StampedHistory.stamps iidOf table f e version
    exact ⟨start, Nat.le_of_eq rank, fun _ => rank⟩
  · obtain ⟨start, rank, _⟩ := erasure_stamps iidOf table f e erase
    exact ⟨start, rank, fun no => (no erase).elim⟩

private theorem earlier_frame {frames : List (RTDB.Core.Framed V)}
    (rises : frames.Pairwise fun a b => StampedHistory.frameTime a ≤ StampedHistory.frameTime b ∧ a.pos < b.pos) :
    ∀ f ∈ frames, ∀ g ∈ frames, StampedHistory.frameTime f < StampedHistory.frameTime g → f.pos < g.pos := by
  induction frames with
  | nil =>
    intro f member
    cases member
  | cons first rest ih =>
    obtain ⟨below, later⟩ := List.pairwise_cons.mp rises
    intro f fm g gm before
    rcases List.mem_cons.mp fm with rfl | fr
    · rcases List.mem_cons.mp gm with rfl | gr
      · exact (Int.lt_irrefl _ before).elim
      · exact (below g gr).2
    · rcases List.mem_cons.mp gm with rfl | gr
      · exact (Int.lt_irrefl _ (Int.lt_of_lt_of_le before (below f fr).1)).elim
      · exact ih later f fr g gr before

/-- **A served history is ordered as a scan needs**, whatever bounds its erases have. The times of its batches do not fall and
their positions rise. Two batches may share a time (`StampedHistory.served_monotone` gives more). -/
theorem served_ordered (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) {h : List (Database.Slot V)}
    (rises : (batchFrames h).Pairwise fun a b =>
      StampedHistory.frameTime a ≤ StampedHistory.frameTime b ∧ a.pos < b.pos) (n : Nat) :
    ∀ a ∈ prefixEvents iidOf table h n, ∀ b ∈ prefixEvents iidOf table h n, erasesIn iidOf table h b = false →
      a.iid = b.iid → a.start < b.start → a.order < b.order := by
  have within : ∀ f ∈ batchFrames (h.take n), f ∈ batchFrames h := by
    intro f member
    have parts := batchFrames_append (h.take n) (h.drop n)
    rw [List.take_append_drop] at parts
    rw [parts]
    exact List.mem_append_left _ member
  intro a am b bm plain _ before
  obtain ⟨f, fm, af⟩ := List.mem_flatMap.mp am
  obtain ⟨g, gm, bg⟩ := List.mem_flatMap.mp bm
  obtain ⟨astart, arank, _⟩ := stored_stamps iidOf table f af
  obtain ⟨bstart, _, exact_⟩ := stored_stamps iidOf table g bg
  have version : b ∉ erasuresOf iidOf table g := fun erase =>
    of_decide_eq_false plain (List.mem_flatMap.mpr ⟨g, within g gm, erase⟩)
  have brank := exact_ version
  rw [astart, bstart] at before
  have lower := earlier_frame rises f (within f fm) g (within g gm) before
  exact Rank.lt_def.mpr (Or.inl (Nat.lt_of_le_of_lt arank (brank.symm ▸ lower)))

/-- Every erase of a served history spans the times of a scan. -/
theorem served_spans (iidOf : RTDB.Core.Iid → Nat) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) {lo hi : Int}
    (low : RTDB.Repr.Span.all.lower ≤ lo) (high : hi ≤ RTDB.Repr.Span.all.upper) (n : Nat) :
    ∀ o ∈ prefixEvents iidOf table h n, erasesIn iidOf table h o = true → o.lo ≤ lo ∧ hi ≤ o.hi := by
  intro o _ marks
  obtain ⟨f, _, member⟩ := List.mem_flatMap.mp (of_decide_eq_true marks)
  obtain ⟨_, _, first, last⟩ := erasure_stamps iidOf table f o member
  rw [first, last]
  exact ⟨low, high⟩

#print axioms recovered_point_reads
#print axioms flush_window
#print axioms served_head
#print axioms served_ordered

end RTDB.Read.CatalogHistory
