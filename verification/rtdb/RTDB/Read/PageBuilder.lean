import RTDB.Read.FileReach
import RTDB.Repr.Summary
import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

/-!
# RTDB.Read.PageBuilder

The page writer over `FileReach.File`, and the checkpoint catalog's files as its pages.

`FileReach` reads files by what their records say of their rows (`Described`). This module builds those records the
way the writer does: a page's ranges are the summary of its rows' headers (`metadata.rs` `summarize` over
`Summary::of_header`, projected by `Summary::page`), which `RTDB.Repr.Summary.summarize` models and link area
`page_summary` binds to `summary_step.rs` (`minimum_bound`, `maximum_bound`; `join_time` and `join_iid` take exactly
the least lower and the greatest upper end, Verus `page_summary`).

* `page`: one page of rows with its summary's ranges. `page_covers`: every row lies in them, the widening of an erase
  to all time included, for rows whose times are 64-bit (`Addressable`). `page_described`: a page is `Described`,
  its date given by the merge as `DatedFile.partial_history_bounds` requires (`merged`), and vacuously for a flushed
  page, which has no date.
* `build`: the writer over a table's events, one page per run of `chunks`. `build_keeps` and `build_described` are
  the two fields of Bijection's `SpineStore.Builds` for this builder.
* `listed`: the pages a checkpoint's catalog lists (`RecoveredImage.Material`, its hot catalog's live records), each
  opened from its record to the pages it holds. When the catalog lists the writer's pages over the prefix
  (`ListsBuilt`), its files hold exactly the prefix's events (`listed_keeps`, Bijection's `checkpointed`) and are described (`listed_described`,
  `cpDescribed`). `Read.FlushedPages` proves `Partitions` and `ListsBuilt` of the flush.

What stays read: that `summarize`'s `reduce` in `metadata.rs` folds `join_summary` over the headers in order, which is
`summarizeDerived`'s shape, and that a record opens to the page written under its digest (`PageBytes.read`).
-/

namespace RTDB.Read.PageBuilder

open RTDB.Read.FileReach
open RTDB.Read.DatedFile (partial_history_bounds closing)
open RTDB.Repr.Summary (Header summarize summarizeDerived summary_conservative)

/-- The header the writer records of one row (`metadata.rs` `PieceHeader`): entity, valid time and system time.
`erases` marks an erase, whose valid time the summary widens to all time. `FileReach` reads no position or recency. -/
def headerOf (erases : Event → Bool) (e : Event) : Header :=
  ⟨(e.iid : Int), e.lo, e.hi, e.start, none, none, erases e⟩

/-- The record of a page whose rows summarize to `s` (`Summary::page`). -/
def fileOf (rows : List Event) (capped : Bool) (date : Option Int) (s : RTDB.Repr.Summary.Summary) : File where
  rows := rows
  capped := capped
  date := date
  validFrom := s.validFrom.lower
  validTo := s.validTo.upper
  startFrom := s.systemFrom.lower
  startTo := s.systemFrom.upper
  iidLo := s.iids.lower.toNat
  iidHi := s.iids.upper.toNat

/-- One page as the writer builds it. An empty run has no summary and no page. -/
def page (erases : Event → Bool) (rows : List Event) (capped : Bool) (date : Option Int) : Option File :=
  (summarize (rows.map (headerOf erases))).map (fileOf rows capped date)

/-- A row's times fit the 64-bit range the writer stores, so the all-time span of an erase holds them. -/
def Addressable (e : Event) : Prop :=
  RTDB.Repr.Span.all.lower ≤ e.lo ∧ e.hi ≤ RTDB.Repr.Span.all.upper

theorem summarize_cons (h : Header) (hs : List Header) : ∃ s, summarize (h :: hs) = some s := by
  cases tail : summarizeDerived (hs.map (RTDB.Repr.Summary.Summary.ofHeader ∘ RTDB.Repr.Summary.Header.normalized)) with
  | none =>
    exact ⟨(RTDB.Repr.Summary.Summary.ofHeader ∘ RTDB.Repr.Summary.Header.normalized) h, by
      simp only [summarize, List.map_cons, summarizeDerived, tail]⟩
  | some t =>
    exact ⟨((RTDB.Repr.Summary.Summary.ofHeader ∘ RTDB.Repr.Summary.Header.normalized) h).join t, by
      simp only [summarize, List.map_cons, summarizeDerived, tail]⟩

theorem page_some {erases : Event → Bool} {rows : List Event} {capped : Bool} {date : Option Int} {f : File}
    (built : page erases rows capped date = some f) :
    ∃ s, summarize (rows.map (headerOf erases)) = some s ∧ fileOf rows capped date s = f := by
  unfold page at built
  cases summarized : summarize (rows.map (headerOf erases)) with
  | none =>
    rw [summarized] at built
    simp at built
  | some s =>
    rw [summarized] at built
    exact ⟨s, rfl, Option.some.inj built⟩

/-- Every nonempty run is a page. -/
theorem page_exists (erases : Event → Bool) (rows : List Event) (capped : Bool) (date : Option Int)
    (nonempty : rows ≠ []) : ∃ f, page erases rows capped date = some f := by
  cases rows with
  | nil => exact absurd rfl nonempty
  | cons first rest =>
    obtain ⟨s, summarized⟩ := summarize_cons (headerOf erases first) (rest.map (headerOf erases))
    refine ⟨fileOf (first :: rest) capped date s, ?_⟩
    unfold page
    rw [List.map_cons, summarized]
    rfl

/-- **A page's ranges hold its rows**: entity, valid time and system time, an erase's widened valid time included. -/
theorem page_covers {erases : Event → Bool} {rows : List Event} {capped : Bool} {date : Option Int} {f : File}
    (built : page erases rows capped date = some f) (addressable : ∀ e ∈ rows, erases e = true → Addressable e) :
    ∀ e ∈ f.rows, (f.iidLo ≤ e.iid ∧ e.iid ≤ f.iidHi) ∧ (f.validFrom ≤ e.lo ∧ e.hi ≤ f.validTo) ∧
      (f.startFrom ≤ e.start ∧ e.start ≤ f.startTo) := by
  obtain ⟨s, summarized, rfl⟩ := page_some built
  intro e member
  have inRows : e ∈ rows := member
  obtain ⟨iid, lower, upper, start, -, -, -⟩ :=
    summary_conservative summarized (List.mem_map_of_mem (f := headerOf erases) inRows)
  simp only [RTDB.Repr.Summary.Bounds.covers] at iid lower upper start
  cases erased : erases e with
  | false =>
    simp [RTDB.Repr.Summary.Header.normalized, headerOf, erased] at iid lower upper start
    simp only [fileOf]
    omega
  | true =>
    have wide := addressable e inRows erased
    simp [Addressable, RTDB.Repr.Summary.Header.normalized, headerOf, erased] at iid lower upper start wide
    simp only [fileOf]
    omega

/-- **A built page is described.** Its ranges hold its rows (`page_covers`), and a date the merge took from part of
the closers bounds every row over the whole table (`DatedFile.partial_history_bounds`). -/
theorem page_described {events : List Event} {top : Int} {erases : Event → Bool} {rows : List Event} {capped : Bool}
    {date : Option Int} {f : File} (built : page erases rows capped date = some f)
    (addressable : ∀ e ∈ rows, erases e = true → Addressable e)
    (merged : capped = false → ∀ d, date = some d → ∀ e ∈ rows, ∀ v, e.lo ≤ v → v < e.hi →
      ∃ seen : List Int, (∀ t ∈ seen, t ∈ closers events e v) ∧ min (v + 1) (closing top seen) ≤ d) :
    Described events top f := by
  have covers := page_covers built addressable
  obtain ⟨s, _, rfl⟩ := page_some built
  exact {
    iids := fun e member => (covers e member).1
    valid := fun e member => (covers e member).2.1
    starts := fun e member => (covers e member).2.2
    dated := fun isCapped d isDated e member v lo hi => by
      obtain ⟨seen, known, bound⟩ := merged isCapped d isDated e member v lo hi
      exact partial_history_bounds (lo := e.lo) known bound
        ⟨e.lo, v + 1, closing top (closers events e v)⟩ (List.mem_singleton_self _) }

/-! ## The writer over a table's events -/

/-- The runs hold exactly the rows. The Rust spec `cuts` of `format/src/trie/walk_step.rs` is this statement, over the
row numbers of a live table (link area `trie_insert`), and Verus proves it of the leaves that a flush writes. -/
def Cuts {α : Type} (runs : List (List α)) (rows : List α) : Prop := ∀ x, x ∈ rows ↔ ∃ run ∈ runs, x ∈ run

/-- What the rows stand for is cut as the rows are. -/
theorem Cuts.map {α β : Type} {runs : List (List α)} {rows : List α} (cut : Cuts runs rows) (f : α → β) :
    Cuts (runs.map (List.map f)) (rows.map f) := by
  intro y
  constructor
  · intro member
    obtain ⟨x, inRows, rfl⟩ := List.mem_map.mp member
    obtain ⟨run, inRuns, has⟩ := (cut x).mp inRows
    exact ⟨run.map f, List.mem_map.mpr ⟨run, inRuns, rfl⟩, List.mem_map.mpr ⟨x, has, rfl⟩⟩
  · rintro ⟨_, inRuns, has⟩
    obtain ⟨run, member, rfl⟩ := List.mem_map.mp inRuns
    obtain ⟨x, inRun, rfl⟩ := List.mem_map.mp has
    exact List.mem_map.mpr ⟨x, (cut x).mpr ⟨run, member, inRun⟩, rfl⟩

/-- `chunks` cuts any list of events into runs that hold exactly its events. -/
def Partitions (chunks : List Event → List (List Event)) : Prop :=
  ∀ events, Cuts (chunks events) events

/-- The writer: one flushed page, uncapped and undated, of each nonempty run. -/
def build (erases : Event → Bool) (chunks : List Event → List (List Event)) (events : List Event) : List File :=
  (chunks events).filterMap fun rows => page erases rows false none

/-- **The writer keeps exactly its events** (`SpineStore.Builds.keeps`). -/
theorem build_keeps {erases : Event → Bool} {chunks : List Event → List (List Event)} (partition : Partitions chunks)
    (events : List Event) (x : Event) : x ∈ rowsOf (build erases chunks events) ↔ x ∈ events := by
  rw [mem_rowsOf, partition events x]
  constructor
  · rintro ⟨f, member, held⟩
    obtain ⟨rows, chunk, built⟩ := List.mem_filterMap.mp member
    obtain ⟨s, _, rfl⟩ := page_some built
    exact ⟨rows, chunk, held⟩
  · rintro ⟨rows, chunk, held⟩
    obtain ⟨f, built⟩ := page_exists erases rows false none (List.ne_nil_of_mem held)
    obtain ⟨s, _, rfl⟩ := page_some built
    exact ⟨_, List.mem_filterMap.mpr ⟨rows, chunk, built⟩, held⟩

/-- **The writer's pages are described** over the events it was given (`SpineStore.Builds.described`). A flushed page
has no date, so the merge's dating premise is vacuous. -/
theorem build_described {erases : Event → Bool} {chunks : List Event → List (List Event)} (partition : Partitions chunks)
    {events : List Event} {top : Int} (addressable : ∀ e ∈ events, erases e = true → Addressable e) :
    ∀ f ∈ build erases chunks events, Described events top f := by
  intro f member
  obtain ⟨rows, chunk, built⟩ := List.mem_filterMap.mp member
  exact page_described built (fun e inRows => addressable e ((partition events e).mpr ⟨rows, chunk, inRows⟩))
    (fun _ d dated => by cases dated)

/-! ## The checkpoint catalog's files -/

open RTDB.System.Multi.RecoveredImage (Material)

/-- The pages a checkpoint's catalog lists: each live record of its hot catalog names one stored file, and `opens` gives
the pages of that file (read under its digest). A flushed file has a page for each leaf of its table's trie. -/
def listed (opens : RTDB.Repr.Catalog.File → List File) (m : Material) : List File :=
  m.catalog.hot.live.flatMap opens

/-- The catalog lists the writer's pages over `events`: each page of a live record is one the writer built from a run of
them (`wrote`), and the page of each nonempty run is in some live record (`named`). -/
structure ListsBuilt (erases : Event → Bool) (chunks : List Event → List (List Event)) (events : List Event)
    (opens : RTDB.Repr.Catalog.File → List File) (m : Material) : Prop where
  wrote : ∀ c ∈ m.catalog.hot.live, ∀ f ∈ opens c, ∃ rows ∈ chunks events, page erases rows false none = some f
  named : ∀ rows ∈ chunks events, rows ≠ [] →
    ∃ c ∈ m.catalog.hot.live, ∃ f ∈ opens c, page erases rows false none = some f

/-- **The catalog's files hold exactly the prefix's events** (Bijection `SpineStore`'s `checkpointed`). -/
theorem listed_keeps {erases : Event → Bool} {chunks : List Event → List (List Event)} (partition : Partitions chunks)
    {events : List Event} {opens : RTDB.Repr.Catalog.File → List File} {m : Material}
    (lists : ListsBuilt erases chunks events opens m) (x : Event) :
    x ∈ rowsOf (listed opens m) ↔ x ∈ events := by
  rw [mem_rowsOf, partition events x]
  constructor
  · rintro ⟨f, member, held⟩
    obtain ⟨c, live, opened⟩ := List.mem_flatMap.mp member
    obtain ⟨rows, chunk, built⟩ := lists.wrote c live f opened
    obtain ⟨s, _, rfl⟩ := page_some built
    exact ⟨rows, chunk, held⟩
  · rintro ⟨rows, chunk, held⟩
    obtain ⟨c, live, f, opened, built⟩ := lists.named rows chunk (List.ne_nil_of_mem held)
    obtain ⟨s, _, rfl⟩ := page_some built
    exact ⟨_, List.mem_flatMap.mpr ⟨c, live, opened⟩, held⟩

/-- **The catalog's files are described** over the prefix's events (`cpDescribed`). -/
theorem listed_described {erases : Event → Bool} {chunks : List Event → List (List Event)}
    (partition : Partitions chunks) {events : List Event} {top : Int}
    {opens : RTDB.Repr.Catalog.File → List File} {m : Material} (lists : ListsBuilt erases chunks events opens m)
    (addressable : ∀ e ∈ events, erases e = true → Addressable e) :
    ∀ f ∈ listed opens m, Described events top f := by
  intro f member
  obtain ⟨c, live, opened⟩ := List.mem_flatMap.mp member
  obtain ⟨rows, chunk, built⟩ := lists.wrote c live f opened
  exact page_described built (fun e inRows => addressable e ((partition events e).mpr ⟨rows, chunk, inRows⟩))
    (fun _ d dated => by cases dated)

#print axioms page_described
#print axioms build_keeps
#print axioms build_described
#print axioms listed_keeps
#print axioms listed_described

end RTDB.Read.PageBuilder
