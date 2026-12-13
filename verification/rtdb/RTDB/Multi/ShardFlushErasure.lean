import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §8 ("Flush"): each shard's flush masks its files under the erase ledgers, and home logs the chain's punctures,
as today's `cut_upload` and `publish_root_once` do.

(a) A ledger read (`refresh_ledgers_reading`) hands the lineage chain's erasures and the mark they stand at to the
shards' flushes (`Sharded::erasures` → `CatalogFlush::erasures`); `CatalogFlush::write` freezes a shard's live rows
masked under the erasures last handed (`freeze(hi)?.masking_erased(&erased, ..)`, today's `cut_upload` masking), so no
file it writes holds a version they erase (`a_shard_s_file_holds_no_version_the_last_handed_erasures_erase`). A shard
flush reads the ledgers afresh before it flushes (`shard_flush`, `shard_enforce_trim`: `refresh_ledgers_now`), so the
erasures handed are those of every entry written before the flush; that is the ledger read's, a premise here.
(b) Each write merges the mark its files were masked under into the flush's unrooted mark by `LedgerMark::earliest`
(pointwise `min`, `None` lowest); after home's root of roots, `shards_rooted` takes it (`take_unrooted`) and merges it
into the database's unrooted mark (`masked_under`) before `cover_unrooted` runs; `cover_unrooted` runs every issuer whose
newest entry `needs_masking` past the mark. So the held mark lies at or below the mark of every file written and not yet
covered (`a_step_keeps_the_marks`), and every erase newer than what a rooted file was masked under is run for that root
(`every_newer_erase_is_run_for_the_root`, `a_rooted_flush_s_files_are_covered`).
(c) `shard_punctures` appends each puncture `unlogged_punctures` names as a `Punctured` on home's stream
(`append_home_sections`) before `record_logged_puncture` records it, so at every point a crash may stop it, each recorded
puncture was appended (`every_recorded_puncture_was_appended`), and `last_masking` on home's log passes it (a premise:
the log's fold of `Punctured`).
(d) At N = 1 none of this runs: the ledger read hands nothing (`self.database.sharded` is `None`), `shards_rooted` takes
no shard mark, `shard_flush` is refused, and today's `cut_upload` masks and marks as before. Shell-bound, not modelled.

Production correspondence (`shells/shard-flush-erasure.json`):
- `rust/crates/shard/src/catalog_flush.rs`: `CatalogFlush::{erasures, write, take_unrooted}`.
- `rust/crates/shard/src/multi/sharded.rs`: `MultiDatabase::{shard_flush, shards_rooted, shard_punctures}`.
- `rust/crates/writer/src/pipeline/erasure.rs`: `ErasureWork::{masked_under, cover_unrooted, refresh_ledgers_reading}`.
- `rust/crates/fold-core/src/erasure/ledger_mark.rs`: `LedgerMark::earliest`; `rust/crates/reclaim/src/physical.rs`:
  `needs_masking`; `rust/crates/writer/src/pipeline/flush.rs`: `cut_upload` (N = 1).
-/

namespace RTDB.Multi.ShardFlushErasure

/-! ## (a) A shard's file is masked under the erasures last handed -/

/-- `masking_erased`: the frozen rows, as `(iid, version)`, without those the erasures erase. -/
def masked (erased rows : List (Nat × Nat)) : List (Nat × Nat) := rows.filter (fun r => decide (r ∉ erased))

theorem a_masked_file_holds_no_erased_version (erased rows : List (Nat × Nat)) :
    ∀ r ∈ masked erased rows, r ∉ erased := by
  intro r hr
  unfold masked at hr
  rw [List.mem_filter] at hr
  exact of_decide_eq_true hr.2

/-! ## Ledger marks -/

/-- A `LedgerMark`: each issuer's newest entry, `none` where it has none or the mark names no such issuer. -/
abbrev Mark := Nat → Option Nat

/-- `Option<u64>`'s order: `None` below every entry. -/
def OLe : Option Nat → Option Nat → Prop
  | none, _ => True
  | some _, none => False
  | some x, some y => x ≤ y

/-- `needs_masking(newest, masked)`: `newest > masked`. -/
def needs : Option Nat → Option Nat → Bool
  | none, _ => false
  | some _, none => true
  | some x, some y => decide (y < x)

/-- `Option<u64>::min`. -/
def omin : Option Nat → Option Nat → Option Nat
  | none, _ => none
  | some _, none => none
  | some x, some y => some (min x y)

theorem ole_refl : ∀ a : Option Nat, OLe a a
  | none => trivial
  | some x => Nat.le_refl x

theorem ole_trans : ∀ a b c : Option Nat, OLe a b → OLe b c → OLe a c
  | none, _, _, _, _ => trivial
  | some _, none, _, ab, _ => False.elim ab
  | some _, some _, none, _, bc => False.elim bc
  | some _, some _, some _, ab, bc => Nat.le_trans ab bc

theorem omin_le_left : ∀ a b : Option Nat, OLe (omin a b) a
  | none, _ => trivial
  | some _, none => trivial
  | some x, some y => Nat.min_le_left x y

theorem omin_le_right : ∀ a b : Option Nat, OLe (omin a b) b
  | none, _ => trivial
  | some _, none => trivial
  | some x, some y => Nat.min_le_right x y

/-- A newer entry than a mark is newer than every mark below it. -/
theorem needs_below : ∀ n u m : Option Nat, OLe u m → needs n m = true → needs n u = true
  | none, _, _, _, newer => newer
  | some _, none, _, _, _ => rfl
  | some _, some _, none, um, _ => False.elim um
  | some x, some z, some y, um, newer => by
    have lower : y < x := of_decide_eq_true newer
    exact decide_eq_true (Nat.lt_of_le_of_lt um lower)

/-- `unrooted.take().map_or_else(|| mark.clone(), |held| held.earliest(&mark))`, and `masked_under` alike. -/
def merge (held : Option Mark) (mark : Mark) : Mark :=
  match held with
  | none => mark
  | some h => fun i => omin (h i) (mark i)

theorem merge_le_mark (held : Option Mark) (mark : Mark) (i : Nat) : OLe (merge held mark i) (mark i) := by
  cases held with
  | none => exact ole_refl (mark i)
  | some h => exact omin_le_right (h i) (mark i)

theorem merge_le_held (h mark : Mark) (i : Nat) : OLe (merge (some h) mark i) (h i) := omin_le_left (h i) (mark i)

/-! ## (b) The unrooted mark reaches `cover_unrooted` -/

/-- The flush's state: the mark the erasures last handed stand at, `CatalogFlush::unrooted`, the database's
`flush_cut.unrooted`, and (ghost) the marks of the files written since the last take and of those taken but not yet
covered. -/
structure Flush where
  handed : Option Mark
  flushHeld : Option Mark
  dbHeld : Option Mark
  flushFiles : List Mark
  dbFiles : List Mark

inductive Step where
  /-- A ledger read hands the erasures and the mark they stand at (`CatalogFlush::erasures`). -/
  | hand (mark : Option Mark)
  /-- `CatalogFlush::write` writes files masked under the erasures handed, and merges their mark. -/
  | write
  /-- `shards_rooted` after home's root of roots: `take_unrooted`, then `masked_under`. -/
  | rooted

def Flush.step (f : Flush) : Step → Flush
  | .hand mark => { f with handed := mark }
  | .write =>
    match f.handed with
    | none => f
    | some m => { f with flushHeld := some (merge f.flushHeld m), flushFiles := m :: f.flushFiles }
  | .rooted =>
    { f with
      flushHeld := none,
      dbHeld := (match f.flushHeld with
        | none => f.dbHeld
        | some u => some (merge f.dbHeld u)),
      flushFiles := [],
      dbFiles := f.flushFiles ++ f.dbFiles }

/-- Each held mark lies at or below the mark of every file it holds for. -/
def Inv (f : Flush) : Prop :=
  (∀ m ∈ f.flushFiles, ∃ u, f.flushHeld = some u ∧ ∀ i, OLe (u i) (m i)) ∧
    (∀ m ∈ f.dbFiles, ∃ u, f.dbHeld = some u ∧ ∀ i, OLe (u i) (m i))

theorem a_fresh_flush_holds_the_invariant (handed : Option Mark) : Inv ⟨handed, none, none, [], []⟩ := by
  unfold Inv
  exact ⟨fun m hm => (by cases hm), fun m hm => by cases hm⟩

theorem a_step_keeps_the_marks (f : Flush) (s : Step) (inv : Inv f) : Inv (f.step s) := by
  unfold Inv at inv ⊢
  obtain ⟨inFlush, inDb⟩ := inv
  cases s with
  | hand mark => exact ⟨inFlush, inDb⟩
  | write =>
    cases hm : f.handed with
    | none =>
      have stepped : f.step .write = f := by
        simp only [Flush.step, hm]
      rw [stepped]
      exact ⟨inFlush, inDb⟩
    | some m =>
      have stepped : f.step .write =
          { f with flushHeld := some (merge f.flushHeld m), flushFiles := m :: f.flushFiles } := by
        simp only [Flush.step, hm]
      rw [stepped]
      refine ⟨?_, inDb⟩
      intro m' hm'
      refine ⟨merge f.flushHeld m, rfl, ?_⟩
      have listed : m' ∈ m :: f.flushFiles := hm'
      rcases List.mem_cons.mp listed with same | earlier
      · rw [same]
        exact merge_le_mark f.flushHeld m
      · obtain ⟨u, held, below⟩ := inFlush m' earlier
        rw [held]
        intro i
        exact ole_trans _ _ _ (merge_le_held u m i) (below i)
  | rooted =>
    cases hu : f.flushHeld with
    | none =>
      have empty : f.flushFiles = [] := by
        cases hf : f.flushFiles with
        | nil => rfl
        | cons m rest =>
          have listed : m ∈ f.flushFiles := by
            rw [hf]
            exact List.mem_cons_self ..
          obtain ⟨u, held, _⟩ := inFlush m listed
          rw [hu] at held
          cases held
      have stepped : f.step .rooted =
          { f with flushHeld := none, dbHeld := f.dbHeld, flushFiles := [], dbFiles := f.flushFiles ++ f.dbFiles } := by
        simp only [Flush.step, hu]
      rw [stepped]
      refine ⟨fun m hm => (by cases hm), ?_⟩
      intro m hm
      have joined : m ∈ f.flushFiles ++ f.dbFiles := hm
      rw [empty, List.nil_append] at joined
      exact inDb m joined
    | some u =>
      have stepped : f.step .rooted =
          { f with
            flushHeld := none
            dbHeld := some (merge f.dbHeld u)
            flushFiles := []
            dbFiles := f.flushFiles ++ f.dbFiles } := by
        simp only [Flush.step, hu]
      rw [stepped]
      refine ⟨fun m hm => (by cases hm), ?_⟩
      intro m hm
      refine ⟨merge f.dbHeld u, rfl, ?_⟩
      intro i
      have joined : m ∈ f.flushFiles ++ f.dbFiles := hm
      rcases List.mem_append.mp joined with written | taken
      · obtain ⟨w, held, below⟩ := inFlush m written
        rw [hu] at held
        have same : u = w := Option.some.inj held
        rw [← same] at below
        exact ole_trans _ _ _ (merge_le_mark f.dbHeld u i) (below i)
      · obtain ⟨w, held, below⟩ := inDb m taken
        rw [held]
        exact ole_trans _ _ _ (merge_le_held w u i) (below i)

theorem every_run_keeps_the_marks : ∀ (steps : List Step) (f : Flush), Inv f → Inv (steps.foldl Flush.step f)
  | [], _, inv => inv
  | s :: rest, f, inv => every_run_keeps_the_marks rest (f.step s) (a_step_keeps_the_marks f s inv)

/-- `cover_unrooted`: with no mark held it runs nothing; otherwise it runs issuer `i` iff `needs_masking(newest, mark)`. -/
def runs (held : Option Mark) (newest : Mark) (i : Nat) : Bool :=
  match held with
  | none => false
  | some u => needs (newest i) (u i)

/-- (b) Every erase newer than what a taken file was masked under is run by `cover_unrooted`. -/
theorem every_newer_erase_is_run_for_the_root {f : Flush} {m newest : Mark} {i : Nat} (inv : Inv f)
    (file : m ∈ f.dbFiles) (newer : needs (newest i) (m i) = true) : runs f.dbHeld newest i = true := by
  unfold Inv at inv
  obtain ⟨u, held, below⟩ := inv.2 m file
  rw [held]
  exact needs_below (newest i) (u i) (m i) (below i) newer

/-- (b) Once home's root of roots is appended, every file the shards' flushes wrote since the last take is covered: an
erase newer than its mark is run for the new root. -/
theorem a_rooted_flush_s_files_are_covered {f : Flush} {m newest : Mark} {i : Nat} (inv : Inv f)
    (file : m ∈ f.flushFiles) (newer : needs (newest i) (m i) = true) :
    runs (f.step .rooted).dbHeld newest i = true := by
  have joined : m ∈ f.flushFiles ++ f.dbFiles := List.mem_append.mpr (Or.inl file)
  exact every_newer_erase_is_run_for_the_root (a_step_keeps_the_marks f .rooted inv) joined newer

/-- (a) The file a write makes after a ledger read is masked under that read's erasures. -/
theorem a_shard_s_file_holds_no_version_the_last_handed_erasures_erase (erased rows : List (Nat × Nat)) :
    ∀ r ∈ masked erased rows, r ∉ erased :=
  a_masked_file_holds_no_erased_version erased rows

/-! ## (c) A puncture is appended before it is recorded -/

inductive Act where
  /-- `append_home_sections` of the `Punctured` of erase `e`. -/
  | append (e : Nat)
  /-- `record_logged_puncture` of erase `e`. -/
  | record (e : Nat)
  deriving DecidableEq

/-- `shard_punctures`: for each puncture, its append, then its record. -/
def program : List Nat → List Act
  | [] => []
  | e :: rest => .append e :: .record e :: program rest

def appended : List Act → List Nat
  | [] => []
  | .append e :: rest => e :: appended rest
  | .record _ :: rest => appended rest

def recorded : List Act → List Nat
  | [] => []
  | .append _ :: rest => recorded rest
  | .record e :: rest => e :: recorded rest

/-- (c) Wherever `shard_punctures` stops, every puncture it recorded is appended on home's stream. -/
theorem every_recorded_puncture_was_appended :
    ∀ (erases : List Nat) (k : Nat), ∀ x ∈ recorded ((program erases).take k), x ∈ appended ((program erases).take k)
  | [], k, x, hx => by simp [program, recorded] at hx
  | e :: rest, 0, x, hx => by simp [recorded] at hx
  | e :: rest, 1, x, hx => by simp [program, recorded, List.take_succ_cons] at hx
  | e :: rest, k + 2, x, hx => by
    simp only [program, List.take_succ_cons, recorded, appended] at hx ⊢
    rcases List.mem_cons.mp hx with same | later
    · rw [same]
      exact List.mem_cons_self ..
    · exact List.mem_cons_of_mem e (every_recorded_puncture_was_appended rest k x later)

/-! ## Controls -/

namespace Controls

/-- Mutation: frozen without masking: an erased version reaches the shard's file. -/
theorem freezing_without_masking_keeps_an_erased_version :
    (1, 1) ∈ ([(1, 1)] : List (Nat × Nat)) ∧ (1, 1) ∉ masked [(1, 1)] [(1, 1)] := by
  decide

/-- A flush whose handed erasures stand at entry 1 of every issuer. -/
def handedAtOne : Flush := ⟨some (fun _ => some 1), none, none, [], []⟩

/-- Mutation: `shards_rooted` drops the unrooted mark: an erase at 2, newer than the file's mark, is never run for the
root. -/
def rootedDropping (f : Flush) : Flush := { f with flushHeld := none, flushFiles := [], dbFiles := f.flushFiles ++ f.dbFiles }

theorem dropping_the_unrooted_mark_runs_no_newer_erase :
    runs (rootedDropping (handedAtOne.step .write)).dbHeld (fun _ => some 2) 0 = false ∧
      runs ((handedAtOne.step .write).step .rooted).dbHeld (fun _ => some 2) 0 = true := by
  decide

/-- Mutation: a later write's mark replaces the held one instead of merging by `earliest`: a file masked at entry 1 is
then held at entry 3, and an erase at 2 is not run for it. -/
def writeReplacing (f : Flush) : Flush :=
  match f.handed with
  | none => f
  | some m => { f with flushHeld := some m, flushFiles := m :: f.flushFiles }

theorem replacing_the_mark_misses_an_erase_of_an_earlier_file :
    runs (Flush.step (writeReplacing (Flush.step (writeReplacing handedAtOne) (.hand (some (fun _ => some 3)))))
        .rooted).dbHeld (fun _ => some 2) 0 = false ∧
      runs (Flush.step (Flush.step (Flush.step (handedAtOne.step .write) (.hand (some (fun _ => some 3)))) .write)
        .rooted).dbHeld (fun _ => some 2) 0 = true := by
  decide

/-- Mutation: the puncture recorded before it is appended: a crash between them loses the `Punctured`. -/
def programRecordingFirst : List Nat → List Act
  | [] => []
  | e :: rest => .record e :: .append e :: programRecordingFirst rest

theorem recording_first_loses_the_puncture_at_a_crash :
    recorded ((programRecordingFirst [5]).take 1) = [5] ∧ appended ((programRecordingFirst [5]).take 1) = [] := by
  decide

end Controls

end RTDB.Multi.ShardFlushErasure
