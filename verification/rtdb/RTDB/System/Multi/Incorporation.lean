import RTDB.System.Compose.Database
import RTDB.System.Multi.NonemptySuffix

set_option autoImplicit false

namespace RTDB.System.Multi.Incorporation

open RecoveredImage
open Core.Resolve
open Compose.Database

variable {B V A : Type} {src : Source B V A} {after : Nat}
  {before installed : Material} {items : Chunk V A} {changed : List Nat}

/-- The starting position is physical coverage. Only strict file admissions
are charged to the image. An intervening item must be silent at its own
predecessor, including the ledger pass performed even for a noop. -/
inductive Ordered (source : Source B V A) :
    Nat → Material → Chunk V A → List Nat → Material → Prop where
  | done (n : Nat) (m : Material) : Ordered source n m [] [] m
  | quiet {n m item rest positions result}
      (silent : Record.Item.events item = [])
      (fixed : advance source (some m) [item] = some m)
      (later : Ordered source (n + 1) m rest positions result) :
      Ordered source n m (item :: rest) positions result
  | publication {n m next v output rest positions result}
      (step : advance source (some m)
        [.control v (.material (.catalog (.publication output)))] = some next)
      (strict : next ≠ m) (debt : next.owed = m.owed)
      (later : Ordered source (n + 1) next rest positions result) :
      Ordered source n m (.control v (.material (.catalog (.publication output))) :: rest)
        ((n + 1) :: positions) result

theorem Ordered.bounds (h : Ordered src after before items changed installed) :
    ∀ p ∈ changed, after < p ∧ p ≤ after + items.length := by
  induction h with
  | done => simp
  | quiet _ _ _ ih =>
    intro p member
    have := ih p member
    rw [List.length_cons]
    omega
  | publication _ _ _ _ ih =>
    intro p member
    rw [List.length_cons]
    rcases List.mem_cons.mp member with rfl | later
    · omega
    · have := ih p later
      omega

theorem Ordered.unique_positions (h : Ordered src after before items changed installed) :
    changed.Nodup := by
  induction h with
  | done => exact List.nodup_nil
  | quiet _ _ _ ih => exact ih
  | publication _ _ _ later ih =>
    exact List.nodup_cons.mpr ⟨fun member => (Nat.lt_irrefl _) (later.bounds _ member).1, ih⟩

/-- Every consumed occurrence has a unique classification, even if the
competing account proposes a different final image. -/
theorem Ordered.charges (h : Ordered src after before items changed installed)
    {positions : List Nat} {result : Material}
    (other : Ordered src after before items positions result) : positions = changed := by
  induction h generalizing positions result with
  | done => cases other; rfl
  | quiet _ fixed _ ih =>
    cases other with
    | quiet _ _ later => exact ih later
    | publication step strict =>
      exact (strict (Option.some.inj (step.symm.trans fixed))).elim
  | publication step strict _ _ ih =>
    cases other with
    | quiet _ fixed =>
      exact (strict (Option.some.inj (step.symm.trans fixed))).elim
    | publication nextStep _ _ later =>
      have same := Option.some.inj (step.symm.trans nextStep)
      cases same
      exact congrArg (List.cons _) (ih later)

theorem Ordered.fold (h : Ordered src after before items changed installed) :
    advance src (some before) items = some installed ∧ events [items] = [] := by
  induction h with
  | done => exact ⟨rfl, rfl⟩
  | quiet silent fixed _ ih =>
    constructor
    · unfold advance applyChunk at fixed ⊢
      simp only [List.foldl_cons, List.foldl_nil] at fixed ⊢
      rw [fixed]
      exact ih.1
    · simpa [events, silent] using ih.2
  | publication step _ _ _ ih =>
    constructor
    · unfold advance applyChunk at step ⊢
      simp only [List.foldl_cons, List.foldl_nil] at step ⊢
      rw [step]
      exact ih.1
    · simpa [events, Record.Item.events] using ih.2

/-- The outstanding part is the untouched suffix, including a possible
refusal. No success, commutativity or equality of final live rows is assumed. -/
theorem Ordered.preserve (h : Ordered src after before items changed installed)
    (d : Directory A) (tail : List (Chunk V A)) :
    replay src (installed, d) tail = replay src (before, d) (items :: tail) := by
  have empty := h.fold.2
  simp only [events, List.flatten_cons, List.flatten_nil, List.append_nil] at empty
  have same : events (items :: tail) = events tail := by
    simp only [events, List.flatten_cons, List.map_append, List.flatten_append, empty,
      List.nil_append]
  simp only [replay, List.foldl_cons, h.fold.1, same]

theorem Ordered.restart (h : Ordered src after before items changed installed)
    {xs : List (Chunk V A)} (covered : materialize src xs = some before)
    (tail : List (Chunk V A)) :
    replay src (installed, directory (Retained.project (events xs))) tail =
      full src (xs ++ (items :: tail)) := by
  rw [h.preserve]
  unfold full replay
  unfold materialize at covered
  simp only [List.foldl_append, covered]
  rw [directory_suffix _ (coherent (events xs)), directory_suffix _ (coherent [])]
  simp [events, List.flatten_append, Retained.project]

/-- Positions and parsed items belong to the same delivered occurrences.
The covered history is proof input, never a request to read below the floor. -/
structure Factor (source : Source (Slot V) V A) (through : Nat)
    (xs : List (Chunk V A)) (slots : List (Slot V)) (positions : List Nat)
    (image : Material) (remaining : Chunk V A) where
  covered : Material
  coverage : xs.flatten.length = through
  prior : materialize source xs = some covered
  frames : List (Core.Framed V)
  delivered : slots = frames.map some
  numbered : frames.map Core.Framed.pos = List.range' (through + 1) frames.length
  consumed : Chunk V A
  parsed : frames.mapM (source.codec.read source.basis) = some (consumed ++ remaining)
  ordered : Ordered source through covered consumed positions image

theorem Factor.resume {source : Source (Slot V) V A} {xs : List (Chunk V A)}
    {slots : List (Slot V)} {remaining : Chunk V A}
    (f : Factor source after xs slots changed installed remaining) (tail : List (Chunk V A)) :
    replay source (installed, directory (Retained.project (events xs))) (remaining :: tail) =
      full source (xs ++ ((f.consumed ++ remaining) :: tail)) := by
  rw [f.ordered.restart f.prior]
  unfold full
  rw [← NonemptySuffix.replay_flat, ← NonemptySuffix.replay_flat source _
    (xs ++ ((f.consumed ++ remaining) :: tail))]
  simp [List.flatten_append, List.append_assoc]

def controls (frontier version : Nat) (output : Repr.Catalog.Publication) : Chunk V A :=
  [.control (frontier + 1) .noop,
   .control version (.material (.catalog (.publication output))),
   .control (frontier + 3) .noop, .control (frontier + 4) .noop]

theorem noop_iff (source : Source B V A) (m : Material) (v : Nat) :
    advance source (some m) [.control v .noop] = some m ↔
      outstanding source.db v source.ledger m.owed = m.owed := by
  change some { m with owed := outstanding source.db v source.ledger m.owed } = some m ↔ _
  constructor
  · intro same
    exact congrArg Material.owed (Option.some.inj same)
  · intro same
    rw [same]

theorem discharge_refused (v : Nat)
    (due : outstanding src.db v src.ledger before.owed ≠ before.owed) :
    ¬ Ordered src after before (.control v .noop :: items) changed installed := by
  intro h
  cases h with
  | quiet _ fixed => exact due ((noop_iff src before v).mp fixed)

private theorem noop (source : Source B V A) (m : Material) (v : Nat) (clear : m.owed = []) :
    advance source (some m) [.control v .noop] = some m := by
  rw [noop_iff, clear]
  rfl

/-- A fresh catalog admission grows its receipt list. This derives strictness
and preservation of pending work without assumptions on file shape or pins. -/
theorem admission {db table version : Nat} {output : Repr.Catalog.Publication}
    (ok : change db table before ⟨version, .catalog (.publication output)⟩ = some installed) :
    installed ≠ before ∧ installed.owed = before.owed := by
  cases verdict : Repr.Catalog.decide before.catalog.hot version output <;>
    simp [change, Repr.Catalog.step, Repr.Catalog.publish, verdict] at ok
  subst installed
  refine ⟨fun same => ?_, rfl⟩
  have lengths := congrArg (fun m : Material => m.catalog.hot.applied.length) same
  simp [Repr.Catalog.applyPublication] at lengths

theorem four_ordered (source : Source B V A) (through frontier version : Nat)
    (output : Repr.Catalog.Publication) (clear : before.owed = [])
    (ok : change source.db source.table before
      ⟨version, .catalog (.publication output)⟩ = some installed) :
    Ordered source through before (controls frontier version output) [through + 2] installed := by
  obtain ⟨strict, debt⟩ := admission ok
  have empty := debt.trans clear
  refine .quiet rfl (noop source before _ clear) (.publication ?_ strict debt
    (.quiet rfl (noop source installed _ empty)
      (.quiet rfl (noop source installed _ empty) (.done _ _))))
  change (change source.db source.table before
    ⟨version, .catalog (.publication output)⟩).bind (fun m =>
      some { m with owed := outstanding source.db version source.ledger m.owed }) = _
  rw [ok]
  change some { installed with owed := outstanding source.db version source.ledger installed.owed } =
    some installed
  rw [show outstanding source.db version source.ledger installed.owed = installed.owed by
    rw [empty]; rfl]

theorem event_refused {item : Record.Item V A RecoveredImage.Command} (emits : item.events ≠ []) :
    ¬ Ordered src after before (item :: items) changed installed := by
  intro h
  cases h with
  | quiet silent => exact emits silent
  | publication => exact emits rfl

theorem refused {item : Record.Item V A RecoveredImage.Command}
    (failure : advance src (some before) [item] = none) :
    ¬ Ordered src after before (item :: items) changed installed := by
  intro h
  cases h with
  | quiet _ fixed => rw [fixed] at failure; contradiction
  | publication step => rw [step] at failure; contradiction

/-- The two records have the same material transition even when a debt
falls due. The directory event still forbids swallowing the floor. -/
theorem floor_separates (v : Nat) (t : Core.Time) :
    advance src (some before) [.control v .noop] =
      advance src (some before) [.control v (.floor t)] ∧
    ¬ Ordered src after before (.control v (.floor t) :: items) changed installed :=
  ⟨rfl, event_refused (by simp [Record.Item.events])⟩

section Checkpoint

variable {W D X : Type} {H : _root_.Logkeeper.Ideal.ChainHash D (Slot V)} {d0 : D} {key : W → Nat}
  {states : Nat → _root_.Logkeeper.Ideal.Sys Nat W (Slot V) X}
  {journal : Journal V} {line : Log.Logkeeper.Timeline H d0 key states}
  {source : Source (Slot V) V A} {store : RecoveredImage.Store A D}
  {i through : Nat} {xs : List (Chunk V A)} {m : Material}
  {ref : _root_.Logkeeper.Composition.RootRef Nat D}
  (flush : Incorporated journal line source store i through xs m ref)

theorem ordered :
    Ordered source through flush.before
      (controls flush.publication.frontier flush.version flush.output) [through + 2] m :=
  four_ordered source through _ _ _ flush.clear flush.admitted

def factor (history : RecoveredImage.Run line source i through xs) :
    Factor source through xs ((journal.view.history.drop through).take 4)
    [through + 2] m [] where
  covered := flush.before
  coverage := history.slot_count
  prior := flush.prior
  frames := flush.frames
  delivered := flush.delivered
  numbered := by
    have count := congrArg List.length flush.positions
    simp only [List.length_map] at count
    rw [flush.positions, count]
    rfl
  consumed := controls flush.publication.frontier flush.version flush.output
  parsed := by rw [List.append_nil]; exact flush.parsed
  ordered := ordered flush

theorem opened (binding : Binding store) (read : Opened store ref)
    (tail : List (Chunk V A)) :
    replay source read.view tail =
      full source (xs ++ (controls flush.publication.frontier flush.version flush.output :: tail)) := by
  rw [(RootPublication.published flush.publication).opened binding read]
  exact (ordered flush).restart flush.prior tail

end Checkpoint

end RTDB.System.Multi.Incorporation
