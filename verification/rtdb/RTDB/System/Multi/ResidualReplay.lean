import RTDB.System.Multi.Incorporation
import RTDB.System.Multi.NonemptySuffix

set_option autoImplicit false

namespace RTDB.System.Multi.ResidualReplay

open RecoveredImage
open RTDB.Core.Resolve

variable {V A : Type}

open Incorporation (controls)

/-- Consume the incorporated group once. Match the entire publication, including
erase and marker fields. No equality on transaction payloads is needed. -/
def consume (frontier version : Nat) (output : Repr.Catalog.Publication) :
    Chunk V A → Option (Chunk V A)
  | .control a .noop :: .control b (.material (.catalog (.publication p))) ::
      .control c .noop :: .control d .noop :: rest =>
    if a = frontier + 1 ∧ b = version ∧ p = output ∧ c = frontier + 3 ∧ d = frontier + 4
    then some rest else none
  | _ => none

theorem consume_exact (frontier version : Nat) (output : Repr.Catalog.Publication)
    (items rest : Chunk V A) :
    consume frontier version output items = some rest ↔
      items = controls frontier version output ++ rest := by
  constructor
  · intro h
    unfold consume at h
    split at h
    · split at h
      · rename_i eq
        obtain ⟨rfl, rfl, rfl, rfl, rfl⟩ := eq
        cases h
        rfl
      · contradiction
    · contradiction
  · rintro rfl
    simp [controls, consume]

/-- The expected publication comes from the selected root's incorporation
evidence. The reader needs neither the old material nor the covered records.
The link check spans the group and the first outstanding record. -/
def readPage (basis : StreamBasis)
    (openFrame : Nat → Option (Core.Framed V) → Option (FrameCoordinates × Core.Framed V))
    (codec : Record.Codec V A Command) (linked : Nat → List (Core.Framed V) → Bool)
    (floor after target frontier version : Nat) (output : Repr.Catalog.Publication)
    (bytes : List (Option (Core.Framed V))) : Option (Chunk V A) := do
  if floor ≤ after ∧ after + bytes.length = target ∧ bytes.all Option.isSome = true then
    let frames ← pageFrames basis openFrame after bytes
    if linked after frames then
      let items ← frames.mapM (codec.read basis)
      consume frontier version output items
    else none
  else none

theorem read_four (basis : StreamBasis)
    (openFrame : Nat → Option (Core.Framed V) → Option (FrameCoordinates × Core.Framed V))
    (codec : Record.Codec V A Command) (linked : Nat → List (Core.Framed V) → Bool)
    (floor after target frontier version : Nat) (output : Repr.Catalog.Publication)
    (bytes : List (Option (Core.Framed V))) {frames : List (Core.Framed V)}
    (kept : floor ≤ after) (terminal : after + bytes.length = target)
    (present : bytes = frames.map some)
    (opened : pageFrames basis openFrame after bytes = some frames)
    (links : linked after frames = true)
    (parsed : frames.mapM (codec.read basis) = some (controls frontier version output)) :
    readPage basis openFrame codec linked floor after target frontier version output bytes =
      some [] := by
  have all : bytes.all Option.isSome = true := by
    rw [present]
    simp
  simp [readPage, kept, terminal, all, opened, links, parsed, consume_exact]

variable (src : Source (Option (Core.Framed V)) V A)
  (linked : Nat → List (Core.Framed V) → Bool)
  (floor after target frontier version : Nat) (output : Repr.Catalog.Publication)
  (base : Material × Directory A) (bytes : List (Option (Core.Framed V)))

def decode := readPage src.basis src.openFrame src.codec linked floor after target frontier version output bytes

/-- Agreement is local to the opened page. The codec used by the reader
must itself be available after retirement. Agreement does not supply it. -/
theorem agreement (cold : Record.Codec V A Command) {frames : List (Core.Framed V)}
    (opened : pageFrames src.basis src.openFrame after bytes = some frames)
    (same : ∀ f ∈ frames, cold.read src.basis f = src.codec.read src.basis f) :
    readPage src.basis src.openFrame cold linked floor after target frontier version output bytes =
      decode src linked floor after target frontier version output bytes := by
  have localRead : frames.mapM (cold.read src.basis) = frames.mapM (src.codec.read src.basis) := by
    clear opened
    induction frames with
    | nil => rfl
    | cons f fs ih =>
      rw [List.mapM_cons, List.mapM_cons, same f (by simp),
        ih (fun g hg => same g (List.mem_cons_of_mem _ hg))]
  simp [decode, readPage, opened, localRead]

def resume : Option (Material × Directory A) :=
  (decode src linked floor after target frontier version output bytes).bind fun rest =>
    replay src base [rest]

theorem decoded {frames : List (Core.Framed V)} {items : Chunk V A}
    (kept : floor ≤ after) (terminal : after + bytes.length = target)
    (present : bytes = frames.map some)
    (opened : pageFrames src.basis src.openFrame after bytes = some frames)
    (links : linked after frames = true)
    (parsed : frames.mapM (src.codec.read src.basis) = some items) :
    decode src linked floor after target frontier version output bytes =
      consume frontier version output items := by
  have all : bytes.all Option.isSome = true := by
    rw [present]
    simp
  simp [decode, readPage, kept, terminal, all, opened, links, parsed]

theorem decode_four {frames : List (Core.Framed V)}
    (kept : floor ≤ after) (terminal : after + bytes.length = target)
    (present : bytes = frames.map some)
    (opened : pageFrames src.basis src.openFrame after bytes = some frames)
    (links : linked after frames = true)
    (parsed : frames.mapM (src.codec.read src.basis) = some (controls frontier version output)) :
    decode src linked floor after target frontier version output bytes = some [] := by
  exact read_four src.basis src.openFrame src.codec linked floor after target frontier version
    output bytes kept terminal present opened links parsed

theorem residual {frames : List (Core.Framed V)} {tail : List (Chunk V A)}
    (kept : floor ≤ after) (terminal : after + bytes.length = target)
    (present : bytes = frames.map some)
    (opened : pageFrames src.basis src.openFrame after bytes = some frames)
    (links : linked after frames = true)
    (parsed : frames.mapM (src.codec.read src.basis) =
      some (controls frontier version output ++ tail.flatten)) :
    resume src linked floor after target frontier version output base bytes =
      replay src base tail := by
  rw [resume, decoded src linked floor after target frontier version output bytes
    kept terminal present opened links parsed,
    (consume_exact frontier version output _ tail.flatten).2 rfl]
  exact NonemptySuffix.replay_flat src base tail

theorem four {frames : List (Core.Framed V)}
    (kept : floor ≤ after) (terminal : after + bytes.length = target)
    (present : bytes = frames.map some)
    (opened : pageFrames src.basis src.openFrame after bytes = some frames)
    (links : linked after frames = true)
    (parsed : frames.mapM (src.codec.read src.basis) = some (controls frontier version output)) :
    resume src linked floor after target frontier version output base bytes = some base := by
  exact residual src linked floor after target frontier version output base bytes
    (tail := []) kept terminal present opened links parsed

theorem interrupted (bad : after + bytes.length ≠ target ∨ after < floor ∨ none ∈ bytes) :
    decode src linked floor after target frontier version output bytes = none := by
  have no : ¬ (floor ≤ after ∧ after + bytes.length = target ∧ bytes.all Option.isSome = true) := by
    rintro ⟨kept, terminal, present⟩
    rcases bad with short | trimmed | hole
    · exact short terminal
    · exact Nat.not_lt_of_ge kept trimmed
    · have impossible := List.all_eq_true.mp present none hole
      contradiction
  simp only [decode, readPage, ite_eq_right no]

theorem unlinked {frames : List (Core.Framed V)}
    (opened : pageFrames src.basis src.openFrame after bytes = some frames)
    (broken : linked after frames = false) :
    decode src linked floor after target frontier version output bytes = none := by
  unfold decode readPage
  split <;> simp [opened, broken]

theorem evidence {rest : Chunk V A}
    (ok : decode src linked floor after target frontier version output bytes = some rest) :
    floor ≤ after ∧ after + bytes.length = target ∧ bytes.all Option.isSome = true ∧
      ∃ frames, pageFrames src.basis src.openFrame after bytes = some frames ∧
        linked after frames = true ∧ frames.mapM (src.codec.read src.basis) =
          some (controls frontier version output ++ rest) := by
  unfold decode readPage at ok
  split at ok
  · rename_i bounds
    refine ⟨bounds.1, bounds.2.1, bounds.2.2, ?_⟩
    cases opened : pageFrames src.basis src.openFrame after bytes with
    | none => simp [opened] at ok
    | some frames =>
      refine ⟨frames, rfl, ?_⟩
      cases links : linked after frames with
      | false => simp [opened, links] at ok
      | true =>
        refine ⟨rfl, ?_⟩
        cases parsed : frames.mapM (src.codec.read src.basis) with
        | none => simp [opened, links, parsed] at ok
        | some items =>
          simp [opened, links, parsed, consume_exact] at ok
          exact congrArg some ok
  · contradiction

/-- Splits are in decoded occurrence order. Neither a transport boundary
nor a failed first fold entitles the caller to consume a second group. -/
theorem split_tail {frames : List (Core.Framed V)} (left right : List (Chunk V A))
    (kept : floor ≤ after) (terminal : after + bytes.length = target)
    (present : bytes = frames.map some)
    (opened : pageFrames src.basis src.openFrame after bytes = some frames)
    (links : linked after frames = true)
    (parsed : frames.mapM (src.codec.read src.basis) =
      some (controls frontier version output ++ (left ++ right).flatten)) :
    resume src linked floor after target frontier version output base bytes =
      (replay src base left).bind fun mid => replay src mid right := by
  rw [residual src linked floor after target frontier version output base bytes
    (tail := left ++ right) kept terminal present opened links parsed,
    NonemptySuffix.replay_append]

/-- An empty application arm is still a receipt. A pin and an erase can
also occupy a control slot without adding any application operations. -/
theorem substituted (tx : Retained.Tx A) (units : List Core.Digest) (child cap : Nat)
    (rest : Chunk V A) :
    let middle := fun item : Record.Item V A Command =>
      consume frontier version output
        (.control (frontier + 1) .noop :: item ::
         .control (frontier + 3) .noop :: .control (frontier + 4) .noop :: rest)
    middle (.tx tx []) = none ∧
    middle (.control version (.erase units (.catalog .noteErase))) = none ∧
    middle (.control version (.material (.pin child cap))) = none :=
  ⟨rfl, rfl, rfl⟩

/-- After the group the same empty arm really does occupy its fresh slot. -/
theorem receipt (tx : Retained.Tx A)
    (fresh : Retained.admissible (annotate base.2 (Retained.project [])) tx.request.slot) :
    (replay src base [[.tx tx []]]).bind (fun result => result.2.lookup tx.request.slot) =
      some ⟨tx.pos, tx.time, some ⟨tx.request, tx.decision, tx.units⟩⟩ := by
  change (Directory.step base.2 (.tx tx)).lookup tx.request.slot = _
  simp [Directory.step, Retained.step, fresh, directory, keep]

/-- Even an identical second publication is outstanding work. The strict
owner refuses a recorded admission and no following chunk repairs it. -/
theorem duplicate (tail : List (Chunk V A))
    (recorded : base.1.catalog.hot.applied.any (fun r => r.2 == output) = true) :
    replay src base ([.control version (.material (.catalog (.publication output)))] :: tail) =
      none := by
  have refused : Repr.Catalog.decide base.1.catalog.hot version output ≠ .applied := by
    unfold Repr.Catalog.decide
    cases base.1.catalog.hot.retired <;> simp [recorded]
  have first : replay src base [[.control version (.material (.catalog (.publication output)))]] =
      none := by
    cases verdict : Repr.Catalog.decide base.1.catalog.hot version output <;>
      simp [replay, advance, applyChunk, Record.Item.command, Record.Item.version, change,
        Repr.Catalog.step, Repr.Catalog.publish, verdict] at refused ⊢
  rw [← List.singleton_append, NonemptySuffix.replay_append, first] <;> rfl

section Publication

open Compose.Database
open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootRef)

variable {W D X : Type} {H : ChainHash D (Slot V)} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W (Slot V) X} {journal : Journal V}
  {line : Log.Logkeeper.Timeline H d0 key states} {source : Source (Slot V) V A}
  {store : Store A D} {i through : Nat} {xs : List (Chunk V A)} {m : Material}
  {ref : RootRef Nat D}

/-- On an extended page the remainder is arbitrary. In particular the
equality includes material failure, pending work and the full directory. -/
theorem mixed (flush : Incorporated journal line source store i through xs m ref)
    (binding : Binding store) (read : Opened store ref)
    (page : Log.Page journal.view) (start : page.after = through)
    {frames : List (Core.Framed V)} (tail : List (Chunk V A))
    (present : page.records = frames.map some)
    (opened : pageFrames source.basis source.openFrame through page.records = some frames)
    (links : linkedA through frames = true)
    (parsed : frames.mapM (source.codec.read source.basis) = some
      (controls flush.publication.frontier flush.version flush.output ++ tail.flatten)) :
    resume source linkedA journal.view.floor through page.through
      flush.publication.frontier flush.version flush.output read.view page.records =
    full source (xs ++ (controls flush.publication.frontier flush.version flush.output :: tail)) := by
  have kept := page.retained
  have ordered := page.ordered
  rw [start] at kept ordered
  have terminal : through + page.records.length = page.through := by
    rw [Log.page_length, start, Nat.add_sub_of_le ordered]
  exact (residual source linkedA journal.view.floor through page.through
    flush.publication.frontier flush.version flush.output read.view page.records
    (tail := tail) kept terminal present opened links parsed).trans
      (Incorporation.opened flush binding read tail)

/-- The page is indexed by the very journal named by incorporation.
The seal and the section decoders belong to publication evidence. A noop
alone cannot authenticate a seal or distinguish publication from coverage. -/
theorem installed (flush : Incorporated journal line source store i through xs m ref)
    (binding : Binding store) (read : Opened store ref)
    (page : Log.Page journal.view) (start : page.after = through)
    (stop : page.through = through + 4)
    (opened : pageFrames source.basis source.openFrame through page.records = some flush.frames)
    (links : linkedA through flush.frames = true) :
    resume source linkedA journal.view.floor through page.through
      flush.publication.frontier flush.version flush.output read.view page.records =
    full source (xs ++ [controls flush.publication.frontier flush.version flush.output]) := by
  have present : page.records = flush.frames.map some := by
    rw [Log.Page.records, start, stop, Nat.add_sub_cancel_left]
    exact flush.delivered
  exact mixed flush binding read page start [] present opened links flush.parsed

/-- A correct four-record page also leaves a stale base unchanged. Such
a result disagrees with the selected opening even with identical receipts. -/
theorem stale (flush : Incorporated journal line source store i through xs m ref)
    (binding : Binding store) (read : Opened store ref)
    (empty : decode source linkedA journal.view.floor through (through + 4)
      flush.publication.frontier flush.version flush.output
      ((journal.view.history.drop through).take 4) = some []) :
    resume source linkedA journal.view.floor through (through + 4)
      flush.publication.frontier flush.version flush.output (flush.before, read.view.2)
      ((journal.view.history.drop through).take 4) ≠ some read.view := by
  rw [resume, empty]
  change some (flush.before, read.view.2) ≠ some read.view
  intro same
  have material := congrArg Prod.fst (Option.some.inj same)
  rw [(RootPublication.published flush.publication).opened binding read] at material
  exact (Incorporation.admission flush.admitted).1 material.symm

/-- Physical pages may split inside the consumed group. Recover the historical
suffix from those pages, without a proposed split, residual list or successful
material fold. A later declared loss bounds the lineage claim. -/
theorem checked (flush : Incorporated journal line source store i through xs m ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : RecoveredImage.Run line source i through xs)
    (page : Log.Page journal.view) (start : page.after = through)
    {first last limit : Nat}
    (pages : ReadPages H d0 states first last through page.records limit)
    (later : i ≤ first)
    (producer : ∀ frames items,
      pageFrames source.basis source.openFrame through page.records = some frames →
      frames.mapM (source.codec.read source.basis) = some items →
      Record.Valid source.producer (Retained.project (events xs)) items) :
    let result := resume source linkedA journal.view.floor page.after page.through
      flush.publication.frontier flush.version flush.output read.view page.records
    result = none ∨ ∃ ys, RecoveredImage.Run line source last page.through (xs ++ ys) ∧
      result = full source (xs ++ ys) ∧ page.through ≤ limit ∧
      ∀ t, ChainInjective H → last ≤ t →
        (∀ s loss, (states t).lost s = some loss → page.through ≤ loss.through) →
        page.records.zipIdx (through + 1) = historySlots (states t) through page.through := by
  dsimp only
  rw [start]
  unfold resume
  cases ok : decode source linkedA journal.view.floor through page.through
      flush.publication.frontier flush.version flush.output page.records with
  | none => exact .inl rfl
  | some rest =>
    obtain ⟨_, terminal, _, frames, opened, _, parsed⟩ :=
      evidence source linkedA journal.view.floor through page.through
        flush.publication.frontier flush.version flush.output page.records ok
    have initial : Suffix line source i through xs i through [] := .start
    obtain ⟨ys, suffix, flat⟩ := pages.extend_suffix initial later opened parsed
      (by simpa using producer _ _ opened parsed)
    rw [List.nil_append, terminal] at suffix
    refine .inr ⟨ys, suffix.run prior, ?_, terminal ▸ pages.available,
      fun _ inj le keep => pages.occurrences line inj le terminal keep⟩
    change replay source read.view [rest] = _
    rw [Incorporation.opened flush binding read]
    unfold full
    rw [← NonemptySuffix.replay_flat, ← NonemptySuffix.replay_flat source _ (xs ++ ys)]
    simp [List.flatten_append, flat]

end Publication

end RTDB.System.Multi.ResidualReplay
