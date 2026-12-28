import RTDB.Log.Contract
import RTDB.System.Multi.DurableOutcome
import RTDB.System.Multi.RecoveredImage
import RTDB.System.Multi.ReceiptReplay
import RTDB.System.Multi.RecoveredRetry

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage.NonemptySuffix

open RTDB.Core.Resolve

variable {B V A : Type}

/-- Regrouping decoded records preserves both folds, including material rejection.
This does not make an interior ordinal a publishable packet endpoint. -/
theorem replay_flat (src : Source B V A) (base : Material × Directory A)
    (xs : List (Chunk V A)) :
    replay src base [xs.flatten] = replay src base xs := by
  simp only [replay, events, List.flatten_cons, List.flatten_nil, List.append_nil,
    List.foldl_cons, List.foldl_nil, advance, applyChunk, List.foldl_flatten]
  rfl

private theorem failed (src : Source B V A) (xs : List (Chunk V A)) :
    xs.foldl (advance src) none = none := by
  have step (chunk : Chunk V A) : advance src none chunk = none := by
    unfold advance applyChunk
    induction chunk with
    | nil => rfl
    | cons _ _ ih => exact ih
  induction xs with
  | nil => rfl
  | cons x xs ih => rw [List.foldl_cons, step, ih]

theorem replay_append (src : Source B V A) (base : Material × Directory A)
    (xs ys : List (Chunk V A)) :
    replay src base (xs ++ ys) = (replay src base xs).bind (fun mid => replay src mid ys) := by
  have split : events (xs ++ ys) = events xs ++ events ys := by
    simp only [events, List.flatten_append, List.map_append]
  unfold replay
  rw [split, List.foldl_append, List.foldl_append]
  cases xs.foldl (advance src) (some base.1) with
  | none => rw [failed]; rfl
  | some _ => rfl

/-- Preserve occurrence order and transaction boundaries, even for an empty arm. -/
def arms (items : Chunk V A) : List (Retained.Tx A × List (Core.Op V)) :=
  items.filterMap fun
    | .tx tx ops => some (tx, ops)
    | .control .. => none

theorem arms_split (left right : Chunk V A) (tx : Retained.Tx A) (ops : List (Core.Op V)) :
    arms (left ++ .tx tx ops :: right) = arms left ++ (tx, ops) :: arms right := by
  unfold arms
  rw [List.filterMap_append] <;> rfl

/-- Logical versions, including every control. The caller separately authenticates
the stream basis and the physical packet endpoints. -/
def spans (after through : Nat) : Chunk V A → Bool
  | [] => after == through
  | item :: rest => item.version == after + 1 && spans (after + 1) through rest

theorem spans_append (after through : Nat) (xs ys : Chunk V A) :
    spans after through (xs ++ ys) =
      (spans after (after + xs.length) xs && spans (after + xs.length) through ys) := by
  induction xs generalizing after with
  | nil => simp [spans]
  | cons x xs ih =>
    have next : after + (xs.length + 1) = after + 1 + xs.length := by omega
    simp only [List.cons_append, List.length_cons, spans, ih (after + 1), next, Bool.and_assoc]

/-- At the decoded boundary, guard the directory even for empty applications.
No calls to the historical producer, and no reconstruction of erased bodies. -/
def install (src : Source B V A) (base : Material × Directory A)
    (after through : Nat) (items : Chunk V A) : Option (Material × Directory A) :=
  if spans after through items then
    ((events [items]).foldlM (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step)
      base.2).bind fun _ => replay src base [items]
  else none

variable {src : Source B V A} {base out : Material × Directory A}
  {after through : Nat} {items : Chunk V A}

theorem install_iff :
    install src base after through items = some out ↔
      spans after through items = true ∧
      RTDB.Log.Contract.Replay.guarded Directory.permits Directory.step base.2 (events [items]) ∧
      replay src base [items] = some out := by
  unfold install
  constructor
  · intro ran
    split at ran
    · rename_i interval
      cases h : (events [items]).foldlM
          (RTDB.Log.Contract.Replay.guardStep Directory.permits Directory.step) base.2 with
      | none => rw [h] at ran; contradiction
      | some d =>
        rw [h] at ran
        exact ⟨interval, ((RTDB.Log.Contract.Replay.replay_iff _ _ _ _ _).mp h).1, ran⟩
    · contradiction
  · rintro ⟨interval, legal, ran⟩
    simp only [interval, ite_true, (RTDB.Log.Contract.Replay.guarded_iff_replay _ _ _ _).mp legal]
    exact ran

private theorem directory_result (ran : replay src base [items] = some out) :
    out.2 = (events [items]).foldl Directory.step base.2 := by
  unfold replay at ran
  cases h : [items].foldl (advance src) (some base.1) with
  | none => rw [h] at ran; contradiction
  | some m => rw [h, Option.map_some] at ran; cases ran; rfl

/-- Both directions use the actual intermediate material and directory.
The split can be empty on either side. -/
theorem install_append (xs ys : Chunk V A) :
    install src base after through (xs ++ ys) = some out ↔
      ∃ mid, install src base after (after + xs.length) xs = some mid ∧
        install src mid (after + xs.length) through ys = some out := by
  have split : events [xs ++ ys] = events [xs] ++ events [ys] := by
    simp only [events, List.flatten_cons, List.flatten_nil, List.append_nil, List.map_append,
      List.flatten_append]
  have join : replay src base [xs ++ ys] =
      (replay src base [xs]).bind (fun mid => replay src mid [ys]) := by
    simpa only [List.flatten_cons, List.flatten_nil, List.append_nil, List.cons_append,
      List.nil_append] using
      (replay_flat src base ([xs] ++ [ys])).trans (replay_append src base [xs] [ys])
  simp only [install_iff, spans_append, Bool.and_eq_true, split,
    RTDB.Log.Contract.Replay.guarded_append, join]
  constructor
  · rintro ⟨⟨a, b⟩, ⟨c, d⟩, ran⟩
    cases h : replay src base [xs] with
    | none => rw [h] at ran; contradiction
    | some mid =>
      rw [h] at ran
      exact ⟨mid, ⟨a, c, rfl⟩, b, by rw [directory_result h]; exact d, ran⟩
  · rintro ⟨mid, ⟨a, c, h⟩, b, d, ran⟩
    rw [directory_result h] at d
    rw [h]
    exact ⟨⟨a, b⟩, ⟨c, d⟩, ran⟩

variable {left right : Chunk V A} {tx : Retained.Tx A} {ops : List (Core.Op V)}

theorem installed_row
    (ran : install src base after through (left ++ .tx tx ops :: right) = some out) :
    out.2.lookup tx.request.slot = some ⟨tx.pos, tx.time,
      if (events [right]).any (masks tx) then none else
        some ⟨tx.request, tx.decision, tx.units⟩⟩ := by
  obtain ⟨_, legal, replayed⟩ := install_iff.mp ran
  have split : events [left ++ .tx tx ops :: right] =
      events [left] ++ .tx tx :: events [right] := by
    simp [events, Multi.Record.Item.events]
  rw [split, RTDB.Log.Contract.Replay.guarded_append] at legal
  exact ReceiptReplay.installed_row replayed split legal.2.1

theorem no_second_append
    (ran : install src base after through (left ++ .tx tx ops :: right) = some out)
    (input : Multi.Record.Input V A) (same : input.turn.request.slot = tx.request.slot) :
    input.append? out.2.resumeState = none := by
  have hit := installed_row ran
  rw [← same] at hit
  exact out.2.occupied_no_append input _ hit

/-- A second grant at a later version is invalid even across erase or restore. -/
theorem duplicate (middle : Chunk V A) (other : Retained.Tx A) (more : List (Core.Op V))
    (same : other.request.slot = tx.request.slot) :
    install src base after through
      ((left ++ .tx tx ops :: middle) ++ .tx other more :: right) = none := by
  cases h : install src base after through
      ((left ++ .tx tx ops :: middle) ++ .tx other more :: right) with
  | none => rfl
  | some result =>
    obtain ⟨mid, first, second⟩ := (install_append _ _).mp h
    have hit := installed_row first
    have legal := (install_iff.mp second).2.1
    have fresh : mid.2.permits (.tx other) := legal.1
    change Retained.admissible (annotate mid.2 (Retained.project [])) other.request.slot at fresh
    simp [Retained.admissible, annotate, same, hit] at fresh

theorem hole (xs ys : Chunk V A) (item : Multi.Record.Item V A Command)
    (gap : item.version ≠ after + xs.length + 1) :
    install src base after through (xs ++ item :: ys) = none := by
  simp [install, spans_append, spans, gap]

/-- External agreement only. Historical legality discharges the slot guards.
The installation itself takes neither a historical state nor a validity proof. -/
theorem install_of_valid {prior : Retained.State A} {m next : Material}
    (coh : Coherent prior) (valid : Multi.Record.Valid src.producer prior items)
    (interval : spans after through items = true)
    (applied : advance src (some m) items = some next) :
    install src (m, directory prior) after through items =
      some (next, directory ((events [items]).foldl Retained.step prior)) := by
  have legal : orderedEvents prior (events [items]) := by
    simpa only [events, List.flatten_cons, List.flatten_nil, List.append_nil] using
      serialized_ordered valid.serialized
  have ran := (directory_realization prior coh _ legal).1
  refine install_iff.mpr ⟨interval, ((RTDB.Log.Contract.Replay.replay_iff _ _ _ _ _).mp ran).1, ?_⟩
  change (advance src (some m) items).map
    (fun material => (material, (events [items]).foldl Directory.step (directory prior))) = _
  rw [applied, directory_suffix prior coh] <;> rfl

private theorem spans_of_ordinals (start : Nat) (rows : Chunk V A)
    (mapped : ∀ (p : Nat) (item : Multi.Record.Item V A Command),
      rows[p]? = some item → item.version = start + p + 1) :
    spans start (start + rows.length) rows = true := by
  induction rows generalizing start with
  | nil => simp [spans]
  | cons item rest ih =>
    have first := mapped 0 item rfl
    have tail := ih (start + 1) (by
      intro p row hit
      have version := mapped (p + 1) row hit
      omega)
    rw [List.length_cons, show start + (rest.length + 1) = start + 1 + rest.length by omega]
    simp [spans, first, tail]

/-- Historical installation requires no separate span certificate.
The same pages determine every intermediate version and the final bound. -/
theorem install_run {W D X : Type} {H : _root_.Logkeeper.Ideal.ChainHash D B} {d0 : D} {key : W → Nat}
    {states : Nat → _root_.Logkeeper.Ideal.Sys Nat W B X}
    {line : Log.Logkeeper.Timeline H d0 key states} {i n : Nat}
    {chunks : List (Chunk V A)} {next : Material}
    (run : Run line src i n chunks) (applied : materialize src chunks = some next) :
    install src (src.birth, directory (Retained.project [])) src.basis.offset
      (n + src.basis.offset) chunks.flatten =
      some (next, directory (Retained.project (events chunks))) := by
  have interval := spans_of_ordinals src.basis.offset chunks.flatten (by
    intro p item hit
    have mapped := run.version_at hit
    unfold StreamBasis.version at mapped
    split at mapped
    · have := Option.some.inj mapped
      omega
    · contradiction)
  rw [run.slot_count, Nat.add_comm src.basis.offset n] at interval
  rw [material_flat] at applied
  have installed := install_of_valid (src := src) (coherent []) run.valid interval applied
  simpa only [events, List.flatten_cons, List.flatten_nil, List.append_nil, Retained.project,
    List.foldl_nil] using installed

/-- Feed the same surviving page to the existing operational reader.
Logical versions may differ from physical positions by the stream basis. -/
theorem resume_installed {physical target : Nat} {bytes : List B}
    {frames : List (Core.Framed V)} {linked : Nat → List (Core.Framed V) → Bool}
    (terminal : physical + bytes.length = target)
    (opened : pageFrames src.basis src.openFrame physical bytes = some frames)
    (links : linked physical frames = true)
    (decoded : frames.mapM (src.codec.read src.basis) = some items)
    (ran : install src base after through items = some out) :
    resumePage src.basis src.openFrame src.codec (advance src) linked physical target base bytes =
      some out :=
  (resumePage_replay src linked physical target base bytes terminal opened links decoded).trans
    (install_iff.mp ran).2.2

#print axioms install_append
#print axioms installed_row
#print axioms no_second_append
#print axioms duplicate
#print axioms hole
#print axioms install_of_valid
#print axioms install_run
#print axioms resume_installed

/-- Neither a hidden birth state nor a producer lookup can affect this run. -/
theorem independent (birth : Material) (producer : Multi.Record.Producer V A) :
    install { src with birth, producer } base after through items =
      install src base after through items := rfl

theorem empty (src : Source B V A) (base : Material × Directory A) (after through : Nat) :
    install src base after through [] = if after = through then some base else none := by
  by_cases same : after = through
  · subst through
    simp [install, spans] <;> rfl
  · simp [install, spans, same]

/-- Apply the operations actually recorded, with the original transaction as
context. A decision alone need not determine these writes. -/
def applyArms {S : Type} (step : S → Retained.Tx A → Core.Op V → S)
    (start : S) (xs : Chunk V A) : S :=
  (arms xs).foldl (fun s arm => arm.2.foldl (fun acc op => step acc arm.1 op) s) start

theorem installed_effects {S : Type} (step : S → Retained.Tx A → Core.Op V → S) (start : S)
    (ran : install src base after through (left ++ .tx tx ops :: right) = some out) :
    applyArms step start (left ++ .tx tx ops :: right) =
      applyArms step (ops.foldl (fun acc op => step acc tx op) (applyArms step start left)) right ∧
    out.2.lookup tx.request.slot = some ⟨tx.pos, tx.time,
      if (events [right]).any (masks tx) then none else
        some ⟨tx.request, tx.decision, tx.units⟩⟩ := by
  refine ⟨?_, installed_row ran⟩
  unfold applyArms
  rw [arms_split, List.foldl_append, List.foldl_cons]


open Multi.DurableOutcome

/-- Only use the stamp of the installed, still comparable occurrence.
The owner opening must come from the same authenticated record. -/
def readOutcome (d : Directory A) (slot : Retained.Slot) (fields : RecordFields A) :=
  (d.lookup slot).bind fun entry =>
    entry.body.bind fun _ => recover aligned slot entry.pos entry.time fields

theorem installed_outcome
    (ran : install src base after through (left ++ .tx tx ops :: right) = some out)
    (fp : Core.Digest) (ordered : tx.admittedAt ≤ tx.time) :
    readOutcome out.2 tx.request.slot (encodeRecord tx fp none) =
      if (events [right]).any (masks tx) then none else some (Body.ofTx tx fp none none) := by
  unfold readOutcome
  rw [installed_row ran]
  cases (events [right]).any (masks tx) with
  | true => rfl
  | false => exact recover_record tx fp none aligned rfl rfl ordered

noncomputable section

open Multi.Record.ExampleA

private def itemsA : Chunk Nat Nat := front Command ++ back Command
private def baseA : Material × Directory Nat := (emptyMaterial, directory (Retained.project []))
private def resultA : Material × Directory Nat :=
  (emptyMaterial, directory (Retained.project (events [itemsA])))

private theorem installedA :
    install (sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer)
      baseA 40 46 itemsA = some resultA := by
  let source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
  have left : Page (HistoryA.line row) source [] 0 0 0 3 (front Command) :=
    .checked (j := 0) (HistoryA.«prefix» row) (Nat.le_refl _) early (read_front Command)
      (first Command)
  have right : Page (HistoryA.line row) source [front Command] 0 3 15 6 (back Command) :=
    .checked (j := 15) (HistoryA.suffix row) (Nat.zero_le _) late (read_back Command)
      (second Command)
  have run : Run (HistoryA.line row) source 15 6 [front Command, back Command] :=
    .next (xs := [front Command]) (.next (xs := []) .birth left) right
  exact install_run (next := emptyMaterial) run rfl

/-- The selected untrimmed page supplies all six frames, including the claim.
The direct owner opening is a typed correspondence, independent of the page codec.
No request is reconstructed from a batch key. -/
theorem birth_install (fp : Core.Digest) :
    let source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    let bytes := (HistoryA.birthPage Multi.Record.ExampleA.row).records
    let tx := issued 2 42 100 90
    ∃ items : Chunk Nat Nat, ∃ out : Material × Directory Nat,
      (pageFrames source.basis source.openFrame 0 bytes).bind
        (fun fs => fs.mapM (source.codec.read source.basis)) = some items ∧
      resumePage source.basis source.openFrame source.codec (advance source) linkedA 0 6
        (emptyMaterial, directory (Retained.project [])) bytes = some out ∧
      install source (emptyMaterial, directory (Retained.project [])) 40 46 items = some out ∧
      arms items = [(tx, [effect 10]), (issued 3 43 120 90, []), (issued 4 44 160 150, []),
        (issued 5 45 200 190, [effect 11]), (issued 6 46 220 190, [])] ∧
      applyArms (fun acc t op => (t.pos, op) :: acc) [] items =
        [(45, effect 11), (42, effect 10)] ∧
      readOutcome out.2 tx.request.slot (encodeRecord tx fp none) =
        some (Body.ofTx tx fp none none) ∧
      ∀ input : Multi.Record.Input Nat Nat, input.turn.request.slot = tx.request.slot →
        input.append? out.2.resumeState = none := by
  intro source bytes tx
  have opened : pageFrames source.basis source.openFrame 0 bytes =
      some (beforeFrames ++ afterFrames) := by rfl
  have decoded : (beforeFrames ++ afterFrames).mapM (source.codec.read source.basis) =
      some itemsA := by rfl
  let pre : Chunk Nat Nat := [.control 41 .noop]
  let post : Chunk Nat Nat := .tx (issued 3 43 120 90) [] :: back Command
  have ran : install source baseA 40 46 (pre ++ .tx tx [effect 10] :: post) =
      some resultA := installedA
  refine ⟨itemsA, resultA, ?_, ?_, installedA, rfl, rfl, ?_, ?_⟩
  · rw [opened]
    exact decoded
  · exact resume_installed (src := source) (linked := linkedA) (target := 6)
      rfl opened rfl decoded installedA
  · exact installed_outcome (left := pre) (right := post) (tx := tx) (ops := [effect 10])
      ran fp (by change (90 : Core.Time) ≤ 100; decide)
  · exact no_second_append (left := pre) (right := post) (tx := tx) (ops := [effect 10]) ran

/-- Two decoded histories on the imported basis. The second answer is an
application decline. It consumes a turn and no application operation.
This contrast makes no claim that a control issuer emitted either list. -/
theorem decline_at_tip :
    let controls := fun start count => (List.range' start count).map
      (fun v => Multi.Record.Item.control (V := Nat) (A := Bool) (C := Command) v .noop)
    let paid : Retained.Tx Bool := ⟨req 8, 48, 222, .applied true, [], 221⟩
    let declined : Retained.Tx Bool := ⟨req 22, 62, 224, .applied false, [], 223⟩
    let shared := controls 41 7 ++ [.tx paid [effect 10]] ++ controls 49 13
    let quiet := shared ++ [.control 62 .noop]
    let keyed := shared ++ [.tx declined []]
    let pred : Retained.Predecessor := ⟨1, 48, 222⟩
    let turn : Retained.Turn Bool := ⟨req 22, pred, some ⟨pred, (req 22).slot, [1]⟩,
      [1], [], 223, 3600, 1000, 62, 224, some (.applied false), []⟩
    HistoryA.basis.version quiet.length = some 62 ∧
    HistoryA.basis.version keyed.length = some 62 ∧
    spans 40 62 quiet = true ∧ spans 40 62 keyed = true ∧
    (arms quiet).flatMap Prod.snd = (arms keyed).flatMap Prod.snd ∧
    Retained.judge (Retained.project (events [shared])) turn = .append declined ∧
    (Retained.project (events [quiet])).lastTx = some (48, 222) ∧
    (Retained.project (events [keyed])).lastTx = some (62, 224) ∧
    spans 40 62 (shared.dropLast ++ [.tx declined []]) = false := by
  intro controls paid declined shared quiet keyed pred turn
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Replacing the empty keyed application at 43 by a control preserves the
flattened operations and the version interval, but changes the installed slot. -/
theorem empty_turn :
    let control : Chunk Nat Nat := [.control 41 .noop, .tx (issued 2 42 100 90) [effect 10],
      .control 43 .noop] ++ back Command
    let source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    let slot := (req 3).slot
    (arms itemsA).flatMap Prod.snd = (arms control).flatMap Prod.snd ∧
      ∃ keyed silent, install source baseA 40 46 itemsA = some keyed ∧
        install source baseA 40 46 control = some silent ∧
        keyed.2.lookup slot ≠ none ∧ silent.2.lookup slot = none := by
  intro control source slot
  refine ⟨rfl, resultA, (emptyMaterial, (events [control]).foldl Directory.step baseA.2),
    installedA, ?_, ?_, rfl⟩
  · rfl
  · change some (α := Entry Nat) ⟨43, 120, some ⟨req 3, .applied 43, []⟩⟩ ≠ none
    exact nofun

end

#print axioms installed_outcome
#print axioms birth_install
#print axioms empty_turn
#print axioms decline_at_tip

end RTDB.System.Multi.RecoveredImage.NonemptySuffix
