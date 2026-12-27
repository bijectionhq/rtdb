import RTDB.System.Multi.AuthenticatedHistory
import RTDB.System.Multi.NonemptySuffix
import RTDB.System.Multi.SurvivingCheckpoint

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootRef)
open RTDB.Core.Resolve

noncomputable section

variable {W B D X V A : Type} {H : ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {src : Source B V A} {packets : List (BatchSeal D)} {start n target t : Nat}

/-- Relative to the actual writer partition, not a repartition chosen by the reader. -/
def PacketCut (start : Nat) (packets : List (BatchSeal D)) (n : Nat) : Prop :=
  n = start ∨ ∃ b ∈ packets, n = b.last

theorem packet_cut_iff {log : Nat → B} (run : PacketRun H d0 log start target packets) :
    PacketCut start packets n ↔ start ≤ n ∧ n ≤ target ∧
      ∀ b ∈ packets, b.previousLast < n → n ≤ b.last → n = b.last := by
  constructor
  · rintro (rfl | ⟨b, member, rfl⟩)
    · refine ⟨Nat.le_refl _, run.bounds.1, ?_⟩
      intro c inside lo _
      have first := (run.bounds.2 c inside).1.1.1
      omega
    · obtain ⟨accepted, bound, grows⟩ := run.bounds.2 b member
      have first := accepted.1.1
      have lower : start < b.last := by omega
      obtain ⟨a, _, unique⟩ := run.cover lower bound
      refine ⟨Nat.le_of_lt lower, bound, ?_⟩
      intro c inside lo hi
      have same := (unique b ⟨member, grows, Nat.le_refl _⟩).symm.trans (unique c ⟨inside, lo, hi⟩)
      exact congrArg BatchSeal.last same
  · rintro ⟨lo, hi, whole⟩
    rcases Nat.eq_or_lt_of_le lo with eq | lt
    · exact .inl eq.symm
    obtain ⟨b, ⟨member, left, right⟩, _⟩ := run.cover lt hi
    exact .inr ⟨b, member, whole b member left right⟩

/-- A direct reader needs an openable member at every suffix position.
The witness may change between positions. A retained early delivery is a different route. -/
def DirectCut (s : Sys Nat W B X) (segment start target : Nat)
    (packets : List (BatchSeal D)) (n : Nat) : Prop :=
  PacketCut start packets n ∧ ∀ p, n < p → p ≤ target → SegmentOpenable s segment p

theorem history_cuts (row : Nat → B) :
    (DirectCut (HistoryA.untrimmed row 15) 1 0 6 (HistoryA.packets row) n ↔
      n = 0 ∨ n = 1 ∨ n = 3 ∨ n = 6) ∧
    (DirectCut (HistoryA.states row 15) 1 0 6 (HistoryA.packets row) n ↔
      n = 3 ∨ n = 6) := by
  have ends : PacketCut 0 (HistoryA.packets row) n ↔ n = 0 ∨ n = 1 ∨ n = 3 ∨ n = 6 := by
    constructor
    · rintro (zero | ⟨b, member, eq⟩)
      · exact .inl zero
      simp only [HistoryA.packets, List.mem_cons, List.not_mem_nil, or_false] at member
      rcases member with rfl | rfl | rfl
      · exact .inr (.inr (.inr eq))
      · exact .inr (.inr (.inl eq))
      · exact .inr (.inl eq)
    · rintro (zero | one | three | six)
      · exact .inl zero
      · exact .inr ⟨HistoryA.batch1 row, by simp [HistoryA.packets], one⟩
      · exact .inr ⟨HistoryA.batch3 row, by simp [HistoryA.packets], three⟩
      · exact .inr ⟨HistoryA.batch6 row, List.mem_cons_self, six⟩
  constructor
  · exact ⟨fun h => ends.mp h.1, fun h => ⟨ends.mpr h,
      fun _ lo hi => HistoryA.birth_open row (by omega) hi⟩⟩
  · constructor
    · rintro ⟨cut, direct⟩
      have bound : 3 ≤ n := by
        apply Nat.le_of_not_gt
        intro h
        exact HistoryA.trimmed row (Nat.le_refl 3) (direct 3 h (by decide))
      have choices := ends.mp cut
      omega
    · intro h
      exact ⟨ends.mpr (by omega), fun _ lo hi => HistoryA.survives row (by omega) hi⟩

theorem interior_member (row : Nat → B) :
    SegmentOpenable (HistoryA.untrimmed row 15) 1 2 ∧
    ¬ PacketCut 0 (HistoryA.packets row) 2 := by
  refine ⟨HistoryA.birth_open row (by decide) (by decide), fun h => ?_⟩
  have whole := ((packet_cut_iff (HistoryA.packet_run row)).mp h).2.2
  exact (show (2 : Nat) ≠ 3 by decide)
    (whole (HistoryA.batch3 row) (List.mem_cons_of_mem _ List.mem_cons_self)
      (show 1 < 2 by decide) (show 2 ≤ 3 by decide))

/-- The prefix is a history witness only. The installer receives the birth value
or the view of a fetched, authenticated winner, never the prefix itself. -/
inductive Anchor (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A) :
    Nat → Nat → List (Chunk V A) → Material × Directory A → Prop where
  | birth : Anchor line src 0 0 [] (src.birth, directory (Retained.project []))
  | winner {i n : Nat} {xs : List (Chunk V A)} {m : Material}
      {store : Store A D} {ref : RootRef Nat D}
      (pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref)
      (binding : Binding store) (read : Opened store ref)
      (prior : Run line src i n xs) (folded : materialize src xs = some m) :
      Anchor line src i n xs read.view

theorem Anchor.agrees {i : Nat} {xs : List (Chunk V A)} {base : Material × Directory A}
    (root : Anchor line src i n xs base) :
    Run line src i n xs ∧ full src xs = some base := by
  cases root with
  | birth => exact ⟨.birth, rfl⟩
  | winner pub binding read prior folded =>
    refine ⟨prior, ?_⟩
    rw [pub.opened binding read]
    change (materialize src xs).map (fun m =>
      (m, (events xs).foldl Directory.step (directory (Retained.project [])))) = _
    rw [folded, directory_suffix _ (coherent [])] <;> rfl

/-- Evidence about an actual complete delivery. No equal decoded suffix,
successful material fold, common catalog or independent target run is assumed. -/
structure Delivery (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (linked : Nat → List (Core.Framed V) → Bool) (n target : Nat) where
  base : Material × Directory A
  i : Nat
  xs : List (Chunk V A)
  anchor : Anchor line src i n xs base
  first : Nat
  last : Nat
  limit : Nat
  bytes : List B
  pages : ReadPages H d0 states first last n bytes limit
  later : i ≤ first
  terminal : n + bytes.length = target
  frames : List (Core.Framed V)
  items : Chunk V A
  opened : pageFrames src.basis src.openFrame n bytes = some frames
  links : linked n frames = true
  parsed : frames.mapM (src.codec.read src.basis) = some items
  legal : Multi.Record.Valid src.producer (Retained.project (events xs)) items

variable {linked : Nat → List (Core.Framed V) → Bool}

def Delivery.result (d : Delivery line src linked n target) :=
  resumePage src.basis src.openFrame src.codec (advance src) linked n target d.base d.bytes

variable {i : Nat} {xs : List (Chunk V A)}

/-- Positions count records, including silent controls and empty arms.
The historical witness need not have the same page boundaries as the reader. -/
theorem Run.cut_split (run : Run line src i target xs) (covered suffix : Chunk V A)
    (count : covered.length + suffix.length = target)
    (prior : ∀ k, k < covered.length → xs.flatten[k]? = covered[k]?)
    (later : ∀ k, k < suffix.length → xs.flatten[covered.length + k]? = suffix[k]?) :
    xs.flatten = covered ++ suffix := by
  have size := run.slot_count
  apply List.ext_getElem
  · rw [List.length_append, count, size]
  intro k left right
  have same : xs.flatten[k]? = (covered ++ suffix)[k]? := by
    by_cases early : k < covered.length
    · rw [List.getElem?_append_left early, prior k early]
    · rw [List.getElem?_append_right (Nat.le_of_not_gt early)]
      have hit := later (k - covered.length) (by omega)
      rw [Nat.add_sub_of_le (Nat.le_of_not_gt early)] at hit
      exact hit
  exact Option.some.inj (by
    rw [List.getElem?_eq_getElem left, List.getElem?_eq_getElem right] at same
    exact same)

/-- The installed prefix is the only fold supplied by the checkpoint owner.
The cold codec need agree only on this suffix. Material rejection is preserved.
The observed version is mapped from the terminal ordinal, while the decision
stamp comes from projecting the actual events, including erasures. -/
theorem Run.resume_cut (run : Run line src i target xs)
    (covered suffix : Chunk V A) (base : Material × Directory A)
    (cold : Multi.Record.Codec V A Command) (bytes : List B) (frames : List (Core.Framed V))
    (checkpoint : full src [covered] = some base)
    (prior : ∀ k, k < covered.length → xs.flatten[k]? = covered[k]?)
    (terminal : covered.length + bytes.length = target)
    (opened : pageFrames src.basis src.openFrame covered.length bytes = some frames)
    (links : linked covered.length frames = true)
    (parsed : frames.mapM (cold.read src.basis) = some suffix)
    (later : ∀ k, k < suffix.length → xs.flatten[covered.length + k]? = suffix[k]?) :
    xs.flatten = covered ++ suffix ∧
    resumePage src.basis src.openFrame cold (advance src) linked covered.length target base bytes =
      full src xs ∧
    ∃ observed, src.basis.position observed = some target ∧
      ∀ out, full src xs = some out →
        out.2.resumeState.lastTx = (Retained.project (events xs)).lastTx := by
  have count : covered.length + suffix.length = target := by
    unfold pageFrames at opened
    rw [opened_length _ parsed, opened_length _ opened]
    simpa using terminal
  have split := run.cut_split covered suffix count prior later
  obtain ⟨observed, mapped, _, stamp⟩ := run.frontiers
  refine ⟨split, ?_, observed, (src.basis.position_iff ..).mpr mapped, ?_⟩
  · have join : full src xs = full src ([covered] ++ [suffix]) := by
      unfold full
      rw [← NonemptySuffix.replay_flat _ _ xs,
        ← NonemptySuffix.replay_flat _ _ ([covered] ++ [suffix]), split]
      simp only [List.flatten_append, List.flatten_cons, List.flatten_nil, List.append_nil]
    rw [join]
    unfold full at checkpoint ⊢
    rw [NonemptySuffix.replay_append, checkpoint, Option.bind_some]
    simp only [resumePage, ite_eq_left terminal, opened, ite_eq_left links, parsed] <;> rfl
  · intro out result
    change (xs.foldl (advance src) (some src.birth)).map (fun m =>
      (m, (events xs).foldl Directory.step (directory (Retained.project [])))) = some out at result
    rw [directory_suffix _ (coherent [])] at result
    cases h : xs.foldl (advance src) (some src.birth) with
    | none => rw [h] at result; contradiction
    | some m =>
      rw [h, Option.map_some] at result
      cases result
      exact stamp

theorem Delivery.agrees_split (d : Delivery line src linked n target) :
    ∃ zs, Run line src d.last target zs ∧ zs.flatten = d.xs.flatten ++ d.items ∧
      d.result = full src zs := by
  have startAt : Suffix line src d.i n d.xs d.i n [] := .start
  obtain ⟨ys, tail, same⟩ := d.pages.extend_suffix startAt d.later d.opened d.parsed
    (by simpa only [List.append_nil] using d.legal)
  rw [List.nil_append, d.terminal] at tail
  obtain ⟨prior, base⟩ := d.anchor.agrees
  have run := tail.run prior
  have split : (d.xs ++ ys).flatten = d.xs.flatten ++ d.items := by
    rw [List.flatten_append, same]
  have checkpoint : full src [d.xs.flatten] = some d.base := by
    unfold full at base ⊢
    rw [NonemptySuffix.replay_flat, base]
  have resumed := run.resume_cut (linked := linked) d.xs.flatten d.items d.base
    src.codec d.bytes d.frames checkpoint
    (by intro k hk; rw [split, List.getElem?_append_left hk])
    (by rw [prior.slot_count]; exact d.terminal)
    (by rw [prior.slot_count]; exact d.opened)
    (by rw [prior.slot_count]; exact d.links) d.parsed
    (by
      intro k _
      rw [split, List.getElem?_append_right (Nat.le_add_right _ _), Nat.add_sub_cancel_left])
  refine ⟨d.xs ++ ys, run, resumed.1, ?_⟩
  have result := resumed.2.1
  rw [prior.slot_count] at result
  exact result

theorem Delivery.agrees (d : Delivery line src linked n target) :
    ∃ zs, Run line src d.last target zs ∧ d.result = full src zs := by
  obtain ⟨zs, run, _, eq⟩ := d.agrees_split
  exact ⟨zs, run, eq⟩

/-- Only comparison to an independently named run needs the common retained view. -/
theorem Delivery.reference (d : Delivery line src linked n target)
    (run : Run line src i target xs) (inj : ChainInjective H)
    (early : d.last ≤ t) (late : i ≤ t)
    (keep : ∀ S L, (states t).lost S = some L → target ≤ L.through) :
    xs.flatten = d.xs.flatten ++ d.items ∧ d.result = full src xs := by
  obtain ⟨zs, first, split, result⟩ := d.agrees_split
  obtain ⟨f, read, parsed⟩ := first.retained_physical inj early keep
  obtain ⟨g, read', parsed'⟩ := run.retained_physical inj late keep
  have same : f = g := Option.some.inj (read.symm.trans read')
  subst g
  have flat := Option.some.inj (parsed.symm.trans parsed')
  refine ⟨flat.symm.trans split, ?_⟩
  rw [result]
  unfold full
  rw [← NonemptySuffix.replay_flat _ _ zs, ← NonemptySuffix.replay_flat _ _ xs, flat]

/-- Compare independent openings, even with different page/chunk boundaries.
The later retained history identifies occurrences, never an input to resumePage. -/
theorem Delivery.relocate {other : Nat} (left : Delivery line src linked n target)
    (right : Delivery line src linked other target) (inj : ChainInjective H)
    (early : left.last ≤ t) (late : right.last ≤ t)
    (keep : ∀ S L, (states t).lost S = some L → target ≤ L.through) :
    left.result = right.result := by
  obtain ⟨ys, second, b⟩ := right.agrees
  exact (left.reference second inj early late keep).2.trans b.symm

open Multi.Record.ExampleA in
/-- The first reader retained the pre-trim delivery. The same six records
are available as one post-append page on the untrimmed branch. -/
theorem birth_retry :
    let source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    let records := (HistoryA.birthPage Multi.Record.ExampleA.row).records
    let result := resumePage source.basis source.openFrame source.codec (advance source)
      linkedA 0 6 (source.birth, directory (Retained.project [])) records
    ReadPages HistoryA.hash [] (HistoryA.untrimmed Multi.Record.ExampleA.row) 15 15 0 records 6 ∧
    result.map (fun v => v.2.observe (.retry (req 2)) 3600 true true) =
      some (.original 42 (.applied 42)) := by
  intro source records result
  refine ⟨.last (HistoryA.birthPage Multi.Record.ExampleA.row), ?_⟩
  obtain ⟨w, _, _, _⟩ := stagedA (row := Multi.Record.ExampleA.row)
    (codec := Multi.Record.ExampleA.codec Command) (producer := Multi.Record.ExampleA.producer)
    (front := beforeFrames) (back := afterFrames) (xs := front Command) (ys := back Command)
    early late (read_front Command) (read_back Command) (first Command) (second Command)
    rfl rfl rfl rfl
  let birth : Delivery (HistoryA.line Multi.Record.ExampleA.row) source linkedA 0 6 :=
    { base := (source.birth, directory (Retained.project []))
      i := 0, xs := [], anchor := .birth, first := 0, last := 15, limit := 6, bytes := records
      pages := .more (i := 0) (j := 15) (k := 15)
        (rest := (HistoryA.suffix Multi.Record.ExampleA.row).records)
        (HistoryA.«prefix» Multi.Record.ExampleA.row)
        (Nat.zero_le _) (show 0 < 3 by decide)
        (.last (HistoryA.suffix Multi.Record.ExampleA.row))
      later := Nat.le_refl _, terminal := rfl
      frames := beforeFrames ++ afterFrames, items := front Command ++ back Command
      opened := rfl, links := rfl, parsed := rfl
      legal := (Multi.Record.valid_append _ _ _ _).mpr ⟨first Command, second Command⟩ }
  let compact : Delivery (HistoryA.line Multi.Record.ExampleA.row) source linkedA 3 6 :=
    { base := w.read.view, i := 0, xs := [front Command]
      anchor := .winner w.publication w.binding w.read w.prior w.folded
      first := 15, last := 15, limit := 6, bytes := (HistoryA.suffix Multi.Record.ExampleA.row).records
      pages := .last (HistoryA.suffix Multi.Record.ExampleA.row)
      later := Nat.zero_le _, terminal := rfl, frames := afterFrames, items := back Command
      opened := late, links := rfl, parsed := read_back Command, legal := w.legal }
  have eq : result = some (emptyMaterial, w.rows) :=
    (birth.relocate compact HistoryA.inj (t := 15) (Nat.le_refl 15) (Nat.le_refl 15)
      (by intro S L lost; cases lost)).trans w.live
  rw [eq, w.installed.2] <;> rfl

open Multi.Record.ExampleA in
set_option maxRecDepth 8192 in
set_option maxHeartbeats 2000000 in
/-- Cut one is a packet boundary on the untrimmed branch, not the published
winner at three. Reusing its base at three still opens genuine linked frames,
but loses the first write and the slot needed to retry it.
See Bijection llm-wiki/wiki/kernel/writes.md (RG-215) and
llm-wiki/wiki/infrastructure/storage.md (RG-671). -/
theorem first_packet_retry :
    let source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    let bytes := (HistoryA.birthPage Multi.Record.ExampleA.row).records
    let base := (source.birth, directory (Retained.project (A := Nat) []))
    let read := fun n => resumePage source.basis source.openFrame source.codec (advance source)
      linkedA n 6 base (bytes.drop n)
    DirectCut (HistoryA.untrimmed Multi.Record.ExampleA.row 15) 1 0 6
      (HistoryA.packets Multi.Record.ExampleA.row) 1 ∧
    source.basis.version 1 = some 41 ∧ base.2.resumeState.lastTx = none ∧
    read 1 = full source [front Command, back Command] ∧
    (read 1).map (fun v => v.2.observe (.retry (req 2)) 3600 true true) =
      some (.original 42 (.applied 42)) ∧
    (read 3).map (fun v => v.2.lookup (req 2).slot) = some none ∧
    NonemptySuffix.applyArms (fun acc tx op => (tx.pos, op) :: acc) []
      ((front Command ++ back Command).drop 1) = [(45, effect 11), (42, effect 10)] ∧
    NonemptySuffix.applyArms (fun acc tx op => (tx.pos, op) :: acc) []
      ((front Command ++ back Command).drop 3) = [(45, effect 11)] := by
  intro source bytes base read
  obtain ⟨w, _, _, _⟩ := stagedA (row := Multi.Record.ExampleA.row)
    (codec := Multi.Record.ExampleA.codec Command) (producer := Multi.Record.ExampleA.producer)
    (front := beforeFrames) (back := afterFrames) (xs := front Command) (ys := back Command)
    early late (read_front Command) (read_back Command) (first Command) (second Command)
    rfl rfl rfl rfl
  have run : Run (HistoryA.line Multi.Record.ExampleA.row) source 15 6
      [front Command, back Command] := w.suffix.run w.prior
  let pre : Chunk Nat Nat := [.control 41 .noop]
  let post := (front Command ++ back Command).drop 1
  have faithful : ∀ k, k < pre.length →
      [front Command, back Command].flatten[k]? = pre[k]? := by
    intro k hk
    change k < 1 at hk
    have : k = 0 := by omega
    subst k
    rfl
  have rest : ∀ k, k < post.length →
      [front Command, back Command].flatten[pre.length + k]? = post[k]? := by
    intro k _
    unfold post
    rw [List.getElem?_drop] <;> rfl
  have resumed : read 1 = full source [front Command, back Command] :=
    (run.resume_cut (linked := linkedA) pre post base source.codec (bytes.drop 1)
      ((beforeFrames ++ afterFrames).drop 1) rfl faithful rfl rfl rfl rfl rest).2.1
  have empty := directory_head (orders := source.producer.orders) (es := []) (by trivial)
  refine ⟨(history_cuts Multi.Record.ExampleA.row (n := 1)).1.mpr (.inr (.inl rfl)),
    rfl, empty, resumed, ?_, rfl, rfl, rfl⟩
  rw [resumed] <;> rfl

#print axioms Run.cut_split
#print axioms Run.resume_cut
#print axioms Delivery.reference
#print axioms first_packet_retry
#print axioms packet_cut_iff
#print axioms history_cuts
#print axioms interior_member
#print axioms Delivery.relocate
#print axioms birth_retry

end
end RTDB.System.Multi.RecoveredImage
