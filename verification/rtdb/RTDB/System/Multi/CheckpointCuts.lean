import RTDB.System.Multi.AuthenticatedHistory
import RTDB.System.Multi.NonemptySuffix
import RTDB.System.Multi.SurvivingCheckpoint

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Composition
open RTDB.Core.Resolve

noncomputable section

variable {W B D X V A : Type} {H : D → B → D} {d0 : D} {key : W → Nat}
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

theorem Delivery.agrees (d : Delivery line src linked n target) :
    ∃ zs, Run line src d.last target zs ∧ d.result = full src zs := by
  have startAt : Suffix line src d.i n d.xs d.i n [] := .start
  obtain ⟨ys, tail, same⟩ := d.pages.extend_suffix startAt d.later d.opened d.parsed
    (by simpa only [List.append_nil] using d.legal)
  rw [List.nil_append, d.terminal] at tail
  obtain ⟨prior, base⟩ := d.anchor.agrees
  refine ⟨d.xs ++ ys, tail.run prior, ?_⟩
  unfold Delivery.result
  rw [resumePage_replay src linked _ _ _ _ d.terminal d.opened d.links d.parsed,
    ← same, NonemptySuffix.replay_flat, full, NonemptySuffix.replay_append]
  unfold full at base
  rw [base] <;> rfl

/-- Compare independent openings, even with different page/chunk boundaries.
The later retained history identifies occurrences, never an input to resumePage. -/
theorem Delivery.relocate {other : Nat} (left : Delivery line src linked n target)
    (right : Delivery line src linked other target) (inj : ChainInjective H)
    (early : left.last ≤ t) (late : right.last ≤ t)
    (keep : ∀ S L, (states t).lost S = some L → target ≤ L.through) :
    left.result = right.result := by
  obtain ⟨xs, first, a⟩ := left.agrees
  obtain ⟨ys, second, b⟩ := right.agrees
  obtain ⟨f, read, parsed⟩ := first.retained_physical inj early keep
  obtain ⟨g, read', parsed'⟩ := second.retained_physical inj late keep
  have same : f = g := Option.some.inj (read.symm.trans read')
  subst g
  have flat := Option.some.inj (parsed.symm.trans parsed')
  rw [a, b]
  unfold full
  rw [← NonemptySuffix.replay_flat _ _ xs,
    ← NonemptySuffix.replay_flat _ _ ys, flat]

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

#print axioms packet_cut_iff
#print axioms history_cuts
#print axioms interior_member
#print axioms Delivery.relocate
#print axioms birth_retry

end
end RTDB.System.Multi.RecoveredImage
