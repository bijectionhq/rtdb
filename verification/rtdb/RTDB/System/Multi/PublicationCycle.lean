import RTDB.System.Multi.CutSelection
import RTDB.System.Multi.HistoryReclamation

set_option autoImplicit false

namespace RTDB.System.Multi.PublicationCycle

open _root_.Logkeeper.Ideal (Sys Agree history ChainInjective)
open _root_.Logkeeper.Composition (RootRef)
open RTDB.Core.Resolve
open RecoveredImage
open HistoryReclamation (Post trimmed)
open RootPublication (Plan Reservation Publication)

variable {D W B X V A : Type} {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {src : Source B V A} {store : Store A D} {ref : RootRef Nat D}
  {i n j k : Nat} {xs ys : List (Chunk V A)} {m : Material}

/-- The historical run is proof data. The recovery read is from the
restricted store and starts at the winning checkpoint. -/
theorem restart (post : Post line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    (tail : Suffix line src i n xs j k ys) :
    let disk := trimmed store src.db n
    (∀ old : RootRef Nat D, old.db = src.db → old.through < n → ¬ Nonempty (Opened disk old)) ∧
    ∃ opened : Opened disk ref, replay src opened.view ys = (materialize src (xs ++ ys)).map
      (fun out => (out, directory (Retained.project (events (xs ++ ys))))) := by
  intro disk
  obtain ⟨pub⟩ := post.published
  obtain ⟨read⟩ := post.opened
  refine ⟨?_, read, (tail.installed pub.toProtected post.binding read prior folded).2.1⟩
  rintro old same earlier ⟨bad⟩
  have found := bad.found
  rw [post.excluded old same earlier] at found
  cases found

/-- Each attempt starts with the durable effects of the preceding sweep.
Its visited set may be empty or overlap earlier attempts. -/
noncomputable def interrupted (disk : Store A D) (db cut : Nat) (stops : List (D → Prop)) :=
  stops.foldl (fun s visited => HistoryReclamation.during s db cut visited) disk

theorem reopen {db cut : Nat} (read : Opened store ref) (atCut : ref.through = cut)
    (stops : List (D → Prop)) :
    ∃ next : Opened (trimmed (interrupted store db cut stops) db cut) ref,
      next.view = read.view := by
  have keep : ¬ (ref.db = db ∧ ref.through < cut) :=
    fun h => (Nat.ne_of_lt h.2) atCut
  induction stops generalizing store with
  | nil => exact ⟨HistoryReclamation.reopen read (fun _ => True) keep, rfl⟩
  | cons visited rest ih =>
    exact ih (HistoryReclamation.reopen read visited keep)

/-- A resumed cut keeps the captured tip even when table work starts later.
The table reservation is the one consumed by Publication.readback. -/
structure Frozen {epoch start : Nat} (tables : Reservation epoch start) (cut : Nat) : Prop where
  pending : ∃ c : Schedule.Cut, tables.writer.rs.cut = some c ∧ c.through = cut
  occupied : cut < start

theorem own {epoch tip : Nat} (r : Reservation epoch tip) (tables : Reservation epoch (tip + 1))
    (free : r.writer.rs.cut = none) (dirty : r.writer.rs.dirty = true)
    (clear : r.writer.rs.owed = false)
    (next : tables.writer = Schedule.advance r.writer .cut) :
    Frozen tables tip := by
  refine ⟨⟨⟨tip, r.writer.rs.stamp, false⟩, ?_, rfl⟩, Nat.lt_succ_self _⟩
  rw [next]
  exact (CutSelection.fresh r free dirty clear).2.1

theorem Frozen.resume {epoch start cut : Nat} {tables : Reservation epoch start}
    (f : Frozen tables cut) :
    Schedule.advance tables.writer .cut = tables.writer ∧
    ∃ c : Schedule.Cut, tables.writer.rs.cut = some c ∧ c.through = cut ∧
      c.through ≠ start := by
  obtain ⟨c, pending, atCut⟩ := f.pending
  exact ⟨(FreshFlush.resume tables c pending).1, c, pending, atCut,
    fun eq => (Nat.ne_of_lt f.occupied) (atCut.symm.trans eq)⟩

/-- Keep the physical cover separate from the captured root.
The next run extends the complete covered history, including every control. -/
structure Point (V A D : Type) where
  store : Store A D
  ref : RootRef Nat D
  atCut : Nat
  cut : Nat
  before : List (Chunk V A)
  material : Material
  atHead : Nat
  head : Nat
  tail : List (Chunk V A)

def Point.history (a : Point V A D) := a.before ++ a.tail

structure Safe (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (a : Point V A D) : Prop where
  prior : Run line src a.atCut a.cut a.before
  folded : materialize src a.before = some a.material
  post : Post line src a.store a.atCut a.cut
    ⟨a.material, Retained.project (events a.before)⟩ a.ref
  suffix : Suffix line src a.atCut a.cut a.before a.atHead a.head a.tail
  live : ∃ out, a.tail.foldl (advance src) (some a.material) = some out

variable {a b : Point V A D} {count : Nat}

/-- Recover through the cover and then extend from that exact placement.
The prior untrimmed store is never used for the next physical cut. -/
theorem Safe.capture (safe : Safe line src b)
    (more : Suffix line src b.atHead b.head b.history i n xs)
    (applied : (b.tail ++ xs).foldl (advance src) (some b.material) = some m) :
    Placement line src (trimmed b.store src.db b.cut) i n (b.history ++ xs)
      ⟨m, Retained.project (events (b.history ++ xs))⟩ := by
  obtain ⟨pub⟩ := safe.post.published
  obtain ⟨read⟩ := safe.post.opened
  obtain ⟨out, ok⟩ := safe.live
  have prior := safe.folded
  unfold materialize at prior
  have throughHead : materialize src b.history = some out := by
    unfold materialize Point.history
    rw [List.foldl_append, prior]
    exact ok
  have throughCut : materialize src (b.history ++ xs) = some m := by
    unfold materialize Point.history
    rw [List.append_assoc, List.foldl_append, prior]
    exact applied
  have root := Placement.root safe.prior safe.folded pub read
  exact more.place (safe.suffix.place root safe.post.binding throughHead)
    safe.post.binding throughCut

/-- Only local work is supplied. The incoming base, its run, the selected
winner, the new full fold and the post-trim restart are not step premises. -/
inductive Path (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (a : Point V A D) : Point V A D → Nat → Prop where
  | start : Path line src a a 0
  | publish {b : Point V A D} {count i : Nat} {p : Plan}
      {xs ys : List (Chunk V A)} {m : Material} {store : Store A D} {ref : RootRef Nat D}
      (previous : Path line src a b count)
      (later : b.head ≤ p.id.through) (moved : b.cut < p.id.through)
      (extend : Suffix line src b.atHead b.head b.history i p.id.through xs)
      (applied : (b.tail ++ xs).foldl (advance src) (some b.material) = some m)
      (issue : Publication line src store i p
        ⟨m, Retained.project (events (b.history ++ xs))⟩ ref)
      (frozen : Frozen issue.tables p.id.through)
      (incumbent : issue.prior.value.roots b.cut = b.store.register src.db b.cut)
      (carried : store.lookup b.ref = (trimmed b.store src.db b.cut).lookup b.ref)
      (binding : Binding store) (read : Opened store ref)
      (name : Nat → Nat → D → Core.ObjectName)
      (covered : Suffix line src i p.id.through (b.history ++ xs) issue.j p.endAt ys)
      (live : ∃ out, ys.foldl (advance src) (some m) = some out) :
      Path line src a
        ⟨store, ref, i, p.id.through, b.history ++ xs, m, issue.j, p.endAt, ys⟩ (count + 1)

theorem Path.safe (path : Path line src a b count) (initial : Safe line src a) :
    Safe line src b ∧ (∃ extra, b.history = a.history ++ extra) ∧
    a.cut + count ≤ b.cut ∧ a.head + 3 * count ≤ b.head := by
  induction path with
  | start => exact ⟨initial, ⟨[], (List.append_nil _).symm⟩, le_rfl, le_rfl⟩
  | @publish b count i p xs ys m store ref previous later moved extend applied issue
      frozen incumbent carried binding read name covered live ih =>
    obtain ⟨safe, ⟨extra, history⟩, cuts, heads⟩ := ih
    obtain ⟨run, folded, _⟩ := (safe.capture extend applied).sound safe.post.binding
    have cost : p.id.through + 3 ≤ p.endAt := by
      have occupied := frozen.occupied
      unfold Plan.endAt Plan.publishAt
      rw [issue.ready]
      change _ ≤ p.start + p.tables.length + 1 + p.punctures.length + 1
      omega
    have post := HistoryReclamation.fromWinner (RootPublication.published issue)
      binding read name moved (show p.id.through ≤ p.endAt by omega)
    refine ⟨⟨run, folded, post, covered, live⟩, ⟨extra ++ xs ++ ys, ?_⟩, ?_, ?_⟩
    · change (b.history ++ xs) ++ ys = _
      rw [history]
      simp only [List.append_assoc]
    · change a.cut + (count + 1) ≤ p.id.through
      omega
    · change a.head + 3 * (count + 1) ≤ p.endAt
      omega

/-- The agreement carried by a writer change transports precisely the
suffix after the reclaimed cut. Historical slots here are a decoding
identity, independent of which voter can still deliver the bytes. -/
theorem Safe.physical (safe : Safe line src b) (inj : ChainInjective H)
    {t segment endAt : Nat} {later : Sys Nat W B X}
    (hot : (states t).head = .hot segment) (base : b.atCut ≤ t) (tip : b.atHead ≤ t)
    (inside : b.head ≤ endAt) (same : Agree (history later) (history (states t)) endAt) :
    ∃ frames, (historySlots later b.cut b.head).mapM (openSlot src.basis src.openFrame) =
      some frames ∧ frames.mapM (src.codec.read src.basis) = some b.tail.flatten := by
  have run := safe.suffix.run safe.prior
  have positions := run.slot_count
  rw [List.flatten_append, List.length_append, safe.prior.slot_count] at positions
  have ordered : b.cut ≤ b.head := by omega
  obtain ⟨frames, extra, opened, parsed, splitAt⟩ :=
    safe.prior.extension run inj hot base tip ordered
  have slots : historySlots later b.cut b.head = historySlots (states t) b.cut b.head := by
    unfold historySlots
    apply List.map_congr_left
    intro p member
    rw [List.mem_range'_1] at member
    rw [same p (by omega) (by omega)]
  rw [List.flatten_append] at splitAt
  rw [slots, List.append_cancel_left splitAt]
  exact ⟨frames, opened, parsed⟩

/-- Every unfinished sweep may crash. A final uninterrupted attempt can
start from the surviving objects without reconstructing the old base.
Short input at any restart cannot install the target. -/
theorem Safe.recover (safe : Safe line src b) (stops : List (D → Prop)) :
    let disk := trimmed (interrupted b.store src.db b.cut stops) src.db b.cut
    ∃ (next : Opened disk b.ref) (out : Material),
      materialize src b.history = some out ∧
      replay src next.view b.tail = some (out, directory (Retained.project (events b.history))) ∧
      ∀ (linked : Nat → List (Core.Framed V) → Bool) (bytes : List B), b.cut + bytes.length < b.head →
        resumePage src.basis src.openFrame src.codec (advance src) linked
          b.cut b.head next.view bytes = none := by
  intro disk
  obtain ⟨_, read, installed⟩ := restart safe.post safe.prior safe.folded safe.suffix
  obtain ⟨pub, original, _⟩ := safe.post.release
  have pos : b.ref.through = b.cut := (congrArg RootRef.through pub.emitted).trans pub.through
  obtain ⟨next, same⟩ := reopen (db := src.db) original pos stops
  have binding : Binding b.store := ⟨safe.post.binding.header, safe.post.binding.catalog⟩
  have equal : next.view = read.view :=
    same.trans ((pub.opened binding original).trans (safe.post.view read).symm)
  obtain ⟨out, ok⟩ := safe.live
  have full : materialize src b.history = some out := by
    have prior := safe.folded
    unfold materialize at prior ⊢
    rw [Point.history, List.foldl_append, prior]
    exact ok
  refine ⟨next, out, full, ?_, fun linked bytes short =>
    interrupted_suffix src linked b.cut b.head next.view bytes (Nat.ne_of_lt short)⟩
  rw [equal, installed]
  unfold Point.history at full
  rw [full] <;> rfl

/-- For a nonempty path, the predecessor really was addressable in the
last input. Exclusion alone could also hold on an empty store. -/
theorem Path.removed (path : Path line src a b count) (initial : Safe line src a)
    (positive : 0 < count) :
    ∃ old : RootRef Nat D, old.db = src.db ∧ old.through < b.cut ∧
      (∃ obj, b.store.lookup old = some obj) ∧
      (trimmed b.store src.db b.cut).lookup old = none := by
  have final := (path.safe initial).1
  cases path with
  | start => exact False.elim (Nat.lt_irrefl 0 positive)
  | @publish prev rounds i p xs ys m store ref previous later moved extend applied issue
      frozen incumbent carried binding read name covered live =>
    have safe := (previous.safe initial).1
    obtain ⟨pub⟩ := safe.post.published
    obtain ⟨old⟩ := safe.post.opened
    have same : prev.ref.db = src.db := congrArg RootRef.db pub.emitted
    have pos : prev.ref.through = prev.cut :=
      (congrArg RootRef.through pub.emitted).trans pub.through
    have lt : prev.ref.through < p.id.through := pos.symm ▸ moved
    exact ⟨prev.ref, same, lt, ⟨_, carried.trans old.found⟩, final.post.excluded prev.ref same lt⟩

open Multi.Record.ExampleA in
/-- The selected pre-interruption directory and material are realized on
the actual three-to-six example after every finite sequence of sweep stops.
This is the control example, independent of any customer instantiation. -/
theorem exampleRestart (name : Nat → Nat → Token Nat → Core.ObjectName)
    (stops : List (Token Nat → Prop)) :
    let source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    ∃ w : Surviving Multi.Record.ExampleA.row source (front Command) (back Command),
      let disk := trimmed (interrupted w.store source.db 3 stops) source.db 3
      ∃ read : Opened disk w.ref,
        resumePage source.basis source.openFrame source.codec (advance source) linkedA
          3 6 read.view [Multi.Record.ExampleA.row 4] = none ∧
        resumePage source.basis source.openFrame source.codec (advance source) linkedA
          3 6 read.view (HistoryA.suffix Multi.Record.ExampleA.row).records =
            some (emptyMaterial, w.rows) := by
  intro source
  obtain ⟨w⟩ := recovered_example.surviving
  let base : Point Nat Nat (Token Nat) :=
    ⟨w.store, w.ref, 0, 3, [front Command], emptyMaterial, 15, 6, [back Command]⟩
  have post := HistoryReclamation.fromWinner w.publication w.binding w.read name
    (by decide : 0 < 3) (by decide : 3 ≤ 6)
  have applied := w.applied
  rw [w.publication.opened w.binding w.read] at applied
  have safe : Safe (HistoryA.line Multi.Record.ExampleA.row) source base :=
    ⟨w.prior, w.folded, post, w.suffix, emptyMaterial, applied⟩
  obtain ⟨read, out, folded, replayed, short⟩ := safe.recover stops
  refine ⟨w, read, short linkedA [Multi.Record.ExampleA.row 4] (by decide), ?_⟩
  obtain ⟨frames, opened, links, decoded⟩ := w.interpreted
  rw [resumePage_replay source linkedA 3 6 read.view
    (HistoryA.suffix Multi.Record.ExampleA.row).records rfl opened links decoded]
  have original := (w.suffix.installed w.publication.toProtected w.binding w.read
    w.prior w.folded).2.1
  have eq : replay source read.view [back Command] = replay source w.read.view [back Command] := by
    rw [original]
    change materialize source ([front Command] ++ [back Command]) = some out at folded
    rw [folded]
    exact replayed
  exact eq.trans w.resumed

open RegisteredPublication.Installation in
set_option maxRecDepth 8192 in
theorem nextReservation :
    Frozen (reserve frozen 25 rfl rfl) 24 ∧ ¬ Frozen tables 24 := by
  refine ⟨own tables (reserve frozen 25 rfl rfl) rfl rfl rfl rfl, ?_⟩
  exact fun invalid => Nat.lt_irrefl 24 invalid.occupied

theorem exhausted (initial : Safe line src a) (limit : Nat)
    (room : b.head ≤ limit) (short : limit < a.head + 3 * count) :
    ¬ Path line src a b count :=
  fun path => Nat.not_lt_of_ge (Nat.le_trans (path.safe initial).2.2.2 room) short

end RTDB.System.Multi.PublicationCycle
