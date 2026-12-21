import RTDB.System.Multi.RepairedReentry
import RTDB.System.Multi.RegisteredTrim
import RTDB.System.Multi.CheckpointCuts

set_option autoImplicit false

namespace RTDB.System.Multi.RegisteredPublication

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition
open _root_.Logkeeper.ControlPackets (report)

set_option maxRecDepth 8192
set_option maxHeartbeats 500000
open ThirdTenure (Keeper Synchronized)
open HistoryA (votes)
open RootPublication (Plan Reservation Checks Publication)
open RecoveredImage
open RTDB.Core.Resolve

noncomputable section

/-- The cut stays fixed while the first table can move past a new Own. -/
def pairAt (n digest : Nat) : Plan := ⟨⟨24, digest⟩, 3, n, [0, 3], [], none⟩

/-- Two table references in allocation order.
The references cost log positions even when the objects already exist. -/
def plan (digest : Nat) : Plan := pairAt 24 digest

theorem positions (digest : Nat) :
    (plan digest).closed = true ∧ (plan digest).publishAt = 27 ∧ (plan digest).endAt = 28 :=
  ⟨(RootPublication.covered_iff (plan digest) (Nat.le_refl 24)).mpr rfl, rfl, rfl⟩

theorem earliest (p : Plan) (cut : p.id.through = 24) (ordered : p.id.through ≤ p.start)
    (closed : p.closed = true) :
    ¬ p.endAt ≤ 25 ∧
    (p.tables.length = 2 → 28 ≤ p.endAt ∧
      (p.endAt = 28 ↔ p.start = 24 ∧ p.punctures = [])) := by
  have lower := (RepairedReentry.coverDistance p ordered closed).1
  refine ⟨by omega, fun cost => ?_⟩
  have clear := (RootPublication.covered_iff p ordered).mp closed
  unfold Plan.endAt Plan.publishAt
  rw [clear, cost]
  change 28 ≤ p.start + 2 + 1 + p.punctures.length + 1 ∧
    (p.start + 2 + 1 + p.punctures.length + 1 = 28 ↔ _)
  rw [← show p.punctures.length = 0 ↔ p.punctures = [] by simp]
  omega

variable {R : Type} {t : Keeper R}

/-- The same table pair, publication and cover follow either the quiet
tip or the new Own. The synchronized predecessor pays for all four. -/
def afterTables (t : Keeper R) (n : Nat) (a b pub cover : R) : Keeper R :=
  let first := report t 3 n a votes
  let second := report first 3 (n+1) b votes
  let published := report second 3 (n+2) pub votes
  report published 3 (n+3) cover votes

private theorem earlier {base n p : Nat} (ready : Synchronized t base n) (r : R)
    (le : p ≤ n) : history (report t 3 n r votes) p = history t p := by
  obtain ⟨_, active⟩ := ready
  have hot : (report t 3 n r votes).head = .hot 3 := active.hot
  unfold history
  rw [hot, active.hot]
  change (if (3 : Nat) = 3 ∧ p = t.wlen 3 + 1 then r else t.log 3 p) = t.log 3 p
  have different : ¬ ((3 : Nat) = 3 ∧ p = n + 1) := by omega
  rw [active.tip, ite_eq_right different]

/-- All four reports retain the exact prefix, including the claim, data and
any preceding Own. Their slot positions need no fixed predecessor cut. -/
theorem suffixPackets {base n : Nat} (ready : Synchronized t base n) (room : n + 4 ≤ base + 49)
    (a b pub cover : R) :
    let u := afterTables t n a b pub cover
    Steps HistoryA.hash [] t u ∧ Synchronized u base (n+4) ∧
    Committed u 3 (n+4) ∧ Acked u 3 (n+4) ∧ u.installed = t.installed ∧
    u.head = .hot 3 ∧ (∀ p, p ≤ n → history u p = history t p) ∧
    history u (n+1) = a ∧ history u (n+2) = b ∧
    history u (n+3) = pub ∧ history u (n+4) = cover := by
  intro u
  have one := ThirdTenure.packet ready a (by omega)
  have x := one.2.1
  have two := ThirdTenure.packet x b (by omega)
  have y := two.2.1
  have three := ThirdTenure.packet y pub (by omega)
  have z := three.2.1
  have four := ThirdTenure.packet z cover room
  have same {v : Keeper R} {m : Nat} (_ : Synchronized v base m) (r : R) :
      (report v 3 m r votes).installed = v.installed := rfl
  have installed := (same z cover).trans ((same y pub).trans ((same x b).trans (same ready a)))
  exact ⟨one.1.trans (two.1.trans (three.1.trans four.1)), four.2.1, four.2.2.1,
    four.2.2.2.1, installed, four.2.1.choose_spec.hot,
    fun p le => (earlier z cover (by omega : p ≤ n + 3)).trans
      ((earlier y pub (by omega : p ≤ n + 2)).trans
        ((earlier x b (by omega : p ≤ n + 1)).trans (earlier ready a le))),
    (earlier z cover (by omega : n + 1 ≤ n + 3)).trans
      ((earlier y pub (Nat.le_succ _)).trans ((earlier x b (Nat.le_refl _)).trans one.2.2.2.2.2)),
    (earlier z cover (Nat.le_succ _)).trans ((earlier y pub (Nat.le_refl _)).trans two.2.2.2.2.2),
    (earlier z cover (Nat.le_refl _)).trans three.2.2.2.2.2, four.2.2.2.2.2⟩

def tip28 (t : Keeper R) (a b pub cover : R) : Keeper R :=
  afterTables t 24 a b pub cover

theorem packets (ready : Synchronized t 22 24) (a b pub cover : R) :
    let u := tip28 t a b pub cover
    Steps HistoryA.hash [] t u ∧ Synchronized u 22 28 ∧
    Committed u 3 28 ∧ Acked u 3 28 ∧ u.installed = t.installed ∧
    u.head = .hot 3 ∧ history u 25 = a ∧ history u 26 = b ∧
    history u 27 = pub ∧ history u 28 = cover := by
  obtain ⟨step, done, committed, ack, same, hot, _, slots⟩ :=
    suffixPackets ready (by decide) a b pub cover
  exact ⟨step, done, committed, ack, same, hot, slots⟩

theorem ordinary {s : Keeper R} (input : ThirdTenure.Input s 22)
    (claim data a b pub cover : R) :
    let v := ThirdTenure.installed s 22
    let t := report (report v 3 22 claim votes) 3 23 data votes
    let u := tip28 t a b pub cover
    Steps HistoryA.hash [] v t ∧ Synchronized t 22 24 ∧ Steps HistoryA.hash [] v u ∧
    u.installed = v.installed ∧ history u 23 = claim ∧ history u 24 = data ∧
    Synchronized u 22 28 := by
  intro v t u
  obtain ⟨first, active, _, _, _, atClaim⟩ := ThirdTenure.packet (ThirdTenure.initial input) claim (by decide)
  obtain ⟨second, ready, _, _, _, atData⟩ := ThirdTenure.packet active data (by decide)
  obtain ⟨more, done, _, _, same, _, prior, _⟩ := suffixPackets ready (by decide) a b pub cover
  have path : Steps HistoryA.hash [] v t := first.trans second
  exact ⟨path, ready, path.trans more, same,
    (prior 23 (by decide)).trans ((earlier active data (Nat.le_refl 23)).trans atClaim),
    (prior 24 (Nat.le_refl _)).trans atData, done⟩

variable {V A : Type} {states : Nat → Keeper R} {key : Nat → Nat}
  {line : Log.Logkeeper.Timeline HistoryA.hash [] key states}
  {src : Source R V A} {store : Store A (List R)} {i j digest : Nat}
  {image : Image A} {ref : RootRef Nat (List R)} {a b pub cover : R}

def issueAt (n : Nat) (ordered : 24 ≤ n) (later : i ≤ j)
    (hot : (states j).head = .hot 3) (committed : Committed (states j) 3 (n+4))
    (rows : history (states j) (n+1) = a ∧ history (states j) (n+2) = b ∧
      history (states j) (n+3) = pub ∧ history (states j) (n+4) = cover)
    (evidence : Evidence (List R))
    (installed : evidence.Installed HistoryA.hash [] (states i) 24 ref.chain)
    (mapped : src.basis.version 24 = some 64) (bounded : ref.lastMasking ≤ 24)
    (emitted : ref = ⟨src.db, 24, ref.chain,
      store.hash (header store image 24 64 ref.lastMasking), ref.lastMasking⟩)
    (canonical : store.validHeader (header store image 24 64 ref.lastMasking))
    (encoded : store.validPages (writePages image))
    (tag : List R → Nat) (named : tag (store.digest (writePages image)) = digest)
    (checks : Checks) (accepted : checks.accepts = true)
    (tables : Reservation 3 n) (publish : Reservation 3 (n+2)) (coverage : Reservation 3 (n+3))
    (table : R → Option Nat) (first : table a = some 0) (second : table b = some 3)
    (decode : R → Option NativePublication.Positioned.Section)
    (written : decode pub = some (.publish (pairAt n digest).id 64))
    (closed : decode cover = some (.cover (pairAt n digest).id (n+3)))
    (prior : NativePublication.Tagged (List R)) (current : prior.value.epoch ≤ 3)
    (free : (prior.value.roots 24).winner = none)
    (sample : store.register src.db 24 =
      ((pairAt n digest).finish (store.digest (writePages image)) prior checks).value.roots 24) :
    Publication line src store i (pairAt n digest) image ref := by
  have files : (List.range' ((pairAt n digest).start + 1) (pairAt n digest).tables.length).mapM
      (fun n => table (history (states j) n)) = some (pairAt n digest).tables := by
    change [n+1, n+2].mapM (fun n => table (history (states j) n)) = some [0, 3]
    simp [List.mapM_cons, rows.1, rows.2.1, first, second]
  have atPublish : decode (history (states j) (n+3)) = some (.publish (pairAt n digest).id 64) :=
    (congrArg decode rows.2.2.1).trans written
  have atCover : decode (history (states j) (n+4)) = some (.cover (pairAt n digest).id (n+3)) :=
    (congrArg decode rows.2.2.2).trans closed
  refine ⟨evidence, installed, 64, mapped, bounded, emitted, canonical, encoded, tag, named,
    checks, accepted, ordered, tables, publish, rfl, rfl, coverage, j, later, 3, hot,
    committed, table, files, decode, atPublish, atCover, prior, current, free, ?_⟩
  rw [tables.next, publish.next, coverage.next]
  rw [show (pairAt n digest).id.through = 24 from rfl, sample]
  exact (RegisterObservation.registeredSlot (pairAt n digest) 64
    (store.digest (writePages image)) prior checks (history (states j)) table decode 24
    ((pairAt n digest).finish (store.digest (writePages image)) prior checks)
    rfl rfl files atPublish atCover).symm

/-- The environment supplies reservations, header authentication and a register sample.
The two tables are one contiguous group.
The group, publish and cover are read back from the same committed keeper. -/
def issue (ready : Synchronized (states i) 22 24)
    (later : i ≤ j) (tip : states j = tip28 (states i) a b pub cover)
    (evidence : Evidence (List R))
    (installed : evidence.Installed HistoryA.hash [] (states i) 24 ref.chain)
    (mapped : src.basis.version 24 = some 64) (bounded : ref.lastMasking ≤ 24)
    (emitted : ref = ⟨src.db, 24, ref.chain,
      store.hash (header store image 24 64 ref.lastMasking), ref.lastMasking⟩)
    (canonical : store.validHeader (header store image 24 64 ref.lastMasking))
    (encoded : store.validPages (writePages image))
    (tag : List R → Nat) (named : tag (store.digest (writePages image)) = digest)
    (checks : Checks) (accepted : checks.accepts = true)
    (tables : Reservation 3 24) (publish : Reservation 3 26) (coverage : Reservation 3 27)
    (table : R → Option Nat) (first : table a = some 0) (second : table b = some 3)
    (decode : R → Option NativePublication.Positioned.Section)
    (written : decode pub = some (.publish (plan digest).id 64))
    (closed : decode cover = some (.cover (plan digest).id 27))
    (prior : NativePublication.Tagged (List R)) (current : prior.value.epoch ≤ 3)
    (free : (prior.value.roots 24).winner = none)
    (sample : store.register src.db 24 =
      ((pairAt 24 digest).finish (store.digest (writePages image)) prior checks).value.roots 24) :
    Publication line src store i (plan digest) image ref := by
  have sent := packets ready a b pub cover
  dsimp only at sent
  rw [← tip] at sent
  have committed := sent.2.2.1
  have hot := sent.2.2.2.2.2.1
  have rows := sent.2.2.2.2.2.2
  exact issueAt (line := line) (src := src) (store := store) (image := image) (ref := ref)
    (digest := digest) 24 (Nat.le_refl _) later hot committed rows evidence installed mapped
    bounded emitted canonical encoded tag named checks accepted tables publish coverage
    table first second decode written closed prior current free sample

/-- Only the post-cover reader sees the four delivered records.
The authenticated reference names the chain through the registered decision.
Its catalog is selected from the same generation used to open the cold base. -/
theorem cold {m : Material} {xs ys : List (Chunk V A)} {k last now : Nat}
    (x : Publication line src store i (plan digest) ⟨m, Retained.project (events xs)⟩ ref)
    (ready : Synchronized (states i) 22 24)
    (tip : states x.j = tip28 (states i) a b pub cover)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i 24 xs) (folded : materialize src xs = some m)
    (afterCover : x.j ≤ k)
    (pages : ReadPages HistoryA.hash [] states k last 24 [a,b,pub,cover] 28)
    (linked : Nat → List (Core.Framed V) → Bool) (frames : List (Core.Framed V))
    (items : Chunk V A)
    (opened : pageFrames src.basis src.openFrame 24 [a,b,pub,cover] = some frames)
    (links : linked 24 frames = true)
    (parsed : frames.mapM (src.codec.read src.basis) = some items)
    (legal : Multi.Record.Valid src.producer (Retained.project (events xs)) items)
    (run : Run line src now 28 ys) (early : last ≤ now)
    (keep : ∀ S L, (states now).lost S = some L → 28 ≤ L.through) :
    let book := (plan digest).finish read.fetched.bytes.catalog x.prior x.checks
    book.tag = x.prior.tag + 2 ∧
    (book.value.roots 24).winner = some read.fetched.bytes.catalog ∧
    chainTo HistoryA.hash [] (history (states i)) 24 = ref.chain ∧
    history (states x.j) 28 = cover ∧
    ys.flatten = xs.flatten ++ items ∧
    resumePage src.basis src.openFrame src.codec (advance src) linked 24 28 read.view
      [a,b,pub,cover] = full src ys := by
  dsimp only
  have winner := RootPublication.published x
  have matched := Option.some.inj ((winner.winner binding read).symm.trans winner.won)
  have gen := x.generation
  dsimp only at gen
  rw [← matched, show (plan digest).id.through = 24 from rfl] at gen
  obtain ⟨_, _, _, _, _, _, _, _, _, lastRow⟩ := packets ready a b pub cover
  let d : RecoveredImage.Delivery line src linked 24 28 :=
    { base := read.view, i := i, xs := xs, anchor := .winner winner binding read prior folded
      first := k, last := last, limit := 28, bytes := [a,b,pub,cover], pages := pages
      later := Nat.le_trans x.later afterCover, terminal := rfl, frames := frames, items := items
      opened := opened, links := links, parsed := parsed, legal := legal }
  refine ⟨gen.1, gen.2, (winner.history HistoryA.inj).2.2.1, ?_,
    d.reference run HistoryA.inj early (Nat.le_refl now) keep⟩
  rw [tip]
  exact lastRow

/-- Appending the publication suffix preserves the opened prefix, including when Own occupies a slot.
This path requires the prefix fold itself, without incorporating any later edit. -/
theorem checkpoint {p : Plan} {states : Nat → Keeper (Compose.Database.Slot V)}
    {line : Log.Logkeeper.Timeline HistoryA.hash [] key states}
    {src : Source (Compose.Database.Slot V) V A}
    {store : Store A (List (Compose.Database.Slot V))}
    {ref : RootRef Nat (List (Compose.Database.Slot V))}
    {m : Material} {xs : List (Chunk V A)}
    (x : Publication line src store i p ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i p.id.through xs) (folded : materialize src xs = some m)
    {journal : Compose.Database.Journal V} (scope : journal.recoveryDb = some src.db)
    {before suffix : List (Compose.Database.Slot V)}
    (same : before = (historySlots (states i) 0 p.id.through).map Prod.fst)
    (extended : journal.view.history = before ++ suffix) : Compose.Database.Checkpoint journal p.id.through := by
  refine .opened HistoryA.inj scope prior folded (RootPublication.published x) binding read ?_
  have size : before.length = p.id.through := by simp [same, historySlots]
  rw [extended, List.take_append_of_le_length (Nat.le_of_eq size.symm),
    List.take_of_length_le (Nat.le_of_eq size), same]

namespace Installation

set_option maxRecDepth 32768
set_option maxHeartbeats 500000

open NativePublication (Tagged cas)

/-- This is the local recording of a new inventory, independent of the
HeadAnnex seal cursor. No prior checkpoint bytes or winner are imported. -/
def prior (D : Type) : Tagged D := ⟨0, NativePublication.empty D⟩

theorem current (D : Type) : (prior D).value.epoch ≤ 3 := Nat.zero_le _
theorem free (D : Type) : ((prior D).value.roots 24).winner = none := rfl

/-- A quiet lease schedule in keeper microseconds with one unchanged issuer. -/
def checks : Checks := ⟨100, 101, 102, 103, 104, [(3, 24)], [(3, 24)], []⟩

theorem accepted : checks.accepts = true := by decide

/-- Only the seat, settled ticket domain and physical cursor are projected.
The prehistory witnesses occupancy, not the application contents at 22. -/
def prefixEvents : List Schedule.Event :=
  List.replicate 22 (.tx .imported) ++ [.tx (.at .claim 23), .tx (.at .terminal 24)]

def seated := Schedule.exec Schedule.fixed Schedule.init prefixEvents

def filed := (seated.emit (.file .batches)).emit (.file .receipts)
def landed := filed.emit (.publish seated.rs.current)

def reserve (w : Schedule.W) (n : Nat) (serving : w.phase = .serving)
    (tip : w.rs.lsn = n) : Reservation 3 n :=
  ⟨w, ⟨fun _ => none, fun _ => none, w.rs.lsn + 1, none⟩, 3,
    ⟨by simp [Schedule.W.seatPhase, serving], rfl, Nat.le_refl _, tip.symm,
      rfl, fun _ => rfl⟩⟩

def tables : Reservation 3 24 := reserve seated 24 rfl rfl
def publish : Reservation 3 26 := reserve filed 26 rfl rfl
def coverage : Reservation 3 27 := reserve landed 27 rfl rfl

theorem reservations :
    Schedule.Reachable Schedule.fixed tables.writer ∧
    publish.writer = (tables.writer.emit (.file .batches)).emit (.file .receipts) ∧
    coverage.writer = publish.writer.emit (.publish tables.writer.rs.current) ∧
    tables.window.position = 25 ∧ publish.window.position = 27 ∧
    coverage.window.position = 28 ∧ (coverage.writer.emit .beacon).rs.lsn = 28 :=
  ⟨⟨prefixEvents, rfl⟩, rfl, rfl, tables.next, publish.next, coverage.next, rfl⟩

/-- The recorder projection does not license a native flush at the same
positions. The handler needs an extra cut before accepting the files. -/
theorem handler_gap :
    Schedule.step Schedule.fixed seated (.file .batches) = seated ∧
    (Schedule.advance seated .cut).rs.lsn = 25 ∧
    (Schedule.advance seated .cut).rs.cut.map Schedule.Cut.through = some 24 ∧
    (Schedule.advance seated .cut).rs.lsn ≠ tables.writer.rs.lsn :=
  ⟨rfl, rfl, rfl, by change 25 ≠ 24; decide⟩

variable {D : Type}

/-- Read the durable result of the two edits. No independent read oracle
chooses a register at the selected database. -/
def view (s : Store A D) (db : Nat) (book : Tagged D) : Store A D :=
  { s with register := fun k => if k = db then book.value.roots else s.register k }

def media (s : Store A D) (db digest : Nat) (im : Image A) : Store A D :=
  view s db ((plan digest).finish (s.digest (writePages im)) (prior D) checks)

theorem other_database (s : Store A D) (db digest : Nat) (im : Image A)
    {other : Nat} (different : other ≠ db) :
    (media s db digest im).register other = s.register other := by
  simp only [media, view, ite_eq_right different]

theorem sample (s : Store A D) (db digest : Nat) (im : Image A) :
    (media s db digest im).register db 24 =
      ((plan digest).finish (s.digest (writePages im)) (prior D) checks).value.roots 24 := by
  simp only [media, view, ite_true]

theorem binding {s : Store A D} (db digest : Nat) (im : Image A) (b : Binding s) :
    Binding (media s db digest im) := ⟨b.header, b.catalog⟩

def opened {s : Store A D} {r : RootRef Nat D} (db digest : Nat) (im : Image A)
    (read : Opened s r) : Opened (media s db digest im) r :=
  ⟨read.fetched, read.evidence, read.maskingBase, read.stored, read.loss, read.found,
    read.checkedBasis, read.raised, read.sealedRaise, read.pages, read.available,
    read.checked, read.canonical, read.decoded⟩

theorem installed (s : Store A D) (db digest : Nat) (im : Image A) :
    let d := s.digest (writePages im)
    let stage := (plan digest).pending d (prior D)
    let book := (plan digest).finish d (prior D) checks
    cas (prior D) 0 3 (.hot [0, 6, 24] .absent (some (24, d))) = (.applied, stage) ∧
    (stage.value.roots 24).protects d ∧ (stage.value.roots 24).winner = none ∧
    cas stage 1 3 (.hot [0, 6, 24] (.covered (24, d)) none) = (.applied, book) ∧
    book.tag = 2 ∧ (media s db digest im).register db 24 = book.value.roots 24 ∧
    ((media s db digest im).register db 24).winner = some d := by
  intro d stage book
  have staged := RootPublication.staged (p := plan digest) (catalog := d) (current D)
  refine ⟨rfl, staged.1, staged.2.trans (free D), ?_, ?_, sample s db digest im, ?_⟩
  · simp only [book, Plan.finish, accepted, ite_true, Plan.registered, (positions digest).1] <;> rfl
  · simp only [book, Plan.finish, accepted, ite_true, Plan.registered, (positions digest).1] <;> rfl
  · rw [sample, Plan.finish, ite_eq_left accepted]
    exact RootPublication.winner (p := plan digest) (current D) (free D) rfl (Nat.le_refl 24)

/-- A delayed promotion still holds the tag of the empty book. Protection
survives conflict, but the committed checkpoint cannot claim a winner. -/
theorem stale (s : Store A (List R)) (im : Image A) (digest : Nat)
    (timeline : Log.Logkeeper.Timeline HistoryA.hash [] key states)
    (source : Source R V A) (atIndex : Nat) (reference : RootRef Nat (List R)) :
    let d := s.digest (writePages im)
    let stage := (plan digest).pending d (prior (List R))
    let reply := cas stage 0 3 (.hot [0, 6, 24] (.covered (24, d)) none)
    reply = (.conflict, stage) ∧ (reply.2.value.roots 24).protects d ∧
    ¬ Nonempty (Published timeline source (view s source.db reply.2) atIndex 24 im reference) := by
  intro d stage reply
  have refused : reply = (.conflict, stage) := rfl
  have held := RootPublication.staged (p := plan digest) (catalog := d) (current (List R))
  refine ⟨refused, held.1, ?_⟩
  rintro ⟨pub⟩
  have won := pub.won
  simp only [view, refused, ite_true] at won
  have vacant : (stage.value.roots 24).winner = none := held.2.trans (free (List R))
  have impossible := vacant.symm.trans won
  cases impossible

/-- Keep the same installed book while the backing object is unavailable.
Restoring custody needs no second register edit. This does not date the
physical upload relative to the journal reports. -/
theorem custody {s : Store A D} {r : RootRef Nat D} (db digest : Nat) (im : Image A)
    (read : Opened s r) :
    let full := media s db digest im
    let lost := { full with pages := fun _ => none, lookup := fun _ => none }
    lost.register = full.register ∧
    (lost.register db 24).winner = some (s.digest (writePages im)) ∧
    ¬ Nonempty (Opened lost r) ∧ Nonempty (Opened full r) := by
  intro full lost
  have won := (installed s db digest im).2.2.2.2.2.2
  refine ⟨rfl, won, ?_, ⟨opened db digest im read⟩⟩
  rintro ⟨bad⟩
  have impossible : none = some (Returned.mk bad.fetched bad.stored bad.loss) := bad.found
  cases impossible

def frozen := Schedule.step Schedule.fixed seated .flush
def firstFile := Schedule.step Schedule.fixed frozen (.file .batches)
def secondFile := Schedule.step Schedule.fixed firstFile (.file .receipts)
def published28 := Schedule.step Schedule.fixed secondFile (.publish false)

/-- The same frozen root fails the replay guard on the four-entry branch.
With a separate cut, all three reservations come from reachable writer
states, and the beacon must reference 28. No keeper extension is inferred. -/
theorem shifted (digest : Nat) :
    let root := seated.rs.current
    let id := (plan digest).id
    Schedule.replay Schedule.verify seated.rs
      [.file .batches, .file .receipts, .publish root, .beacon] = none ∧
    Schedule.Reachable Schedule.fixed frozen ∧
    Schedule.Reachable Schedule.fixed secondFile ∧
    Schedule.Reachable Schedule.fixed published28 ∧
    (reserve frozen 25 rfl rfl).window.position = 26 ∧
    (reserve secondFile 27 rfl rfl).window.position = 28 ∧
    (reserve published28 28 rfl rfl).window.position = 29 ∧
    Schedule.replay Schedule.verify seated.rs
      [.cut, .file .batches, .file .receipts, .publish root, .beacon] =
        some (published28.emit .beacon).rs ∧
    (∀ n, RTDB.Writer.RootLife.acceptsCoverage id published28.rs.lsn 29 id n = true ↔
      n = 28) := by
  intro root id
  have start : Schedule.Reachable Schedule.fixed seated := ⟨prefixEvents, rfl⟩
  have cut := Schedule.reachable_step start .flush
  have one := Schedule.reachable_step cut (.file .batches)
  have two := Schedule.reachable_step one (.file .receipts)
  have three := Schedule.reachable_step two (.publish false)
  have image : seated.rs = ⟨24, ⟨24, 24, 24⟩, 0, 0, none, some Schedule.birth, false, true⟩ := rfl
  refine ⟨?_, cut, two, three, rfl, rfl, rfl, ?_, ?_⟩
  · unfold root
    rw [image]
    rfl
  · have result : (published28.emit .beacon).rs =
        ⟨29, ⟨24, 24, 24⟩, 0, 0, none, some ⟨24, 0, ⟨24, 24, 24⟩, 0⟩, false, false⟩ := rfl
    unfold root
    rw [image, result]
    rfl
  intro n
  have before : secondFile.rs =
      ⟨27, ⟨24, 24, 24⟩, 0, 0, some ⟨24, ⟨24, 24, 24⟩, false⟩, some Schedule.birth, false, false⟩ := rfl
  have accepted : secondFile.rs.accepts root = true := by
    unfold root
    rw [before, image]
    rfl
  have exactRef := Schedule.coverage_after_publish accepted digest 29 id n
  change RTDB.Writer.RootLife.acceptsCoverage id 28 29 id n = true ↔
    id = id ∧ 28 = n ∧ n < 29 at exactRef
  rw [show published28.rs.lsn = 28 by rfl, exactRef]
  exact ⟨fun h => h.2.1.symm, fun h => ⟨rfl, h.symm, by omega⟩⟩

end Installation

end

end RTDB.System.Multi.RegisteredPublication
