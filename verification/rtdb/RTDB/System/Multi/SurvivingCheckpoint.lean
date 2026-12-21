import RTDB.System.Multi.RecoveredImage
import RTDB.System.Compose.Deployment
import RTDB.Reclaim.Log
import RTDB.System.Execution.Storage
import RTDB.System.Multi.RootPublication

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage

open RTDB.Core.Resolve

noncomputable section

variable {V A : Type} {row : Nat → Packet V} {src : Source (Packet V) V A}
  {xs ys : Chunk V A}

/-- Projection after authentication. No root chain, producer, writer, or prefix reader. -/
structure ColdInput (V A : Type) where
  pages : Pages A
  owed : List Closure
  suffix : List (Packet V)

def Surviving.cold (w : Surviving row src xs ys) : ColdInput V A :=
  ⟨w.read.pages, w.read.fetched.bytes.owed, (HistoryA.suffix row).records⟩

/-- Only the winner projection is determined. Other live entries and pins can differ. -/
theorem Surviving.cold_selected (w : Surviving row src xs ys) :
    (w.store.register src.db 3).winner.bind w.store.pages = some w.cold.pages ∧
    w.cold.pages = writePages (initialA xs) ∧
    w.cold.owed = (initialA xs).material.owed ∧
    ReadPages HistoryA.hash [] (HistoryA.states row) 15 22 3 w.cold.suffix 6 := by
  obtain ⟨headerEq, pagesEq, _⟩ := w.publication.toProtected.selected w.binding w.read
  refine ⟨?_, pagesEq, congrArg Header.owed headerEq, resumedA row (u := 22) (by decide)⟩
  rw [w.installed.1]
  exact w.read.available

theorem Surviving.cold_resume (w : Surviving row src xs ys) :
    resumePage src.basis src.openFrame src.codec (advance src) linkedA 3 6
      (decodePages w.cold.pages w.cold.owed) w.cold.suffix = some (emptyMaterial, w.rows) :=
  w.live

/-- Replay the early response kept by the birth reader. It is not a new
request for positions 1–3 against the trimmed segment. -/
theorem Surviving.birth_and_three {codec : Multi.Record.Codec V A Command}
    {producer : Multi.Record.Producer V A} (w : Surviving row (sourceA codec producer) xs ys) :
    let source := sourceA codec producer
    let resume := resumePage source.basis source.openFrame source.codec (advance source) linkedA
    let first := resume 0 3 (source.birth, directory (Retained.project []))
      (HistoryA.«prefix» row).records
    first = some (decodePages w.cold.pages w.cold.owed) ∧
    first.bind (fun base => resume 3 6 base w.cold.suffix) = some (emptyMaterial, w.rows) ∧
    resume 3 6 (decodePages w.cold.pages w.cold.owed) w.cold.suffix =
      some (emptyMaterial, directory (Retained.project (events [xs, ys]))) := by
  intro source resume first
  obtain ⟨front, opened, links⟩ := w.linked
  obtain ⟨frames, read, parsed⟩ := w.prior.retained_physical HistoryA.inj
    (t := 0) (Nat.le_refl _) (by intro S L lost; cases lost)
  have slots := covered_frames (HistoryA.line row) HistoryA.inj (HistoryA.«prefix» row)
    3 rfl source.basis source.openFrame
  have same : front = frames := Option.some.inj (opened.symm.trans (slots.trans read))
  subst frames
  have decoded : front.mapM (source.codec.read source.basis) = some xs := by
    simpa only [List.flatten_cons, List.flatten_nil, List.append_nil] using parsed
  have base : first = some (decodePages w.cold.pages w.cold.owed) := by
    change resumePage source.basis source.openFrame source.codec (advance source) linkedA
      0 3 (source.birth, directory (Retained.project [])) (HistoryA.«prefix» row).records =
        some w.read.view
    rw [resumePage_replay source linkedA 0 3 (source.birth, directory (Retained.project []))
      (HistoryA.«prefix» row).records rfl opened links decoded,
      w.publication.opened w.binding w.read]
    change (materialize source [xs]).map (fun m =>
      (m, (events [xs]).foldl Directory.step (directory (Retained.project [])))) = _
    have folded : materialize source [xs] = some emptyMaterial := w.folded
    rw [folded, directory_suffix _ (coherent [])] <;> rfl
  refine ⟨base, ?_, w.cold_resume.trans ?_⟩
  · rw [base]
    exact w.cold_resume
  · rw [w.installed.2]

/-- Both candidates remain protected. Reversing promotion order invalidates
the old selection even with the same readable page objects and suffix. -/
theorem Surviving.rival_first (w : Surviving row src xs ys) (rival : Token V)
    (different : w.store.pages rival ≠ some (writePages (initialA xs))) :
    let tag := w.store.digest (writePages (initialA xs))
    let stale := ((Register.mk [] none []).add rival true).add tag true
    stale.protects tag ∧ stale.winner ≠ (w.store.register src.db 3).winner ∧
      stale.winner.bind w.store.pages ≠ some w.cold.pages := by
  intro tag stale
  have wrong : stale.winner.bind w.store.pages ≠ some w.cold.pages := by
    rw [w.cold_selected.2.1]
    exact different
  refine ⟨.inr (.inl List.mem_cons_self), ?_, wrong⟩
  intro same
  apply wrong
  rw [same, w.cold_selected.1]

/-- At the same endpoint a stale cursor and an incomplete delivery both
fail before decoding. Neither establishes that the request was absent. -/
theorem Surviving.interruptions (w : Surviving row src xs ys) :
    let resume := resumePage src.basis src.openFrame src.codec (advance src) linkedA
    let base := decodePages w.cold.pages w.cold.owed
    resume 3 6 base [row 4] = none ∧ resume 2 6 base w.cold.suffix = none ∧
    resume 3 6 base w.cold.suffix = some (emptyMaterial, w.rows) := by
  exact ⟨w.split_install.1, interrupted_suffix src linkedA 2 6 _ [row 4, row 5, row 6]
    (by simp), w.cold_resume⟩

/-- Counting from four would reach six, but would silently skip record four.
Only the selected reference supplies the starting cursor. -/
theorem Surviving.stale_cursor (w : Surviving row src xs ys) :
    4 + [row 5, row 6].length = 6 ∧ w.ref.through ≠ 4 ∧
    resumePage src.basis src.openFrame src.codec (advance src) linkedA w.ref.through 6
      (decodePages w.cold.pages w.cold.owed) [row 5, row 6] = none := by
  rw [(w.publication.history HistoryA.inj).1]
  exact ⟨rfl, by decide, interrupted_suffix src linkedA 3 6 _ [row 5, row 6] (by simp)⟩

open Multi.Record.ExampleA in
/-- The retained early delivery reconstructs the original at version 42.
The checkpoint path already has that decision before reading record four. -/
theorem staged_retry :
    let source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    let resume := resumePage source.basis source.openFrame source.codec (advance source) linkedA
    let birth := resume 0 3 (source.birth, directory (Retained.project []))
      (HistoryA.«prefix» Multi.Record.ExampleA.row).records
    let retry := fun base : Material × Directory Nat =>
      base.2.observe (.retry (req 2)) 3600 true true
    ∃ w : Surviving Multi.Record.ExampleA.row source (front Command) (back Command),
      let base := decodePages w.cold.pages w.cold.owed
      let stale := ((Register.mk [] none []).add [none, none] true).add
        (w.store.digest (writePages (initialA (front Command)))) true
      stale.winner.bind w.store.pages ≠ some w.cold.pages ∧
      birth.map retry = some (.original 42 (.applied 42)) ∧
      (birth.bind (fun b => resume 3 6 b w.cold.suffix)).map retry =
        some (.original 42 (.applied 42)) ∧
      (resume 3 6 base w.cold.suffix).map retry = some (.original 42 (.applied 42)) := by
  intro source resume birth retry
  obtain ⟨w, _, _, rival⟩ := stagedA (row := Multi.Record.ExampleA.row)
    (codec := Multi.Record.ExampleA.codec Command) (producer := Multi.Record.ExampleA.producer)
    (front := beforeFrames) (back := afterFrames) (xs := front Command) (ys := back Command)
    early late (read_front Command) (read_back Command) (first Command) (second Command)
    rfl rfl rfl rfl
  obtain ⟨base, fullRead, compactRead⟩ := w.birth_and_three
  refine ⟨w, (w.rival_first [none, none] rival).2.2, ?_, ?_, ?_⟩
  · have opened : birth = some w.read.view := base
    rw [opened, w.publication.opened w.binding w.read] <;> rfl
  · exact (congrArg (Option.map retry) fullRead).trans (by rw [w.installed.2] <;> rfl)
  · exact (congrArg (Option.map retry) compactRead).trans rfl

variable {Value : Type} {backend : Compose.Backend Value}

/-- Only the named object is read. The page decoder and the location of
the encoded catalog are part of the external storage correspondence. -/
def retainedPages (s : Compose.State backend) (key : Compose.ObjectKey)
    (decode : ByteArray → Option (Pages A)) :=
  (s.store.objects key).bind decode

theorem retainedPages_missing (s : Compose.State backend) (key : Compose.ObjectKey)
    (decode : ByteArray → Option (Pages A)) (missing : s.store.objects key = none) :
    retainedPages s key decode = none := by
  simp [retainedPages, missing]

/-- A fixed partial encoding can cover representable directories without
claiming a byte representation of arbitrary lookup functions. A decoder
returning a constant cannot cover two different supported pages. -/
theorem supported_pages_distinct (encode : Pages A → Option ByteArray)
    (decode : ByteArray → Option (Pages A))
    (roundtrip : ∀ p b, encode p = some b → decode b = some p)
    {left right : Pages A} {a b : ByteArray}
    (first : encode left = some a) (second : encode right = some b) (different : left ≠ right) :
    decode a ≠ decode b ∧ a ≠ b := by
  have apart : decode a ≠ decode b := by
    rw [roundtrip _ _ first, roundtrip _ _ second]
    exact fun eq => different (Option.some.inj eq)
  exact ⟨apart, fun eq => apart (congrArg decode eq)⟩

/-- This codec covers the catalog pages only. Authentication of the header
and its debt list and interpretation of the suffix are separate premises. -/
theorem Surviving.retained_resume (w : Surviving row src xs ys)
    {initial before down replacement : Compose.State backend} {node writer : Compose.NodeId}
    (crash : Compose.Next before (.crash node) down)
    (restart : Compose.Next down (.restart node) replacement)
    (key : Compose.ObjectKey) (encode : Pages A → Option ByteArray) (decode : ByteArray → Option (Pages A))
    (roundtrip : ∀ p b, encode p = some b → decode b = some p)
    {bytes : ByteArray} (encoded : encode (writePages (initialA xs)) = some bytes)
    (put : Compose.Next initial (.object writer (.put key bytes true)) before) :
    retainedPages replacement key decode = (w.store.register src.db 3).winner.bind w.store.pages ∧
    (retainedPages replacement key decode).bind (fun pages =>
      resumePage src.basis src.openFrame src.codec (advance src) linkedA 3 6
        (decodePages pages w.cold.owed) w.cold.suffix) = some (emptyMaterial, w.rows) := by
  have stored : before.store.objects key = some bytes := by
    cases put with
    | object _ created =>
      cases created
      exact Compose.update_at _ _ _
  have kept : replacement.store = down.store := by cases restart; rfl
  have found : retainedPages replacement key decode = some w.cold.pages := by
    rw [retainedPages, kept, crash.crash_durable.2.1, stored, w.cold_selected.2.1]
    exact roundtrip _ _ encoded
  rw [found, w.cold_selected.1]
  exact ⟨rfl, w.cold_resume⟩

/-- A successful logical opening and an unsupported physical source can
coexist. Missing bytes block the same decoder before any replay. -/
theorem Surviving.no_object (w : Surviving row src xs ys) (s : Compose.State backend)
    (key : Compose.ObjectKey) (decode : ByteArray → Option (Pages A))
    (missing : s.store.objects key = none) :
    retainedPages s key decode ≠ (w.store.register src.db 3).winner.bind w.store.pages ∧
    (retainedPages s key decode).bind (fun pages =>
      resumePage src.basis src.openFrame src.codec (advance src) linkedA 3 6
        (decodePages pages w.cold.owed) w.cold.suffix) = none := by
  rw [retainedPages_missing s key decode missing, w.cold_selected.1]
  exact ⟨(by intro h; cases h), rfl⟩

section Reacquisition

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition

variable {W B D X : Type} {H : D → B → D} {d0 : D} {writerKey : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 writerKey states}
  {source : Source B V A} {store : Store A D} {i cut : Nat} {image : Image A}
  {ref : RootRef Nat D}

/-- With an independently completed header fetch, the replacement reads
only the named surviving bytes. No logical page lookup or old log input. -/
def bootCatalog [DecidableEq D] (machine : Compose.State backend) (key : Compose.ObjectKey)
    (decode : ByteArray → Option (Pages A)) (digest : Pages A → D)
    (register : Nat → Nat → Register D) (got : RootFetch Nat D (Header D)) : Option (Material × Directory A) := do
  let pages ← retainedPages machine key decode
  if digest pages = got.bytes.catalog ∧
      (register got.db got.through).winner = some got.bytes.catalog then
    some (decodePages pages got.bytes.owed)
  else none

private theorem bootCatalog_write [DecidableEq D] {machine : Compose.State backend}
    {key : Compose.ObjectKey} {decode : ByteArray → Option (Pages A)}
    {got : RootFetch Nat D (Header D)}
    (read : retainedPages machine key decode = some (writePages image))
    (named : got.bytes.catalog = store.digest (writePages image))
    (owed : got.bytes.owed = image.material.owed)
    (winner : (store.register got.db got.through).winner = some got.bytes.catalog) :
    bootCatalog machine key decode store.digest store.register got =
      some (image.material, directory image.receipts) := by
  rw [bootCatalog, read]
  change (if store.digest (writePages image) = got.bytes.catalog ∧
    (store.register got.db got.through).winner = some got.bytes.catalog then
    some (decodePages (writePages image) got.bytes.owed) else none) = _
  rw [ite_eq_left ⟨named.symm, winner⟩, owed, decoded_write]

theorem bootCatalog_stop [DecidableEq D] (machine : Compose.State backend)
    (key : Compose.ObjectKey) (decode : ByteArray → Option (Pages A)) (digest : Pages A → D)
    (register : Nat → Nat → Register D) (got : RootFetch Nat D (Header D))
    (stop : machine.store.objects key = none ∨
      (register got.db got.through).winner ≠ some got.bytes.catalog) :
    bootCatalog machine key decode digest register got = none := by
  rcases stop with missing | rival
  · simp [bootCatalog, retainedPages_missing machine key decode missing]
  · cases h : retainedPages machine key decode <;> simp [bootCatalog, h, rival]

/-- The reclamation witness is the single-leaf projection at this very
object name. The log head may include later publication records. The
result supplies their retention, not their execution or a fresh lease. -/
theorem Published.reacquired [DecidableEq D] (pub : Published line source store i cut image ref)
    (positive : 0 < cut) (head : Nat) (applied : cut ≤ head)
    (binding : Binding store) (got : RootFetch Nat D (Header D))
    {candidate stored : RootWitness Nat D} {loss : Option (List Nat)}
    (request : candidate.ref = ref)
    (completed : RootWitness.Completed store.policy store.hash store.noRoot candidate stored loss got)
    (valid : store.validHeader got.bytes)
    {initial before down replacement : Compose.State backend} {node writer : Compose.NodeId}
    (crash : Compose.Next before (.crash node) down)
    (restart : Compose.Next down (.restart node) replacement)
    (key : Compose.ObjectKey) (encode : Pages A → Option ByteArray)
    (decode : ByteArray → Option (Pages A))
    (roundtrip : ∀ p b, encode p = some b → decode b = some p)
    {bytes : ByteArray} (encoded : encode (writePages image) = some bytes)
    (put : Compose.Next initial (.object writer (.put key bytes true)) before) :
    let prior := Reclaim.Replacement.atHead key cut head
    let compact : Reclaim.State := { Reclaim.Replacement.dropReader prior with floor := cut }
    ¬ Reclaim.TrimSafe prior cut ∧
    Reclaim.trimBound (Reclaim.Replacement.dropReader prior) = cut ∧
    (∃ next, Reclaim.apply compact none
      (.retain (.session key.incarnation) 2 (Reclaim.replayTarget cut)) = .ok next ∧
      next.reach (.obj key) ∧ ∀ p, cut < p → p ≤ head → next.reach (.pos p)) ∧
    got.through = cut ∧ bootCatalog replacement key decode store.digest store.register got =
      some (image.material, directory image.receipts) := by
  intro prior compact
  obtain ⟨_, blocked, bound, _⟩ :=
    Reclaim.Replacement.retirement_tail key cut head positive applied
  obtain ⟨_, next, admitted, _, pin, tail⟩ :=
    Reclaim.Replacement.second_reader key cut head positive applied
  have matched := completed.matched
  rw [request] at matched
  obtain ⟨_, db, digest, through, _⟩ := RootRef.matches_exact matched
  have named := congrArg (fun r : RootRef Nat D => r.root) pub.emitted
  have headerEq := binding.header valid pub.canonical (digest.trans named)
  have database : got.db = source.db := db.trans (congrArg RootRef.db pub.emitted)
  have position : got.through = cut :=
    through.trans ((congrArg RootRef.through pub.emitted).trans pub.through)
  have written : before.store.objects key = some bytes := by
    cases put with
    | object _ created =>
      cases created
      exact Compose.update_at _ _ _
  have kept : replacement.store = down.store := by cases restart; rfl
  have read : retainedPages replacement key decode = some (writePages image) := by
    rw [retainedPages, kept, crash.crash_durable.2.1, written]
    exact roundtrip _ _ encoded
  refine ⟨blocked, bound, ⟨next, admitted, pin, tail⟩, position, ?_⟩
  have namedCatalog : got.bytes.catalog = store.digest (writePages image) :=
    congrArg Header.catalog headerEq
  apply bootCatalog_write read namedCatalog (congrArg Header.owed headerEq)
  rw [database, position, namedCatalog]
  exact pub.won

/-- Keep the very same fetch, register, object name and decoder.
Even another valid catalog at that address cannot stand in for the
published contents. The digest comparison is on the complete pages. -/
theorem stale_catalog [DecidableEq D] (machine : Compose.State backend)
    (key : Compose.ObjectKey) (decode : ByteArray → Option (Pages A))
    (got : RootFetch Nat D (Header D)) (binding : Binding store)
    (named : got.bytes.catalog = store.digest (writePages image))
    (valid : store.validPages (writePages image)) (other : Pages A)
    (supported : store.validPages other) (different : other ≠ writePages image)
    (stale : retainedPages machine key decode = some other) :
    bootCatalog machine key decode store.digest store.register got = none := by
  have mismatch : store.digest other ≠ got.bytes.catalog :=
    fun same => different (binding.catalog supported valid (same.trans named))
  simp [bootCatalog, stale, mismatch]

/-- Opening the surviving catalog selects a pin, but its file can
still be denied even with the correct manifest and descriptor. -/
theorem retained_denied (opened : Option (Material × Directory A))
    (restored : opened = some (image.material, directory image.receipts))
    (access : Repr.Catalog.Cold.Storage) {pin : Pin} {index group slot : Nat}
    {summary : Repr.Catalog.Cold.Summary} {file : Repr.Catalog.File}
    (held : image.material.pins[index]? = some pin)
    (selected : pin.held.archive[group]? = some summary) (chosen : summary.2[slot]? = some file)
    (manifest : access.manifests summary.1 = some summary.2) (within : file.first ≤ pin.cap)
    (direct : access.successor pin.child file.name = none)
    (descriptor : access.metadata file.name = some file.descriptor) :
    let read := fun files => opened.bind fun view =>
      view.1.pins[index]?.bind fun saved => serve files saved group slot 0
    read { access with permitted := fun _ => true } = some (summary, .opened file) ∧
    read { access with permitted := fun _ => false } = some (summary, .denied) := by
  intro read
  have member : file ∈ summary.2 := List.mem_of_getElem? chosen
  simp [read, restored, held, serve, selected, chosen, Repr.Catalog.Cold.readRun,
    manifest, member, Nat.not_lt.mpr within, Repr.Catalog.Cold.follow, direct,
    Repr.Catalog.Cold.terminal, descriptor]

end Reacquisition

#print axioms Published.reacquired
#print axioms stagedA
#print axioms Surviving.birth_and_three
#print axioms staged_retry
#print axioms Surviving.retained_resume
#print axioms Surviving.no_object

end
end RTDB.System.Multi.RecoveredImage

namespace RTDB.System.Multi.RootPublication

open RecoveredImage
open RTDB.Core.Resolve
open _root_.Logkeeper.Ideal (Sys)
open _root_.Logkeeper.Composition (RootFetch RootWitness RootRef)

/-- The read samples the deployment at the publication's committed
readback time. The backend projection, object addressing, supported
encoding and physical header authentication remain external evidence.
As in ClosureComplete, the recovery owner's identifier is independent
of the physical cut fixed by the suffix and the matched header.
Neither a decoded catalog nor a logical page lookup is an input. -/
theorem Publication.retained_catalog {Value W B D X V A : Type} [DecidableEq D]
    {backend : Compose.Backend Value} (run : Compose.Run (Compose.machine backend))
    (key : Compose.ObjectKey) (stream : Compose.DatabaseId → Nat)
    (project : Compose.DatabaseId → backend.State → Sys Nat W B X)
    {H : D → B → D} {d0 : D} {writerKey : W → Nat}
    {line : Log.Logkeeper.Timeline H d0 writerKey
      (fun t => project key.incarnation (run.state t).log)}
    {source : Source B V A} {store : Store A D} {i : Nat} {p : Plan}
    {image : Image A} {candidate stored : RootWitness Nat D} {loss : Option (List Nat)}
    (x : Publication line source store i p image candidate.ref)
    {xs : List (Chunk V A)} (prior : Run line source i p.id.through xs)
    (folded : materialize source xs = some image.material)
    (receipts : image.receipts = Retained.project (events xs))
    (scope : stream key.incarnation = source.db)
    (binding : Binding store) (got : RootFetch Nat D (Header D))
    (completed : RootWitness.Completed store.policy store.hash store.noRoot candidate stored loss got)
    (valid : store.validHeader got.bytes)
    (encode : Pages A → Option ByteArray) (decode : ByteArray → Option (Pages A))
    (roundtrip : ∀ pages b, encode pages = some b → decode b = some pages)
    {bytes : ByteArray} (encoded : encode (writePages image) = some bytes)
    {start writer node : Nat} {returned : Option ByteArray} {ledger : Compose.Ledger}
    (initial : Execution.LedgerReady ((run.state 0).store.ledgers key.incarnation))
    (ordered : start < x.j) (put : run.action start = .object writer (.put key bytes true))
    (current : (run.state x.j).store.ledgers key.incarnation = some ledger)
    {id : Reclaim.RootId} {root : Reclaim.Root} {announcement : Nat}
    (live : ledger.image.live id root) (owner : root.owner = .recovery announcement)
    (names : .obj key ∈ root.target.names) (known : ledger.image.known root.target)
    (suffix : root.target.suffix = some (p.id.through + 1))
    (read : run.action x.j = .object node (.read key returned)) :
    let book := p.finish (store.digest (writePages image)) x.prior x.checks
    book.tag = x.prior.tag + 2 ∧
    got.db = stream key.incarnation ∧ got.through = p.id.through ∧
    (book.value.roots p.id.through).winner = some got.bytes.catalog ∧
    returned = some bytes ∧ returned.bind decode = some (writePages image) ∧
    bootCatalog (run.state x.j) key decode store.digest store.register got =
      some (image.material, directory image.receipts) ∧
    xs.flatten.length = got.through ∧
    (∀ j target ys, Suffix line source i p.id.through xs j target ys →
      Run line source j target (xs ++ ys) ∧
      (bootCatalog (run.state x.j) key decode store.digest store.register got).bind
        (fun view => replay source view ys) = full source (xs ++ ys)) ∧
    ∀ pos, p.id.through < pos → pos ≤ ledger.image.head → ledger.image.reach (.pos pos) := by
  -- Use the two observed projections without normalizing the register implementation.
  have generation := x.generation
  generalize p.finish (store.digest (writePages image)) x.prior x.checks = book at generation ⊢
  dsimp only at generation ⊢
  have reach : ledger.image.reach (.obj key) :=
    .seed (Or.inr (Or.inr ⟨id, root, live, Or.inl names⟩))
  obtain ⟨present, delivered⟩ :=
    Execution.created_read_exact run ordered initial put current reach read
  have closed : Reclaim.ClosureComplete ledger.image id p.id.through :=
    ⟨⟨root, announcement, live, owner, suffix, known⟩⟩
  obtain ⟨_, db, digest, through, _⟩ := RootRef.matches_exact completed.matched
  have database : got.db = source.db := db.trans (congrArg RootRef.db x.emitted)
  have position : got.through = p.id.through := through.trans (congrArg RootRef.through x.emitted)
  have same := binding.header valid x.canonical (digest.trans (congrArg RootRef.root x.emitted))
  have named : got.bytes.catalog = store.digest (writePages image) := congrArg Header.catalog same
  have pages : retainedPages (run.state x.j) key decode = some (writePages image) := by
    rw [retainedPages, present]
    exact roundtrip _ _ encoded
  have opened : bootCatalog (run.state x.j) key decode store.digest store.register got =
      some (image.material, directory image.receipts) := by
    apply bootCatalog_write pages named (congrArg Header.owed same)
    rw [database, position, named]
    exact (published x).won
  refine ⟨generation.1, database.trans scope.symm, position,
    generation.2.trans (congrArg some named.symm), delivered, ?_, opened,
    prior.slot_count.trans position.symm, ?_,
    fun _ later applied => Reclaim.recovery_suffix_reached closed later applied⟩
  · rw [delivered]
    exact roundtrip _ _ encoded
  · intro j target ys tail
    refine ⟨tail.run prior, ?_⟩
    rw [opened]
    change replay source (image.material, directory image.receipts) ys = _
    rw [receipts]
    unfold full replay
    unfold materialize at folded
    simp only [Logkeeper.Fold.machine_checkpoint, folded]
    rw [directory_suffix _ (coherent (events xs)), directory_suffix _ (coherent [])]
    simp [events, List.flatten_append, Retained.project]

/-- Construct the witness consumed by Database.Checkpoint.opened.
The store projections must report this fetch and this provider response.
The caller supplies neither a successful page lookup nor a decoded view. -/
noncomputable def Publication.openedFromRead {Value W B D X V A : Type}
    {backend : Compose.Backend Value} (run : Compose.Run (Compose.machine backend))
    (key : Compose.ObjectKey) (stream : Compose.DatabaseId → Nat)
    (project : Compose.DatabaseId → backend.State → Sys Nat W B X)
    {H : D → B → D} {d0 : D} {writerKey : W → Nat}
    {line : Log.Logkeeper.Timeline H d0 writerKey
      (fun t => project key.incarnation (run.state t).log)}
    {source : Source B V A} {store : Store A D} {i : Nat} {p : Plan}
    {image : Image A} {candidate stored : RootWitness Nat D} {loss : Option (List Nat)}
    (x : Publication line source store i p image candidate.ref)
    (scope : stream key.incarnation = source.db)
    (binding : Binding store) (got : RootFetch Nat D (Header D))
    (found : store.lookup candidate.ref = some ⟨got, stored, loss⟩)
    (completed : RootWitness.Completed store.policy store.hash store.noRoot candidate stored loss got)
    (valid : store.validHeader got.bytes)
    (encode : Pages A → Option ByteArray) (decode : ByteArray → Option (Pages A))
    (roundtrip : ∀ pages b, encode pages = some b → decode b = some pages)
    {bytes : ByteArray} (encoded : encode (writePages image) = some bytes)
    {start writer node : Nat} {returned : Option ByteArray} {ledger : Compose.Ledger}
    (initial : Execution.LedgerReady ((run.state 0).store.ledgers key.incarnation))
    (ordered : start < x.j) (put : run.action start = .object writer (.put key bytes true))
    (current : (run.state x.j).store.ledgers key.incarnation = some ledger)
    (reached : ledger.image.reach (.obj key))
    (read : run.action x.j = .object node (.read key returned))
    (located : store.pages got.bytes.catalog = returned.bind decode) :
    { opening : Opened store candidate.ref // opening.fetched.db = stream key.incarnation } := by
  have delivered := (Execution.created_read_exact run ordered initial put current reached read).2
  have available : store.pages got.bytes.catalog = some (writePages image) := by
    rw [located, delivered]
    exact roundtrip _ _ encoded
  obtain ⟨_, db, digest, _⟩ := RootRef.matches_exact completed.matched
  have same := binding.header valid x.canonical (digest.trans (congrArg RootRef.root x.emitted))
  have mask : got.bytes.mask = candidate.ref.lastMasking := congrArg Header.mask same
  exact ⟨{
    fetched := got
    evidence := candidate.evidence
    maskingBase := candidate.maskingBase
    stored := stored
    loss := loss
    found := found
    checkedBasis := completed
    raised := Nat.le_of_eq mask
    sealedRaise := fun lt => False.elim ((Nat.ne_of_lt lt) mask)
    pages := writePages image
    available := available
    checked := (congrArg Header.catalog same).symm
    canonical := valid
    decoded := x.encoded
  }, db.trans ((congrArg RootRef.db x.emitted).trans scope.symm)⟩

#print axioms Publication.retained_catalog
#print axioms Publication.openedFromRead

end RTDB.System.Multi.RootPublication
