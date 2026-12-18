import RTDB.System.Multi.Logkeeper
import RTDB.Repr.Catalog

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open RTDB.Core.Resolve
open RTDB.Repr.Catalog

/- One table projection. A pin keeps the predecessor's actual summary set and
   file lifetimes. A physical successor changes how it is read, never this cut. -/
structure Pin where
  child : Nat
  cap : Nat
  held : Cold.Head
  deriving DecidableEq

/-- The family head assigns one effect to each issuer position. A boundary
    carries the complete original bytes even though a resolution names the pair. -/
structure Closure where
  issuer : Nat
  position : Nat
  admitted : Core.Time
  deadline : Core.Time
  inflight : Nat
  units : List Core.Digest
  deriving DecidableEq

/-- Authenticated erase entries and the observed committed prefix of each ledger.
    Entries above the mark can already exist in storage. -/
structure Resolution where
  member : Nat
  version : Nat
  resolves : List (Nat × Nat)

structure Ledger where
  marked : Nat → Option Nat
  entries : List Resolution

def pays (db through : Nat) (ledger : Ledger) (debt : Closure) (entry : Resolution) : Bool :=
  entry.member == db && _root_.decide (entry.version ≤ through) &&
    (ledger.marked db).any (fun mark => _root_.decide (entry.version ≤ mark)) &&
    entry.resolves.contains (debt.issuer, debt.position)

def outstanding (db through : Nat) (ledger : Ledger) (birth : List Closure) :=
  birth.filter fun debt => !(ledger.entries.any (pays db through ledger debt))

theorem discharge {db through : Nat} {ledger : Ledger} {debt : Closure} {birth : List Closure}
    (owed : debt ∈ birth) :
    debt ∉ outstanding db through ledger birth ↔
      ∃ e ∈ ledger.entries, e.member = db ∧ e.version ≤ through ∧
        (∃ mark, ledger.marked db = some mark ∧ e.version ≤ mark) ∧
        (debt.issuer, debt.position) ∈ e.resolves := by
  have removed : debt ∉ outstanding db through ledger birth ↔
      ledger.entries.any (pays db through ledger debt) = true := by
    cases found : ledger.entries.any (pays db through ledger debt) <;>
      simp only [outstanding, List.mem_filter, owed, found] <;> decide
  rw [removed, List.any_eq_true]
  cases h : ledger.marked db <;> simp [pays, h, Option.any, and_assoc]

theorem paid_once (db through : Nat) (ledger : Ledger) (birth : List Closure) :
    outstanding db through ledger (outstanding db through ledger birth) =
      outstanding db through ledger birth := by
  simp [outstanding, List.filter_filter]

structure Material where
  catalog : Cold.Head
  pins : List Pin
  owed : List Closure
  deriving DecidableEq

inductive Command where
  | catalog (record : Repr.Catalog.Record)
  | offload (winner : Cold.Replacement)
  | pin (child cap : Nat)
  | release (child : Nat)
  | unchanged

structure Change where
  version : Nat
  command : Command

def change (db table : Nat) (m : Material) (c : Change) : Option Material :=
  match c.command with
  | .catalog record =>
    let (hot, verdict) := Repr.Catalog.step m.catalog.hot c.version record
    if verdict = .applied then some { m with catalog := { m.catalog with hot } } else none
  | .offload r =>
    (Cold.replayCold db table m.catalog c.version r).map fun h => { m with catalog := h }
  | .pin child cap =>
    if cap ≤ c.version ∧ child ∉ m.pins.map Pin.child then
      some { m with pins := ⟨child, cap, m.catalog⟩ :: m.pins }
    else none
  | .release child => some { m with pins := m.pins.filter fun p => p.child != child }
  | .unchanged => some m

variable {W B D X V A : Type} {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}

structure Source (B V A : Type) where
  db : Nat
  table : Nat
  birth : Material
  ledger : Ledger
  basis : StreamBasis
  openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)
  events : Nat → Core.Framed V → Option (List (Retained.Event A))
  command : Nat → Core.Framed V → Option Command
  orders : Retained.Orders A

def Source.lower (src : Source B V A) (f : Core.Framed V) : Option Change := do
  let v ← src.basis.version f.pos
  let cmd ← src.command v f
  return ⟨v, cmd⟩

structure Chunk (A : Type) where
  events : List (Retained.Event A)
  changes : List Change

def events (xs : List (Chunk A)) := xs.flatMap Chunk.events

def advance (src : Source B V A) (prior : Option Material) (chunk : Chunk A) :=
  chunk.changes.foldl (fun m c => do
    let next ← change src.db src.table (← m) c
    return { next with owed := outstanding src.db c.version src.ledger next.owed }) prior

def materialize (src : Source B V A) (xs : List (Chunk A)) :=
  xs.foldl (advance src) (some src.birth)

/-- The two projections are decoded from the same opened, numbered frames.
    The admission witness belongs to the original owner at this predecessor. -/
inductive Page (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (xs : List (Chunk A)) (i : Nat) : Nat → Nat → Nat → Chunk A → Prop where
  | checked {j : Nat} (page : Log.Logkeeper.VerifiedPage H d0 (states j)) (later : i ≤ j)
      {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
      {changes : List Change}
      (read : pageFrames src.basis src.openFrame page.after page.records = some frames)
      (decoded : frames.mapM (streamEvents src.basis src.events) = some groups)
      (catalog : frames.mapM src.lower = some changes)
      (legal : Retained.Serialized src.orders (Retained.project (events xs)) groups.flatten) :
      Page line src xs i page.after j (page.after + page.records.length) ⟨groups.flatten, changes⟩

inductive Run (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A) :
    Nat → Nat → List (Chunk A) → Prop where
  | birth : Run line src 0 0 []
  | next {i n j k : Nat} {xs : List (Chunk A)} {chunk : Chunk A} (prior : Run line src i n xs)
      (page : Page line src xs i n j k chunk) : Run line src j k (xs ++ [chunk])

variable {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
  {i n : Nat} {xs : List (Chunk A)}

theorem Run.journal (run : Run line src i n xs) :
    JournalPrefix line src.basis src.openFrame src.events src.orders i n (events xs) := by
  induction run with
  | birth => exact .empty
  | next prior page ih =>
    cases page with
    | checked response later read decoded _ legal =>
      simpa [events] using JournalPrefix.extend response ih later read decoded legal

structure Image (A : Type) where
  material : Material
  receipts : Retained.State A

/-- The request denotes its collision-free comparison commitment under X-1.
    Equality and intent inspection are the only operations used by retry.
    Neither the original sample nor the writer's last grant is stored. -/
structure Kept (A : Type) where
  fingerprint : Retained.Request
  decision : Retained.Decision A
  units : List Core.Digest
  deriving DecidableEq

structure Entry (A : Type) where
  pos : Core.Pos
  time : Core.Time
  body : Option (Kept A)
  deriving DecidableEq

def keep (row : Retained.Row A) : Entry A :=
  ⟨row.pos, row.time, row.body.map fun tx => ⟨tx.request, tx.decision, tx.units⟩⟩

structure Directory (A : Type) where
  floor : Option Core.Time
  lookup : Retained.Slot → Option (Entry A)

def directory (s : Retained.State A) : Directory A :=
  ⟨s.floor, fun k => (s.rows k).map keep⟩

/-- An annotation for the simulation relation only. The operational path below
    uses the empty annotation even when old frames are permanently gone. -/
def annotate (d : Directory A) (past : Retained.State A) : Retained.State A :=
  ⟨d.floor, fun k => (d.lookup k).map fun row =>
    ⟨row.pos, row.time, row.body.map fun body =>
      ⟨body.fingerprint, row.pos, row.time, body.decision, body.units,
        (((past.rows k).bind Retained.Row.body).map Retained.Tx.admittedAt).getD 0⟩⟩,
    past.lastTx⟩

def Directory.observe (d : Directory A) :=
  Retained.observe (annotate d (Retained.project []))

def Directory.step (d : Directory A) (e : Retained.Event A) :=
  directory (Retained.step (annotate d (Retained.project [])) e)

def Coherent (s : Retained.State A) : Prop :=
  ∀ (k : Retained.Slot) (row : Retained.Row A) (tx : Retained.Tx A),
    s.rows k = some row → row.body = some tx → tx.pos = row.pos ∧ tx.time = row.time

private theorem kept_body {tx : Retained.Tx A} {body : Option (Retained.Tx A)}
    {pred : Retained.Tx A → Bool} (h : body.filter pred = some tx) : body = some tx := by
  cases body with
  | none => cases h
  | some t =>
    cases hit : pred t with
    | false => simp [Option.filter, hit] at h
    | true => simpa [Option.filter, hit] using h

theorem coherent_step {r : Retained.State A} (h : Coherent r) (e : Retained.Event A) :
    Coherent (Retained.step r e) := by
  intro k row tx found body
  cases e with
  | floor => exact h k row tx found body
  | tx grant =>
    simp only [Retained.step] at found
    split at found
    · split at found
      · cases found
        cases body
        exact ⟨rfl, rfl⟩
      · exact h k row tx found body
    · exact h k row tx found body
  | erase _ | restore .. =>
    simp only [Retained.step, Retained.redact] at found
    cases present : r.rows k with
    | none => simp [present] at found
    | some prior =>
      rw [present] at found
      cases found
      exact h k prior tx present (kept_body body)

theorem coherent (es : List (Retained.Event A)) : Coherent (Retained.project es) := by
  suffices ∀ r : Retained.State A, Coherent r → Coherent (es.foldl Retained.step r) from
    this (Retained.project []) (by intro k row tx h; cases h)
  induction es with
  | nil => exact fun _ h => h
  | cons e es ih => exact fun _ h => ih _ (coherent_step h e)

theorem annotate_rows (r past : Retained.State A) (h : Coherent r) (k : Retained.Slot) :
    (annotate (directory r) past).rows k =
      (r.rows k).map (fun row => { row with body := row.body.map fun tx =>
        { tx with admittedAt := (((past.rows k).bind Retained.Row.body).map Retained.Tx.admittedAt).getD 0 } }) := by
  simp only [annotate, directory]
  cases found : r.rows k with
  | none => rfl
  | some row =>
    cases body : row.body with
    | none => simp [keep, body]
    | some tx =>
      obtain ⟨pos, time⟩ := h k row tx found body
      simp [keep, body, pos, time]

theorem observe_directory (r : Retained.State A) (h : Coherent r)
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (directory r).observe q duration available caughtUp =
      Retained.observe r q duration available caughtUp := by
  unfold Directory.observe Retained.observe
  rw [annotate_rows _ _ h]
  cases found : r.rows q.slot with
  | none => rfl
  | some row =>
    cases body : row.body with
    | none => simp [body, annotate, directory]
    | some tx => cases q <;> simp [body, annotate, directory, Retained.compareBody]

theorem directory_step (r : Retained.State A) (h : Coherent r) (e : Retained.Event A) :
    (directory r).step e = directory (Retained.step r e) := by
  let base := annotate (directory r) (Retained.project [])
  have rows := annotate_rows r (Retained.project []) h
  have admissible (k : Retained.Slot) : Retained.admissible base k ↔ Retained.admissible r k := by
    unfold Retained.admissible base
    rw [rows]
    cases r.rows k <;> rfl
  change directory (Retained.step base e) = _
  cases e with
  | tx grant =>
    simp only [Retained.step, admissible]
    split
    · unfold directory
      congr 1
      funext k
      split
      · rfl
      · unfold base
        rw [rows]
        cases r.rows k with
        | none => rfl
        | some row => cases body : row.body <;> simp [keep, body]
    · unfold directory
      congr 1
      funext k
      unfold base
      rw [rows]
      cases r.rows k with
      | none => rfl
      | some row => cases body : row.body <;> simp [keep, body]
  | floor _ | erase _ | restore .. =>
    simp only [Retained.step, Retained.redact, directory]
    congr 1
    funext k
    unfold base
    rw [rows]
    cases r.rows k with
    | none => rfl
    | some row =>
      cases body : row.body <;> simp [keep, body, Option.filter] <;> split <;> rfl

theorem directory_suffix (r : Retained.State A) (h : Coherent r) (es : List (Retained.Event A)) :
    es.foldl Directory.step (directory r) = directory (es.foldl Retained.step r) := by
  induction es generalizing r with
  | nil => rfl
  | cons e es ih =>
    rw [List.foldl_cons, List.foldl_cons, directory_step _ h]
    exact ih _ (coherent_step h e)

structure Pages (A : Type) where
  catalog : Repr.Catalog.Checkpoint × List Cold.Summary
  pins : List Pin
  rows : Directory A

def writePages (s : Image A) : Pages A :=
  ⟨Cold.seal s.material.catalog, s.material.pins, directory s.receipts⟩

def decodePages (p : Pages A) (owed : List Closure) : Material × Directory A :=
  (⟨Cold.reopen p.catalog, p.pins, owed⟩, p.rows)

theorem decoded_write (s : Image A) :
    decodePages (writePages s) s.material.owed = (s.material, directory s.receipts) := by
  simp only [decodePages, writePages, Cold.reopen_seal]

theorem annotate_self (r : Retained.State A) (h : Coherent r) :
    annotate (directory r) r = r := by
  have rows : (annotate (directory r) r).rows = r.rows := by
    funext k
    rw [annotate_rows _ _ h]
    cases r.rows k with
    | none => rfl
    | some row =>
      obtain ⟨pos, time, body⟩ := row
      cases body <;> rfl
  exact congrArg (fun rs => (⟨r.floor, rs, r.lastTx⟩ : Retained.State A)) rows

structure Header (D : Type) where
  through : Nat
  frontier : Nat
  mask : Nat
  catalog : D
  owed : List Closure

structure Store (A D : Type) where
  digest : Pages A → D
  hash : Header D → D
  noRoot : D
  pages : D → Option (Pages A)
  protectedAt : Nat → Nat → D → Prop
  validHeader : Header D → Prop
  validPages : Pages A → Prop

structure Binding (store : Store A D) : Prop where
  header : ∀ {x y}, store.validHeader x → store.validHeader y → store.hash x = store.hash y → x = y
  catalog : ∀ {x y}, store.validPages x → store.validPages y → store.digest x = store.digest y → x = y

def header (store : Store A D) (s : Image A) (through frontier mask : Nat) : Header D :=
  ⟨through, frontier, mask, store.digest (writePages s), s.material.owed⟩

def certify (store : Store A D) (db : Nat) (cp : _root_.Logkeeper.Ideal.Checkpoint D B)
    (s : Image A) (frontier mask sealedMask : Nat) : RootRef Nat D :=
  ⟨db, cp.through, cp.chain, store.hash (header store s cp.through frontier mask), sealedMask⟩

/-- Registration protects the catalog, and the checkpoint selects one precise
    publication over it. Only a sealed park may raise the encoded marker. -/
structure Published (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (store : Store A D) (i n : Nat) (s : Image A) (ref : RootRef Nat D) where
  cp : _root_.Logkeeper.Ideal.Checkpoint D B
  verified : cp.Verified H d0 (states i)
  through : cp.through = n
  frontier : Nat
  mapped : src.basis.version n = some frontier
  mask : Nat
  raised : mask ≤ ref.lastMasking
  bounded : ref.lastMasking ≤ n
  park : mask < ref.lastMasking → ∃ seg, cp.evidence = .sealed seg
  emitted : ref = certify store src.db cp s frontier mask ref.lastMasking
  canonical : store.validHeader (header store s cp.through frontier mask)
  encoded : store.validPages (writePages s)
  registered : store.protectedAt src.db n (store.digest (writePages s))

variable {store : Store A D} {ref : RootRef Nat D} {s : Image A}

theorem Published.history (pub : Published line src store i n s ref) (inj : ChainInjective H) :
    ref.through = n ∧ ref.db = src.db ∧
    chainTo H d0 (_root_.Logkeeper.Ideal.history (states i)) n = ref.chain ∧
    CheckpointCovers H d0 (states i) n := by
  have reach := (line.prefixAt i).rooted.syncTrace.reachable
  have chain := ((reachable_inv inj reach).verified_history pub.verified).1
  have cover := CheckpointCovers.of_verified inj reach pub.verified pub.through.ge
  rw [pub.through] at chain
  rw [pub.emitted]
  exact ⟨pub.through, rfl, chain, cover⟩

/-- These checks use the returned header and available pages. No equation
    about a decoded image, or access to a covered page of the log, is required. -/
structure Opened (store : Store A D) (ref : RootRef Nat D) where
  fetched : RootFetch Nat D (Header D)
  exactRef : ref.Matches store.hash store.noRoot fetched
  pages : Pages A
  available : store.pages fetched.bytes.catalog = some pages
  checked : store.digest pages = fetched.bytes.catalog
  canonical : store.validHeader fetched.bytes
  decoded : store.validPages pages

def Opened.view (read : Opened store ref) : Material × Directory A :=
  decodePages read.pages read.fetched.bytes.owed

theorem Published.opened (pub : Published line src store i n s ref)
    (binding : Binding store) (read : Opened store ref) :
    read.view = (s.material, directory s.receipts) := by
  obtain ⟨_, _, digest, _, _, _⟩ := RootRef.matches_exact read.exactRef
  have emitted := congrArg (fun r : RootRef Nat D => r.root) pub.emitted
  have bytes : read.fetched.bytes = header store s pub.cp.through pub.frontier pub.mask :=
    binding.header read.canonical pub.canonical (digest.trans emitted)
  have pages := binding.catalog read.decoded pub.encoded (read.checked.trans (congrArg Header.catalog bytes))
  unfold Opened.view
  rw [pages, bytes]
  exact decoded_write s

/-- The prefix in a root constructor is historical. Only its selected header
    and catalog pages are read now. Later pages start at its physical cut. -/
inductive Placement (line : Log.Logkeeper.Timeline H d0 key states)
    (src : Source B V A) (store : Store A D) : Nat → Nat → List (Chunk A) → Image A → Prop where
  | birth : Placement line src store 0 0 [] ⟨src.birth, Retained.project []⟩
  | root {i n : Nat} {xs : List (Chunk A)} {m : Material} {ref : RootRef Nat D}
      (prior : Run line src i n xs)
      (folded : materialize src xs = some m)
      (pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref)
      (read : Opened store ref) : Placement line src store i n xs
        ⟨read.view.1, annotate read.view.2 (Retained.project (events xs))⟩
  | next {i n j k : Nat} {xs : List (Chunk A)} {chunk : Chunk A} {prev : Image A} {m : Material}
      (prior : Placement line src store i n xs prev)
      (page : Page line src xs i n j k chunk)
      (applied : advance src (some prev.material) chunk = some m) :
      Placement line src store j k (xs ++ [chunk]) ⟨m, chunk.events.foldl Retained.step prev.receipts⟩

theorem Placement.sound (p : Placement line src store i n xs s) (binding : Binding store) :
    Run line src i n xs ∧ materialize src xs = some s.material ∧
      s.receipts = Retained.project (events xs) := by
  induction p with
  | birth => exact ⟨.birth, rfl, rfl⟩
  | root prior folded pub read =>
    rw [pub.opened binding read]
    exact ⟨prior, folded, annotate_self _ (coherent _)⟩
  | next prior page applied ih =>
    obtain ⟨run, mat, rows⟩ := ih
    refine ⟨.next run page, ?_, ?_⟩
    · unfold materialize at mat ⊢
      rw [List.foldl_append, mat]
      exact applied
    · simp [rows, events, Retained.project, List.foldl_append]

variable {a b : Image A}

theorem same_cut (left : Placement line src store i n xs a)
    (right : Placement line src store i n xs b) (binding : Binding store) : a = b := by
  obtain ⟨_, lm, lr⟩ := left.sound binding
  obtain ⟨_, rm, rr⟩ := right.sound binding
  have hm := Option.some.inj (lm.symm.trans rm)
  have hr := lr.trans rr.symm
  obtain ⟨am, ar⟩ := a
  obtain ⟨bm, br⟩ := b
  change am = bm at hm
  change ar = br at hr
  rw [hm, hr]

theorem Placement.owner (p : Placement line src store i n xs s) (binding : Binding store)
    (k : Retained.Slot) :
    Retained.Serialized src.orders (Retained.project []) (events xs) ∧
      (Retained.applications k (events xs)).length ≤ 1 := by
  have journal := (p.sound binding).1.journal
  exact ⟨journal.serialized, ordered_application journal.ordered k⟩

theorem Placement.writes {E : Type} (p : Placement line src store i n xs s)
    (binding : Binding store) (writes : A → List E)
    {tx : Retained.Tx A} (member : Retained.Event.tx tx ∈ events xs) :
    (Retained.replayMutations writes (events xs)).filter
      (fun pair => _root_.decide (pair.1.request.slot = tx.request.slot)) =
        Retained.mutations writes tx :=
  ordered_mutations (p.sound binding).1.journal.ordered writes member

theorem Placement.observe (p : Placement line src store i n xs s) (binding : Binding store)
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (directory s.receipts).observe q duration available caughtUp =
      Retained.observe s.receipts q duration available caughtUp := by
  rw [(p.sound binding).2.2]
  exact observe_directory _ (coherent _) _ _ _ _

/-- Only decoded directory fields and the remaining event list are needed
    for this query. The prefix is used in the proof of agreement. -/
theorem Published.resume {m : Material}
    (pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (suffix : List (Retained.Event A)) (q : Retained.Query)
    (duration : Nat) (available caughtUp : Bool) :
    (suffix.foldl Directory.step read.view.2).observe q duration available caughtUp =
      Retained.observe (Retained.project (events xs ++ suffix)) q duration available caughtUp := by
  rw [pub.opened binding read]
  change (suffix.foldl Directory.step (directory (Retained.project (events xs)))).observe _ _ _ _ = _
  rw [directory_suffix _ (coherent _)]
  have split : suffix.foldl Retained.step (Retained.project (events xs)) =
      Retained.project (events xs ++ suffix) := by simp [Retained.project, List.foldl_append]
  rw [split]
  exact observe_directory _ (coherent _) _ _ _ _

theorem Published.no_substitute (pub : Published line src store i n s ref)
    (binding : Binding store) (read : Opened store ref)
    (other : RootRef Nat D) (accept : other.Matches store.hash store.noRoot read.fetched) :
    other = ref ∧ read.view = (s.material, directory s.receipts) :=
  ⟨RootRef.matches_unique accept read.exactRef, pub.opened binding read⟩

theorem Published.missing (pub : Published line src store i n s ref)
    (binding : Binding store) (missing : store.pages (store.digest (writePages s)) = none) :
    ¬ Nonempty (Opened store ref) := by
  rintro ⟨read⟩
  have digest := (RootRef.matches_exact read.exactRef).2.2.1
  have emitted := congrArg (fun r : RootRef Nat D => r.root) pub.emitted
  have bytes := binding.header read.canonical pub.canonical (digest.trans emitted)
  have present := read.available
  rw [bytes] at present
  change store.pages (store.digest (writePages s)) = some read.pages at present
  rw [missing] at present
  cases present

/-- The suffix uses no annotations or payloads from before the chosen root.
    A bad catalog command yields none even if the directory could be read. -/
def replay (source : Source B V A) (base : Material × Directory A)
    (tail : List (Chunk A)) : Option (Material × Directory A) :=
  (tail.foldl (advance source) (some base.1)).map fun m =>
    (m, (events tail).foldl Directory.step base.2)

def full (source : Source B V A) (history : List (Chunk A)) :=
  replay source (source.birth, directory (Retained.project [])) history

theorem Published.replay_from {m : Material}
    (pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (folded : materialize src xs = some m) (tail : List (Chunk A)) :
    replay src read.view tail = full src (xs ++ tail) := by
  rw [pub.opened binding read]
  unfold full replay
  unfold materialize at folded
  simp only [List.foldl_append, folded]
  rw [directory_suffix _ (coherent (events xs)), directory_suffix _ (coherent [])]
  simp [events, Retained.project, List.foldl_append]

/-- At the same observed cut the historical run supplies ownership for every
    decision, including decisions whose old packet is no longer available.
    The two actual reads need only their respective pages and suffixes. -/
theorem three_positions {j k u v : Nat} {middle tail : List (Chunk A)}
    {m₁ m₂ : Material} {r₁ r₂ : RootRef Nat D}
    (run : Run line src k v (xs ++ middle ++ tail))
    (early : Published line src store i n ⟨m₁, Retained.project (events xs)⟩ r₁)
    (late : Published line src store j u ⟨m₂, Retained.project (events (xs ++ middle))⟩ r₂)
    (before : Run line src i n xs) (after : Run line src j u (xs ++ middle))
    (h₁ : materialize src xs = some m₁) (h₂ : materialize src (xs ++ middle) = some m₂)
    (binding : Binding store) (read₁ : Opened store r₁) (read₂ : Opened store r₂)
    (inj : ChainInjective H) (slot : Retained.Slot) :
    replay src read₁.view (middle ++ tail) = full src (xs ++ middle ++ tail) ∧
    replay src read₂.view tail = full src (xs ++ middle ++ tail) ∧
    CheckpointCovers H d0 (states i) n ∧ CheckpointCovers H d0 (states j) u ∧
    Retained.Serialized src.orders (Retained.project []) (events xs) ∧
    Retained.Serialized src.orders (Retained.project []) (events (xs ++ middle)) ∧
    (Retained.applications slot (events (xs ++ middle ++ tail))).length ≤ 1 := by
  refine ⟨?_, late.replay_from binding read₂ h₂ tail,
    (early.history inj).2.2.2, (late.history inj).2.2.2,
    before.journal.serialized, after.journal.serialized, ordered_application run.journal.ordered slot⟩
  simpa only [List.append_assoc] using early.replay_from binding read₁ h₁ (middle ++ tail)

section Witnesses

private def file : File := ⟨7, 101, 202, 41, 42, true⟩
private def winner : Cold.Replacement := ⟨1, 9, 41, 42, 0, [(1, 0)], 71, file, []⟩
private def start : Material :=
  ⟨⟨{ live := [file], life := [⟨file, 42, none⟩] }, []⟩, [], []⟩

private def request : Retained.Request :=
  ⟨⟨none, none, none, false, [5], none⟩, [3], none, none, none, [], none, none⟩

private def decision (sample : Core.Time) : Retained.Tx Nat :=
  ⟨request, 45, 120, .refused 9, [], sample⟩

private def debt : Closure := ⟨3, 17, 100, 150, 5, [Vector.replicate 32 7]⟩

private def staged : Option Material := do
  let fork ← change 1 9 { start with owed := [debt] } ⟨43, .pin 2 42⟩
  let cold ← change 1 9 fork ⟨44, .offload winner⟩
  let erased ← change 1 9 cold ⟨46, .catalog .noteErase⟩
  change 1 9 erased ⟨47, .catalog (.noteFloor 42)⟩

private def opened (sample : Core.Time) : Option (Material × Directory Nat) := do
  let m ← staged
  let state := Retained.project [.tx (decision sample), .floor 100]
  return decodePages (writePages ⟨m, state⟩) m.owed

theorem fork_and_debt :
    (opened 90).map (fun p => (p.1.catalog.archive, p.1.catalog.hot.live, p.1.catalog.hot.erased,
        p.1.catalog.hot.floor, p.1.pins.map Pin.held, p.1.owed, p.2.floor)) =
      some ([(71, [file])], [], [46], 42, [start.catalog], [debt], some 100) ∧
    (opened 90).bind (fun p => change 1 9 p.1 ⟨49, .offload { winner with key := 72 }⟩) = none := by
  decide

private def capture (mark : Option Nat) : Ledger :=
  ⟨fun _ => mark, [⟨2, 43, [(3,17)]⟩, ⟨1, 44, [(4,17), (3,18)]⟩, ⟨1, 45, [(3,17)]⟩]⟩

theorem boundary_payment :
    outstanding 1 45 (capture none) [debt] = [debt] ∧
    outstanding 1 45 (capture (some 44)) [debt] = [debt] ∧
    outstanding 1 44 (capture (some 45)) [debt] = [debt] ∧
    outstanding 1 45 (capture (some 45)) [debt, { debt with position := 19 }] =
      [{ debt with position := 19 }] := by
  decide

theorem separate_samples :
    decision 90 ≠ decision 100 ∧
    (opened 90).bind (fun p => p.2.lookup request.slot) =
      (opened 100).bind (fun p => p.2.lookup request.slot) ∧
    (opened 90).map (fun p => p.2.observe (.retry request) 10 true true) =
      some (.original 45 (.refused 9)) ∧
    (opened 90).map (fun p => p.2.observe (.retry request) 10 false true) = some .unavailable ∧
    (opened 90).map (fun p => (p.2.step (.restore 44 45)).observe (.retry request) 10 true true) =
      some (.unverifiable 45) := by
  decide

end Witnesses

#print axioms Published.opened
#print axioms Published.resume
#print axioms Placement.sound
#print axioms three_positions

end RTDB.System.Multi.RecoveredImage
