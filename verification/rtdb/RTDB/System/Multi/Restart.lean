import RTDB.System.Multi.RecoveredImage
import RTDB.System.Multi.NativePublication
import RTDB.System.Multi.RetirementA

set_option autoImplicit false

namespace RTDB.System.Multi.Restart

open _root_.Logkeeper.Composition
open RTDB.Core.Resolve
open RecoveredImage
open NativeHistory (Frame Table)

variable {R A : Type}

noncomputable section

/-- R projects the co-written material of one decision. The authorization
    includes recovery and deadline data. The sibling contributes only a receipt. -/
structure View (R A : Type) where
  material : List (Nat × R)
  rows : Directory A
  head : Nat
  lastTx : Nat × Core.Time
  owed : List Closure

def View.firstOrigin (v : View R A) := v.material.head?.map Prod.fst

/-- Faithful interpretation of four authenticated keyed bodies. This fixes no
    answer, retry key, store state, registration, or later disclosure right. -/
def Valid (row : Nat → R) (decode : R → Option (Retained.Tx A)) : Prop :=
  ∃ a b c d, decode (row 2) = some a ∧ decode (row 3) = some b ∧
    decode (row 12) = some c ∧ decode (row 13) = some d ∧
    a.pos = 42 ∧ a.time = 100 ∧ b.pos = 43 ∧ b.time = 120 ∧
    c.pos = 52 ∧ c.time = 200 ∧ d.pos = 53 ∧ d.time = 220 ∧
    (∃ x, a.decision = .applied x) ∧ (∃ y, c.decision = .applied y)

def transactions (decode : R → Option (Retained.Tx A)) (xs : List R) :=
  (xs.filterMap decode).map Retained.Event.tx

/-- The writer's projection before any interruption. Co-written material is
    tagged with its original version. Ordering includes every control, while
    the transaction predecessor changes only on a keyed decision. -/
def uninterrupted (row : Nat → R) (decode : R → Option (Retained.Tx A)) (n : Nat) : View R A :=
  let fs := NativeHistory.frames.take n
  let writes := fs.filterMap fun f => match f.kind with
    | .authorization | .terminal => some (f.version, row f.lsn)
    | _ => none
  let keyed := fs.filter fun f => match f.kind with
    | .authorization | .terminal | .sibling => true
    | _ => false
  let txs := transactions decode (keyed.map fun f => row f.lsn)
  let head := fs.foldl (fun _ f => f.version) 40
  let last := keyed.foldl (fun _ f => (f.version, Int.ofNat f.time)) (40, 0)
  ⟨writes, directory (Retained.project txs), head, last, []⟩

def reached (row : Nat → R) (decode : R → Option (Retained.Tx A)) : View R A :=
  uninterrupted row decode 13

/-- X-1 symbolic commitment. The opener can compare these tokens, never
    recover a page, the covered records, or a request from a token. -/
structure Commitment (T : Type) where
  private mk ::
  private value : T

private def commit {T : Type} (x : T) : Commitment T := ⟨x⟩

structure Top (R A : Type) where
  files : List Table
  data : Commitment (List (Nat × R))
  retry : Commitment (Directory A)
  frontier : Nat
  lastTx : Nat × Core.Time

structure Object (R A : Type) where
  through : Nat
  frontier : Nat
  catalog : Commitment (Top R A)
  owed : List Closure

inductive Token (R A : Type) where
  | absent
  | chain (d : NativeHistory.Digest R)
  | object (digest : Commitment (Object R A))

def hashObject (o : Object R A) : Token R A := .object (commit o)

/-- Only a single lookup result is supplied, including the loss wrapper. -/
structure Lookup (R A : Type) where
  fetched : RootFetch Nat (Token R A) (Object R A)
  stored : RootWitness Nat (Token R A)
  loss : Option (List Nat)

/-- Inputs left after the drop. The chain fields are commitments from the
    fenced predecessor and the surviving committed packet respectively.
    There is no predecessor reader or point pack here. -/
structure Survives (R A : Type) where
  boundary : NativeHistory.Digest R
  tip : NativeHistory.Digest R
  request : RootWitness Nat (Token R A)
  lookup : Option (Lookup R A)
  register : Register (Commitment (Top R A))
  catalog : Option (Top R A)
  data : Option (List (Nat × R))
  retry : Option (Directory A)
  frames : List Frame
  records : List R

def policy (boundary : NativeHistory.Digest R) : RootPolicy Nat (Token R A) :=
  ⟨fun db evidence through digest =>
    db = 1 ∧ evidence = .sealed 1 ∧ through = 3 ∧ digest = .chain boundary, 3, 2⟩

/-- This recording has no new loss on segment 1 or 2. A loss declaration
    on the import was consumed at birth. A changed lookup needs a new check. -/
def Checked (s : Survives R A) (l : Lookup R A) (top : Top R A) : Prop :=
  RootWitness.Completed (policy s.boundary) hashObject .absent s.request l.stored l.loss l.fetched ∧
  l.loss = none ∧ s.request.ref.lastMasking = 0 ∧
  l.fetched.bytes.through = l.fetched.through ∧
  l.fetched.bytes.frontier = l.fetched.through + 40 ∧
  top.frontier = l.fetched.bytes.frontier ∧ commit top = l.fetched.bytes.catalog ∧
  s.register.winner = some l.fetched.bytes.catalog

open Classical

/-- A joint read asks for both pages. Other queries can need fewer pages.
    This is the promoted path after retirement. A protected pending base
    can still support replay before retirement (Protected.replay_from). -/
def checkPages (s : Survives R A) (l : Lookup R A) (top : Top R A)
    (data : List (Nat × R)) (retry : Directory A) : Option (View R A × List Table) :=
  if Checked s l top ∧ commit data = top.data ∧ commit retry = top.retry then
    some (⟨data, retry, top.frontier, top.lastTx, l.fetched.bytes.owed⟩, top.files)
  else none

def reopen (s : Survives R A) : Option (View R A × List Table) := do
  let l ← s.lookup
  let top ← s.catalog
  let data ← s.data
  let retry ← s.retry
  checkPages s l top data retry

/-- Check the row predecessor independently of the ordering predecessor,
    even for a control. The authenticated frame codec supplies the physical
    coordinates alongside each owner body. -/
def follows (head : Nat) (prior : Nat × Core.Time) (f : Frame) : Bool :=
  f.segment == 2 && f.lsn + 40 == f.version && f.version == head + 1 &&
    f.globalThrough == head && f.priorRow == prior.1 && Int.ofNat f.priorTime == prior.2

/-- A boundary that froze rows is already reflected in the opened catalog.
    Consume its actual file entries exactly once, in descriptor order. -/
def controls (head : Nat) (prior : Nat × Core.Time) (files : List Table) :
    List Frame → Option Nat
  | [] => none
  | f :: rest =>
    if follows head prior f && Int.ofNat f.time == prior.2 then
      match f.kind, files with
      | .boundary endPos through, _ =>
        if f.lsn == 4 && f.packetEnd == 4 && endPos + 1 == f.lsn && through == prior.1 then
          controls f.version prior files rest
        else none
      | .publish name through, file :: more =>
        if f.lsn > 4 ∧ f.packetEnd = 10 ∧ name = file ∧ through = prior.1 then
          controls f.version prior more rest
        else none
      | .rootPublish through frontier, [] =>
        if through == 3 && frontier == 43 && f.packetEnd == 11 && rest.isEmpty then some f.version else none
      | _, _ => none
    else none

def applyTx (decode : R → Option (Retained.Tx A)) (v : View R A) (f : Frame) (r : R) :
    Option (View R A) :=
  (decode r).bind fun t =>
  if follows v.head v.lastTx f && f.packetEnd == 13 && t.pos == f.version && t.time == Int.ofNat f.time then
    let updated := { v with rows := v.rows.step (.tx t), head := f.version, lastTx := (t.pos, t.time) }
    match f.kind, t.decision with
    | .terminal, .applied _ => some { updated with material := v.material ++ [(t.pos, r)] }
    | .sibling, _ => some updated
    | _, _ => none
  else none

def settle (ledger : Ledger) (v : View R A) : View R A :=
  { v with owed := outstanding 1 v.head ledger v.owed }

/-- Check every physical body against the committed tip, including bodies
    with no receipt effect. Only the last packet projects keyed events. -/
def replayTail (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (base : View R A × List Table) (frames : List Frame) (records : List R) : Option (View R A) := do
  let head ← controls base.1.head base.1.lastTx base.2 (frames.take 8)
  match frames.drop 8, records.drop 8 with
  | [f, g], [r, t] =>
    match f.kind, g.kind with
    | .terminal, .sibling =>
      let first ← applyTx decode { base.1 with head } f r
      let last ← applyTx decode first g t
      return settle ledger last
    | _, _ => none
  | _, _ => none

def resume (decode : R → Option (Retained.Tx A)) (ledger : Ledger)
    (s : Survives R A) : Option (View R A) :=
  (reopen s).bind fun base =>
  if s.records.foldl NativeHistory.link s.boundary = s.tip then
    replayTail decode ledger base s.frames s.records
  else none

/-- Historical construction of the files frozen at 43. The six descriptors
    are the file emissions of the producer, before the RootPublish record. -/
def files := NativeHistory.files ((NativeHistory.frames.take 3).flatMap fun f =>
  NativeHistory.predecessorChanges f.kind)

def frozen (row : Nat → R) (decode : R → Option (Retained.Tx A)) : View R A :=
  uninterrupted row decode 3

def topOf (v : View R A) : Top R A :=
  ⟨files, commit v.material, commit v.rows, v.head, v.lastTx⟩

/-- The writer commits the frozen catalog before appending its publication. -/
def catalogDigest (row : Nat → R) (decode : R → Option (Retained.Tx A)) :=
  commit (topOf (frozen row decode))

def fetchedAt (row : Nat → R) (v : View R A)
    (point : Nat × Commitment (Top R A)) : Lookup R A :=
  let cp := NativeHistory.root row
  let body : Object R A := ⟨point.1, v.head, point.2, v.owed⟩
  let key : RootRef Nat (Token R A) := ⟨1, point.1, .chain cp.chain, hashObject body, 0⟩
  let witness : RootWitness Nat (Token R A) := ⟨key, .sealed 1, 0⟩
  ⟨⟨1, point.1, .chain cp.chain, body, some key⟩, witness, none⟩

def objectAt (row : Nat → R) (v : View R A) : Lookup R A :=
  fetchedAt row v (NativePublication.prepare row (commit (topOf v))).point

/-- Take the result of the recorded durable put. A staged catalog has
    no such response. The request itself comes from the certified cut. -/
def lookupAt (row : Nat → R) (v : View R A) (stop : NativePublication.Stop) :=
  (NativePublication.record row (commit (topOf v)) stop).media.replay.map (fetchedAt row v)

def issue (row : Nat → R) (v : View R A) : Survives R A :=
  let cp := NativeHistory.root row
  let request : RootWitness Nat (Token R A) :=
    ⟨⟨1, cp.through, .chain cp.chain, hashObject ⟨cp.through, v.head, commit (topOf v), v.owed⟩, 0⟩, .sealed 1, 0⟩
  ⟨cp.chain, (NativeHistory.batch13 row).chain, request, lookupAt row v (.afterSwap [.current]),
   NativePublication.register row (commit (topOf v)), some (topOf v), some v.material, some v.rows,
   (NativeHistory.frames.drop 3).take 10, RetirementA.suffix row⟩

def emptyLedger : Ledger := ⟨fun _ => none, []⟩

def recover (row : Nat → R) (decode : R → Option (Retained.Tx A)) :=
  resume decode emptyLedger (issue row (frozen row decode))

theorem interrupted (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let v := frozen row decode
    let digest := commit (topOf v)
    let pending := NativePublication.record row digest .unknownLanded
    lookupAt row v .beforePut = none ∧
    lookupAt row v .unknownMissing = some (objectAt row v) ∧
    lookupAt row v .unknownLanded = some (objectAt row v) ∧
    (pending.localRoots 3).protects digest ∧
    ¬ NativePublication.forkable (pending.localRoots 3) digest ∧
    ¬ NativePublication.publicationGate pending := by
  let digest := commit (topOf (frozen row decode))
  have branch := (NativePublication.interruptions row digest).2.2.2.1 .unknownLanded (by simp)
  exact ⟨rfl,rfl,rfl,branch.2⟩

/-- Consistency of a jointly issued object and register. This does not
    identify the writer image. The served history uses only frozen. -/
theorem promoted (row : Nat → R) (v : View R A) (frontier : v.head = 43) :
    Checked (issue row v) (objectAt row v) (topOf v) := by
  have check : (objectAt row v).stored.Checked (policy (NativeHistory.root row).chain) :=
    ⟨Nat.le_refl _, Nat.zero_le _, rfl, rfl, rfl, rfl⟩
  refine ⟨⟨check, ?_, rfl, check, True.intro, rfl, rfl, rfl, rfl, rfl⟩,
    rfl, rfl, rfl, frontier, rfl, rfl, NativePublication.won row (commit (topOf v))⟩
  intro h
  cases h

theorem reopened (row : Nat → R) (v : View R A) (frontier : v.head = 43) :
    reopen (issue row v) = some (v, files) := by
  change checkPages (issue row v) (objectAt row v) (topOf v) v.material v.rows = _
  unfold checkPages
  have ok : Checked (issue row v) (objectAt row v) (topOf v) ∧
      commit v.material = (topOf v).data ∧ commit v.rows = (topOf v).retry :=
    ⟨promoted row v frontier, rfl, rfl⟩
  rw [if_pos ok]

theorem maintenance :
    controls 43 (43, 120) files ((NativeHistory.frames.drop 3).take 8) = some 51 := by
  rfl

private theorem suffix_bound (row : Nat → R) :
    (RetirementA.suffix row).foldl NativeHistory.link (NativeHistory.root row).chain =
      (NativeHistory.batch13 row).chain := by
  rw [RetirementA.suffix_eq]
  exact NativeHistory.suffix_chain row

/-- This extra parameter exercises the general member-local rule. The served
    writer cut below has no debt. A writerless projection can carry debt. -/
theorem resumed (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode)
    (ledger : Ledger) (owed : List Closure) :
    resume decode ledger (issue row { frozen row decode with owed }) =
      some { reached row decode with owed := outstanding 1 53 ledger owed } := by
  let v := { frozen row decode with owed }
  have bound : (issue row v).records.foldl NativeHistory.link (issue row v).boundary =
      (issue row v).tip := suffix_bound row
  change resume decode ledger (issue row v) = _
  unfold resume
  rw [reopened row v rfl, Option.bind_some, if_pos bound]
  change replayTail decode ledger (v, files) ((NativeHistory.frames.drop 3).take 10)
      (RetirementA.suffix row) = _
  rw [RetirementA.suffix_eq]
  obtain ⟨a,b,c,d,ha,hb,hc,hd,_,_,_,_,pc,tc,pd,td,_,x,hx⟩ := h
  let before := transactions decode [row 2, row 3]
  let after := [Retained.Event.tx c, Retained.Event.tx d]
  have directoryEq : ((directory (Retained.project before)).step (.tx c)).step (.tx d) =
      (reached row decode).rows := by
    have split : transactions decode [row 2, row 3, row 12, row 13] = before ++ after := by
      simp [transactions, before, after, ha, hb, hc, hd]
    change after.foldl Directory.step (directory (Retained.project before)) =
      directory (Retained.project (transactions decode [row 2, row 3, row 12, row 13]))
    rw [split, Retained.checkpoint, directory_suffix _ (coherent before)]
  let f : Frame := ⟨2,12,52,.terminal,43,120,51,200,13⟩
  let g : Frame := ⟨2,13,53,.sibling,52,200,52,220,13⟩
  let first : View R A := ⟨[(42,row 2),(52,row 12)],
    (directory (Retained.project before)).step (.tx c), 52, (52,200), owed⟩
  have terminal : applyTx decode { v with head := 51 } f (row 12) = some first := by
    unfold applyTx
    rw [hc, Option.bind_some]
    simp only [pc, tc, hx] <;> rfl
  have sibling : applyTx decode first g (row 13) =
      some { reached row decode with owed } := by
    unfold applyTx
    rw [hd, Option.bind_some]
    simp only [pd, td]
    change some (View.mk [(42,row 2),(52,row 12)] (first.rows.step (.tx d)) 53 (53,220) owed) = _
    rw [show first.rows.step (.tx d) = (reached row decode).rows from directoryEq] <;> rfl
  change (applyTx decode { v with head := 51 } f (row 12)).bind
    (fun first => (applyTx decode first g (row 13)).bind fun last => some (settle ledger last)) = _
  rw [terminal, Option.bind_some, sibling] <;> rfl

theorem recovered (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode) :
    recover row decode = some (reached row decode) :=
  resumed row decode h emptyLedger []

/-- X-1 fixes the owner decoder before considering any substitute image.
    The historical derivation reads the applied control. Only the resulting
    register is carried into the post-retirement reader. -/
theorem bound_restart (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode)
    (decodeRoot : R → Option (Nat × Nat × Commitment (Top R A)))
    (names : NativePublication.Names row (catalogDigest row decode) decodeRoot) :
    NativePublication.fromRecord row decodeRoot = some (issue row (frozen row decode)).register ∧
    (NativePublication.fromRecord row decodeRoot).bind Register.winner = some (catalogDigest row decode) ∧
    recover row decode = some (reached row decode) := by
  obtain ⟨source, winner⟩ := NativePublication.bound row (catalogDigest row decode) decodeRoot names
  refine ⟨source, ?_, recovered row decode h⟩
  rw [source, Option.bind_some] <;> exact winner

theorem observations (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode)
    (q : Retained.Query) (duration : Nat) (available caughtUp : Bool) :
    (recover row decode).map (fun v =>
      (v.material, v.head, v.lastTx, v.owed, v.rows.observe q duration available caughtUp)) =
    some ([(42, row 2), (52, row 12)], 53, (53, 220), [],
      Retained.observe (Retained.project (transactions decode [row 2,row 3,row 12,row 13]))
        q duration available caughtUp) := by
  rw [recovered row decode h, ← observe_directory _ (coherent
    (transactions decode [row 2,row 3,row 12,row 13])) q duration available caughtUp] <;> rfl

theorem points (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode) :
    recover row decode = some (reached row decode) ∧
    RetirementA.archived row = some (row 2) ∧ RetirementA.live row = some (row 12) :=
  ⟨recovered row decode h, (RetirementA.archived_position row).1, (RetirementA.live_position row).1⟩

theorem missing_point (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode) :
    recover row decode = some (reached row decode) ∧ RetirementA.archiveRead row none = none :=
  ⟨recovered row decode h, RetirementA.missing row⟩

/-- Every body has one physical opening at its own position. X-1 is the
    correspondence between the owner's encoding and these frame fields. -/
theorem aligned (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let s := issue row (frozen row decode)
    (s.frames.map some).zip s.records =
      [4,5,6,7,8,9,10,11,12,13].map fun p =>
        (NativeHistory.atLsn p, (NativeHistory.restart row).log 2 p) := by
  change (((NativeHistory.frames.drop 3).take 10).map some).zip (RetirementA.suffix row) = _
  rw [RetirementA.suffix_eq] <;> rfl

/-- The envelope verifier is specialized to the fence installed at this
    boundary. The history witness stays outside the reader argument. -/
theorem joint (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode) :
    let v := frozen row decode
    let s := issue row v
    (NativeHistory.root row).Verified NativeHistory.link NativeHistory.seed (NativeHistory.published row) ∧
    (NativeHistory.root row).evidence = .sealed 1 ∧
    s.boundary = (NativeHistory.root row).chain ∧
    Checked s (objectAt row v) (topOf v) ∧
    (NativeHistory.restart row).keys 1 = .deleted ∧
    (NativeHistory.restart row).dropped 1 = true ∧
    s.frames.map (fun f => (NativeHistory.restart row).log f.segment f.lsn) = s.records ∧
    s.records.foldl NativeHistory.link s.boundary = s.tip ∧
    resume decode emptyLedger s = some (uninterrupted row decode 13) ∧
    (recover row decode).map View.material =
      some [(42,row 2),(52,row 12)] ∧
    RetirementA.archived row = some (row 2) ∧ RetirementA.live row = some (row 12) := by
  obtain ⟨ok, old, live⟩ := points row decode h
  refine ⟨NativeHistory.verified row, rfl, rfl, promoted row (frozen row decode) rfl, rfl, rfl, ?_,
    suffix_bound row, ok, ?_, old, live⟩
  · exact (NativeHistory.scheduled row).2.2.2.2.trans (RetirementA.suffix_eq row).symm
  · rw [ok] <;> rfl

/-- Projection of the two funded writes only. A permitted historical read
    also needs a retained lower bound and a cut reached by this reader. -/
def changesThrough (v : View R A) (floor requested : Nat) (permitted : Bool) :=
  if permitted = true ∧ 40 ≤ requested ∧ floor ≤ requested ∧ requested ≤ v.head then
    some (v.material.filter fun entry => decide (entry.1 ≤ requested))
  else none

theorem history_bounds (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode) :
    let read := fun floor cut grant =>
      (recover row decode).bind fun v => changesThrough v floor cut grant
    read 40 43 true = some [(42,row 2)] ∧
    read 40 52 true = some [(42,row 2),(52,row 12)] ∧
    read 44 43 true = none ∧ read 40 54 true = none ∧ read 40 53 false = none := by
  dsimp only
  rw [recovered row decode h]
  exact ⟨rfl,rfl,rfl,rfl,rfl⟩

theorem missing_pages (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let s := issue row (frozen row decode)
    resume decode emptyLedger { s with data := none } = none ∧
    resume decode emptyLedger { s with retry := none } = none ∧
    resume decode emptyLedger { s with catalog := none } = none ∧
    resume decode emptyLedger { s with lookup := none } = none :=
  ⟨rfl, rfl, rfl, rfl⟩

private theorem refused (decode : R → Option (Retained.Tx A)) (s : Survives R A)
    (l : Lookup R A) (top : Top R A) (data : List (Nat × R)) (retry : Directory A)
    (bad : ¬ (Checked s l top ∧ commit data = top.data ∧ commit retry = top.retry)) :
    resume decode emptyLedger { s with lookup := some l, catalog := some top,
      data := some data, retry := some retry } = none := by
  have no : reopen { s with lookup := some l, catalog := some top,
      data := some data, retry := some retry } = none := by
    change checkPages s l top data retry = none
    unfold checkPages
    exact if_neg bad
  unfold resume
  rw [no, Option.bind_none]

theorem substitutions (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let v := frozen row decode
    let s := issue row v
    let l := objectAt row v
    resume decode emptyLedger { s with data := some [] } = none ∧
    resume decode emptyLedger { s with catalog := some { topOf v with frontier := 44 } } = none ∧
    resume decode emptyLedger { s with lookup := some { l with loss := some [1,2] } } = none ∧
    resume decode emptyLedger { s with lookup := some { l with stored :=
      { l.stored with evidence := .sealed 2 } } } = none ∧
    resume decode emptyLedger { s with register := ⟨[commit (topOf v)], none, []⟩ } = none := by
  let v := frozen row decode
  let s := issue row v
  let l := objectAt row v
  refine ⟨refused decode s l (topOf v) [] v.rows ?_,
    refused decode s l { topOf v with frontier := 44 } v.material v.rows ?_,
    refused decode s { l with loss := some [1,2] } (topOf v) v.material v.rows ?_,
    refused decode s { l with stored := { l.stored with evidence := .sealed 2 } }
      (topOf v) v.material v.rows ?_,
    refused decode { s with register := ⟨[commit (topOf v)], none, []⟩ }
      l (topOf v) v.material v.rows ?_⟩
  · intro h
    have eq : ([] : List (Nat × R)) = [(42,row 2)] := congrArg Commitment.value h.2.1
    cases eq
  · intro h
    exact (by decide : (44 : Nat) ≠ 43) h.1.2.2.2.2.2.1
  · intro h
    have bad : some [1,2] = (none : Option (List Nat)) := h.1.2.1
    cases bad
  · intro h
    have bad : (_root_.Logkeeper.Ideal.Evidence.sealed (D := Token R A) 2) = .sealed 1 :=
      h.1.1.2.2.2.1.2.2.2.1
    cases bad
  · intro h
    have bad : none = some l.fetched.bytes.catalog := h.1.2.2.2.2.2.2.2
    cases bad

/-- Even self-consistent substitute pages at the same frontier and with the
    same receipts must match the fetched catalog commitment. -/
theorem rival_catalog (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (other : List (Nat × R)) (different : other ≠ [(42,row 2)]) :
    let v := frozen row decode
    let s := issue row v
    resume decode emptyLedger { s with data := some other,
      catalog := some { topOf v with data := commit other } } = none := by
  let v := frozen row decode
  refine refused decode (issue row v) (objectAt row v) { topOf v with data := commit other }
    other v.rows ?_
  intro h
  apply different
  exact congrArg (fun c : Commitment (Top R A) => c.value.data.value) h.1.2.2.2.2.2.2.1

/-- Even replacing the request, object and pages together cannot replace
    the register produced by the same applied control under the same decoder. -/
theorem reissued (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (decodeRoot : R → Option (Nat × Nat × Commitment (Top R A)))
    (names : NativePublication.Names row (catalogDigest row decode) decodeRoot)
    (other : View R A) (different : other.material ≠ [(42,row 2)]) :
    ¬ NativePublication.Names row (commit (topOf other)) decodeRoot ∧
    (NativePublication.fromRecord row decodeRoot).bind (fun register =>
      resume decode emptyLedger { issue row other with register }) = none := by
  have ne : commit (topOf other) ≠ catalogDigest row decode := by
    intro eq
    exact different (congrArg (fun c : Commitment (Top R A) => c.value.data.value) eq)
  have unique := NativePublication.only_catalog row (catalogDigest row decode) decodeRoot names
    (commit (topOf other)) ne
  obtain ⟨source, winner⟩ := NativePublication.bound row (catalogDigest row decode) decodeRoot names
  refine ⟨unique.1, ?_⟩
  rw [source, Option.bind_some]
  let s := { issue row other with register := NativePublication.register row (catalogDigest row decode) }
  refine refused decode s (objectAt row other) (topOf other) other.material other.rows ?_
  intro ok
  have selected : (NativePublication.register row (catalogDigest row decode)).winner =
      some (commit (topOf other)) := ok.1.2.2.2.2.2.2.2
  exact ne (Option.some.inj (selected.symm.trans winner))

theorem broken_predecessor (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let s := issue row (frozen row decode)
    let bad : Frame := ⟨2,4,44,.boundary 3 43,42,120,43,120,4⟩
    resume decode emptyLedger { s with frames := bad :: s.frames.drop 1 } = none := by
  let v := frozen row decode
  let s := issue row v
  let bad : Frame := ⟨2,4,44,.boundary 3 43,42,120,43,120,4⟩
  let changed := { s with frames := bad :: s.frames.drop 1 }
  have opened : reopen changed = some (v, files) := reopened row v rfl
  have bound : changed.records.foldl NativeHistory.link changed.boundary = changed.tip :=
    suffix_bound row
  change resume decode emptyLedger changed = none
  unfold resume
  rw [opened, Option.bind_some, if_pos bound] <;> rfl

theorem omitted_control (row : Nat → R) (decode : R → Option (Retained.Tx A)) :
    let s := issue row (frozen row decode)
    resume decode emptyLedger { s with records := s.records.drop 1 } = none := by
  let v := frozen row decode
  let s := issue row v
  let changed := { s with records := s.records.drop 1 }
  have opened : reopen changed = some (v, files) := reopened row v rfl
  change resume decode emptyLedger changed = none
  unfold resume
  rw [opened, Option.bind_some]
  split
  · change replayTail decode emptyLedger (v, files) s.frames ((RetirementA.suffix row).drop 1) = none
    rw [RetirementA.suffix_eq] <;> rfl
  · rfl

/-- The catalog does not carry inherited erases. The independently supplied
    request names the entire root object, including its obligations. -/
theorem checked_obligations (s : Survives R A) (l : Lookup R A) (top : Top R A)
    (ok : Checked s l top) (body : Object R A) (named : s.request.ref.root = hashObject body) :
    l.fetched.bytes.owed = body.owed := by
  obtain ⟨_, _, _, _, _, _, _, _, digest, same⟩ := ok.1
  have bound : hashObject l.fetched.bytes = hashObject body :=
    digest.trans ((congrArg (fun r : RootRef Nat (Token R A) => r.root) same).trans named)
  exact congrArg (fun c : Commitment (Object R A) => c.value.owed) (Token.object.inj bound)

/-- A replacement with a self-consistent stored witness and the same catalog
    still fails against the original request, before any ledger discharge. -/
theorem changed_obligations (row : Nat → R) (decode : R → Option (Retained.Tx A))
    (v : View R A) (other : List Closure) (different : other ≠ v.owed) :
    let alt := { v with owed := other }
    (issue row alt).register = (issue row v).register ∧
    resume decode emptyLedger { issue row v with lookup := some (objectAt row alt) } = none := by
  let alt := { v with owed := other }
  refine ⟨rfl, refused decode (issue row v) (objectAt row alt) (topOf v) v.material v.rows ?_⟩
  intro ok
  exact different (checked_obligations (issue row v) (objectAt row alt) (topOf v) ok.1
    ⟨3, v.head, commit (topOf v), v.owed⟩ rfl)

theorem local_resolution (row : Nat → R) (decode : R → Option (Retained.Tx A)) (h : Valid row decode)
    (ledger : Ledger) (owed : List Closure) (debt : Closure) (held : debt ∈ owed) :
    let s := issue row { frozen row decode with owed }
    (resume decode ledger s).map View.owed = some (outstanding 1 53 ledger owed) ∧
    (debt ∉ outstanding 1 53 ledger owed ↔
      ∃ e ∈ ledger.entries, e.member = 1 ∧ e.version ≤ 53 ∧
        (∃ mark, ledger.marked 1 = some mark ∧ e.version ≤ mark) ∧
        (debt.issuer, debt.position) ∈ e.resolves) := by
  refine ⟨?_, discharge held⟩
  rw [resumed row decode h ledger owed] <;> rfl

section Example

open Multi.Record.ExampleA (req issued effect)
open NativeHistory (atLsn)

def keyed (r : Option Frame) : Option (Retained.Tx Nat) := do
  let f ← r
  match NativeHistory.Interpretation.item f with
  | .tx t _ => some t
  | .control .. => none

private theorem valid_example : Valid atLsn keyed :=
  ⟨issued 2 42 100 90, issued 3 43 120 90, issued 12 52 200 190, issued 13 53 220 190,
    rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,rfl,⟨42,rfl⟩,⟨52,rfl⟩⟩

/-- On the frame projection every replay header is obtained from the
    surviving records. The two retained payloads project the original
    operations. Point authentication remains a separate read. -/
theorem projected :
    let s := issue atLsn (frozen atLsn keyed)
    let prefixItems := NativeHistory.Interpretation.items.take 13
    Record.Valid NativeHistory.Interpretation.producer (Retained.project [])
      NativeHistory.Interpretation.items ∧
    s.records.mapM id = some s.frames ∧
    (recover atLsn keyed).map View.rows =
      some (directory (Retained.project (prefixItems.map Record.Item.events).flatten)) ∧
    (recover atLsn keyed).map (fun v =>
      let writes := v.material.filterMap fun entry => entry.2.map NativeHistory.Interpretation.item
      (Record.writesAt (req 2).slot writes, Record.writesAt (req 12).slot writes)) =
        some ([effect 10, effect 20], [effect 11]) := by
  refine ⟨NativeHistory.Interpretation.valid, ?_, ?_, ?_⟩
  · change (RetirementA.suffix atLsn).mapM id = _
    rw [RetirementA.suffix_eq] <;> rfl
  · rw [recovered atLsn keyed valid_example] <;> rfl
  · rw [recovered atLsn keyed valid_example] <;> rfl

theorem retries :
    let read := fun q available caughtUp =>
      (recover atLsn keyed).map fun v => v.rows.observe q 3600 available caughtUp
    read (.retry (req 2)) true true = some (.original 42 (.applied 42)) ∧
    read (.retry (req 12)) true true = some (.original 52 (.applied 52)) ∧
    read (.retry { req 2 with canonical := [9] }) true true = some .conflict ∧
    read (.retry (req 2)) false true = some .unavailable ∧
    read (.retry (req 12)) true false = some .behind ∧
    (recover atLsn keyed).map (fun v =>
      (v.rows.step (.restore 43 53)).observe (.retry (req 12)) 3600 true true) =
        some (.unverifiable 52) := by
  dsimp only
  rw [recovered atLsn keyed valid_example]
  exact ⟨rfl,rfl,rfl,rfl,rfl,rfl⟩

theorem debt_controls :
    let debt : Closure := ⟨2,17,100,150,5,[Vector.replicate 32 7]⟩
    let s := issue atLsn { frozen atLsn keyed with owed := [debt] }
    let read := fun (mark : Option Nat) (member version : Nat) =>
      (resume keyed ⟨fun _ => mark, [⟨member,version,[(2,17)]⟩]⟩ s).map View.owed
    read none 1 52 = some [debt] ∧ read (some 51) 1 52 = some [debt] ∧
    read (some 53) 2 52 = some [debt] ∧ read (some 54) 1 54 = some [debt] ∧
    read (some 53) 1 53 = some [] := by
  dsimp only
  simp only [resumed atLsn keyed valid_example, Option.map_some]
  exact ⟨rfl,rfl,rfl,rfl,rfl⟩

end Example

end

#print axioms recovered
#print axioms bound_restart
#print axioms reissued
#print axioms observations
#print axioms changed_obligations
#print axioms local_resolution
#print axioms points
#print axioms joint
#print axioms projected

end RTDB.System.Multi.Restart
