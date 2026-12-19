import RTDB.System.Multi.AuthenticatedHistory

set_option autoImplicit false

namespace RTDB.System.Multi.NativeHistory

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Plain

noncomputable section

/-! A reseal with a nonempty boundary. HistoryA remains the lower-level
checkpoint and trim control. Here every entry consumes a physical slot. -/

inductive Table where
  | batches | receipts | deadlines | material | changes | places
  deriving DecidableEq

inductive Kind where
  | imported | authorization | sibling
  | boundary (endLsn throughTx : Nat)
  | publish (table : Table) (throughTx : Nat)
  | sketchesDropped
  | rootPublish (through frontier : Nat)
  | terminal | claim | mark
  deriving DecidableEq

structure Frame where
  segment : Nat
  lsn : Nat
  version : Nat
  kind : Kind
  priorRow : Nat
  priorTime : Nat
  globalThrough : Nat
  time : Nat
  packetEnd : Nat
  deriving DecidableEq

/-- Two puts share a table and a place. A local deadline is a folded row
even without an expiry. Both keyed decisions write receipts and batch times. -/
inductive Change where
  | putAuthorization | putRecovery | armRecovery | receipt | batch
  deriving DecidableEq

def predecessorChanges : Kind → List Change
  | .authorization => [.putAuthorization, .putRecovery, .armRecovery, .receipt, .batch]
  | .sibling => [.receipt, .batch]
  | .terminal | .claim | .mark | .imported | .boundary .. | .publish ..
  | .sketchesDropped | .rootPublish .. => []

def Change.tables : Change → List Table
  | .putAuthorization | .putRecovery => [.material, .places, .changes]
  | .armRecovery => [.deadlines]
  | .receipt => [.receipts]
  | .batch => [.batches]

/-- flush_cut emits the stream-local batch file first, then the nonempty
unflushed tables in TableRef order (rtdb before sys). -/
def files (frozen : List Change) : List Table :=
  let dirty := frozen.flatMap Change.tables
  [Table.batches, .receipts, .deadlines, .material, .changes, .places].filter dirty.contains

private structure Writer where
  stream : StreamBasis
  tip : Nat
  lastRow : Nat
  time : Nat
  entries : List Frame

private def record (seg last : Nat) (w : Writer) (kind : Kind) : Writer :=
  let p := w.tip + 1
  let v := p + w.stream.offset
  let stamp := match kind with
    | .authorization => some 100
    | .sibling => some (w.time + 20)
    | .terminal => some 200
    | .claim => some 260
    | .mark => some 300
    | .imported | .boundary .. | .publish .. | .sketchesDropped | .rootPublish .. => none
  let t := stamp.getD w.time
  let f : Frame := ⟨seg, p, v, kind, w.lastRow, w.time, v - 1, t, last⟩
  ⟨w.stream, p, if stamp.isSome then v else w.lastRow, t, w.entries ++ [f]⟩

private def group (w : Writer) (seg : Nat) (entries : List Kind) : Writer :=
  entries.foldl (record seg (w.tip + entries.length)) w

private def imported (stream : StreamBasis) : Writer :=
  let cold : Writer := ⟨stream, 0, stream.offset, 0, []⟩
  group cold 1 [.imported]

private def predecessor (stream : StreamBasis) : Writer :=
  group (imported stream) 1 [.authorization, .sibling]

private def frozen (w : Writer) := w.entries.flatMap fun f => predecessorChanges f.kind

/-- The nonempty boundary path. The file frontier stays on the last row,
and root coverage stays on the fenced tip even as appends advance the writer. -/
private def boundary (w : Writer) (seg : Nat) :=
  group w seg [.boundary w.tip w.lastRow]

private def publishCut (w current : Writer) (seg : Nat) (rows : List Change)
    (dropSketches : Bool) : Writer :=
  let tables := group current seg ((files rows).map fun t => .publish t w.lastRow)
  let clean := if dropSketches then group tables seg [.sketchesDropped] else tables
  group clean seg [.rootPublish w.tip (w.tip + w.stream.offset)]

private def complete (w : Writer) (dropSketches : Bool) : Writer :=
  publishCut w (boundary w 2) 2 (frozen w) dropSketches

def produce (image : HistoryA.ImageBinding) (birth : Option HistoryA.Birth)
    (base : Nat) (dropSketches : Bool) : Option (List Frame) := do
  let stream ← birth.bind (HistoryA.importBasis HistoryA.source image 1 0 40 0)
  let w := predecessor stream
  guard (base = w.tip + 1)
  let resumed := group (complete w dropSketches) 2 [.terminal, .sibling]
  return (group (group resumed 2 [.claim]) 2 [.mark]).entries

def frames : List Frame :=
  (produce HistoryA.source (HistoryA.birthAt (HistoryA.digest 1)) 4 false).get (by exact rfl)

def atLsn (p : Nat) : Option Frame :=
  if p = 0 then none else frames[p - 1]?

/-- Once all the frozen tables have applied, absorb through that transaction
only. Replaying a cut with a missing table may not discard even one row. -/
private def absorb (cut current : Writer) : Option (List Change) := do
  let tail := current.entries.drop cut.tip
  let expected := (files (frozen cut)).map fun t => Kind.publish t cut.lastRow
  let actual := tail.filterMap fun f => match f.kind with
    | .publish .. => some f.kind
    | _ => none
  guard (actual = expected)
  return tail.flatMap fun f => predecessorChanges f.kind

private def authorized (stream : StreamBasis) :=
  group (imported stream) 1 [.authorization]

private def interrupted (w : Writer) :=
  let later := group (boundary w 2) 2 [.sibling]
  publishCut w later 2 (frozen w) false

private def afterTakeover (stream : StreamBasis) : Option (List Frame) := do
  let first := authorized stream
  let lost := interrupted first
  let remaining ← absorb first lost
  let promoted := publishCut lost (boundary lost 3) 3 remaining false
  let terminal := group promoted 3 [.terminal]
  let reopened := group terminal 3 [.sibling]
  return (group (group reopened 3 [.claim]) 3 [.mark]).entries

def alternate : List Frame :=
  let birth := HistoryA.birthAt (HistoryA.digest 1)
  let stream := birth.bind (HistoryA.importBasis HistoryA.source HistoryA.source 1 0 40 0)
  (stream.bind afterTakeover).get (by exact rfl)

def alternateAt (p : Nat) : Option Frame :=
  if p = 0 then none else alternate[p - 1]?

theorem takeover_files :
    let first := authorized HistoryA.basis
    let lost := interrupted first
    absorb first { lost with entries := lost.entries.take 9 } = none ∧
    absorb first lost = some [.receipt, .batch] ∧
    (absorb first lost).map files = some [.batches, .receipts] ∧
    alternateAt 11 = some ⟨2,11,51,.rootPublish 2 42,44,120,50,120,11⟩ ∧
    alternateAt 12 = some ⟨3,12,52,.boundary 11 44,44,120,51,120,12⟩ ∧
    alternateAt 15 = some ⟨3,15,55,.rootPublish 11 51,44,120,54,120,15⟩ :=
  ⟨rfl,rfl,rfl,rfl,rfl,rfl⟩

theorem recording : frames.map Frame.version =
    [41,42,43,44,45,46,47,48,49,50,51,52,53,54,55] := rfl

theorem publication : atLsn 11 =
    some ⟨2,11,51,.rootPublish 3 43,43,120,50,120,11⟩ := rfl

def matchesDecision (p priorRow priorTime globalThrough : Nat) : Prop :=
  (atLsn p).map (fun f => (f.priorRow, f.priorTime, f.globalThrough)) =
    some (priorRow, priorTime, globalThrough)

theorem distinct_predecessors :
    matchesDecision 2 40 0 41 ∧ matchesDecision 12 43 120 51 ∧
    ¬ matchesDecision 2 41 0 41 ∧ ¬ matchesDecision 12 51 120 51 ∧
    ¬ matchesDecision 12 43 120 43 := by
  refine ⟨rfl, rfl, ?_, ?_, ?_⟩
  · intro h
    change some (40,0,41) = some (41,0,41) at h
    cases h
  · intro h
    change some (43,120,51) = some (51,120,51) at h
    cases h
  · intro h
    change some (43,120,51) = some (43,120,43) at h
    cases h

theorem frozen_image :
    let rows := frozen (predecessor HistoryA.basis)
    rows = [.putAuthorization, .putRecovery, .armRecovery, .receipt, .batch, .receipt, .batch] ∧
    files rows = [.batches, .receipts, .deadlines, .material, .changes, .places] ∧
    atLsn 4 = some ⟨2,4,44,.boundary 3 43,43,120,43,120,4⟩ ∧
    atLsn 12 = some ⟨2,12,52,.terminal,43,120,51,200,13⟩ ∧
    HistoryA.basis.position 43 = some 3 ∧ HistoryA.basis.version 11 = some 51 :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem altered_start :
    let birth := HistoryA.birthAt (HistoryA.digest 1)
    produce HistoryA.source birth 4 false = some frames ∧
    produce HistoryA.source birth 5 false = none ∧
    produce HistoryA.source (some (.created 1)) 4 false = none ∧
    produce { HistoryA.source with version := 41 } birth 4 false = none ∧
    produce { HistoryA.source with recorded := 1 } birth 4 false = none ∧
    produce { HistoryA.source with base := HistoryA.digest 22 } birth 4 false = none ∧
    (produce HistoryA.source birth 4 true).map (fun xs => (xs.map Frame.kind)[11]?) =
      some (some (.rootPublish 3 43)) :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Compare the projected control trace independently of the covered frontier. -/
def controls (rows : List Change) (endLsn throughTx frontier : Nat)
    (sketches : Bool) : List Kind :=
  [.boundary endLsn throughTx] ++ ((files rows).map fun t => .publish t throughTx) ++
    (if sketches then [.sketchesDropped] else []) ++ [.rootPublish endLsn frontier]

def admits (candidate : List Kind) (sketches : Bool) : Prop :=
  candidate = controls (frozen (predecessor HistoryA.basis)) 3 43 43 sketches

theorem required_controls :
    admits (((frames.drop 3).take 8).map Frame.kind) false ∧
    (∀ candidate : List Kind, candidate.length < 8 → ¬ admits candidate false) ∧
    (∀ candidate : List Kind, candidate.length < 9 → ¬ admits candidate true) ∧
    ¬ admits (controls [.putAuthorization, .receipt, .batch] 3 43 43 false) false ∧
    ¬ admits (controls (frozen (predecessor HistoryA.basis)) 11 43 51 false) false := by
  refine ⟨rfl, ?_, ?_, ?_, ?_⟩
  · intro xs short h
    unfold admits at h
    rw [h] at short
    exact (Nat.lt_irrefl 8) short
  · intro xs short h
    unfold admits at h
    rw [h] at short
    exact (Nat.lt_irrefl 9) short
  · intro h
    unfold admits at h
    have impossible : 7 = 8 := congrArg List.length h
    contradiction
  · intro h
    unfold admits at h
    have impossible : some (Kind.boundary 11 43) = some (.boundary 3 43) :=
      congrArg List.head? h
    cases impossible

/-! The digest constructors separate logical history from the positioned
plaintext Merkle tree. X-1 supplies faithful encoding and openings. -/

inductive Digest (R : Type) where
  | initial
  | chain (previous : Digest R) (record : R)
  | empty
  | leaf (p : Nat) (record : R)
  | node (left right : Digest R)

variable {R : Type}

def seed : Digest R := .initial
def link (previous : Digest R) (r : R) : Digest R := .chain previous r

theorem injective : ChainInjective (link (R := R)) :=
  fun _ _ _ _ h => Digest.chain.inj h

def hash : HashInput R (Digest R) → Digest R
  | .empty => .empty
  | .leaf p r => .leaf p r
  | .node l r => .node l r

theorem free (a b : HashInput R (Digest R)) (h : hash a = hash b) : a = b := by
  cases a <;> cases b <;> simp_all [hash]

/-! Each path carries its actual Steps derivation. Two responding members
form the quorum, the third is not needed. No repair, trim or service premise. -/

set_option maxRecDepth 8192

def oldGen := HistoryA.genesis

def liveGen : Genesis Nat Nat where
  writer := 2
  base := 4
  members := [1,2,3]
  lastAllowed := 15
  maxRecords := 12
  validCutoff := by decide
  nodup := by decide

private theorem majority : Quorum [1,2,3] HistoryA.votes := by
  unfold Quorum
  decide

private theorem voters {P : Nat → Prop} (one : P 1) (two : P 2) :
    ∀ k ∈ [1,2,3], HistoryA.votes k = true → P k := by
  intro k _ h
  unfold HistoryA.votes at h
  rcases of_decide_eq_true h with rfl | rfl
  · exact one
  · exact two

private abbrev State (R : Type) := Sys Nat Nat R Nat

private structure Run (s : State R) where
  now : State R
  steps : Steps link seed s now

private def start (s : State R) : Run s := ⟨s, .refl⟩

variable {s : State R}

private def push (x : Run s) {t : State R} (h : Step link seed x.now t) : Run s :=
  ⟨t, x.steps.tail h⟩

private def write (x : Run s) (seg : Nat) (g : Genesis Nat Nat) (t : Nat) (r : R)
    (gen : x.now.gen seg = some g) (installed : x.now.installed seg = some t)
    (fits : x.now.wlen seg + 1 ≤ g.lastAllowed) : Run s :=
  push x (.write _ seg r g t gen installed fits)

/-- Consecutive admissions, with no quorum fact until the whole packet lands. -/
private def accept (x : Run s) (seg : Nat) (g : Genesis Nat Nat) (p : Nat)
    (gen : x.now.gen seg = some g) (members : g.members = [1,2,3])
    (a : x.now.Present 1 seg) (b : x.now.Present 2 seg)
    (openA : x.now.fenced 1 seg = false) (openB : x.now.fenced 2 seg = false)
    (first : p = x.now.acc 1 seg + 1) (second : p = x.now.acc 2 seg + 1)
    (bound : p ≤ x.now.wlen seg) : Run s :=
  let y := push x (.accept _ 1 seg g.writer p (x.now.log seg p) g gen
    (by rw [members]; decide) rfl a openA first bound rfl)
  push y (.accept _ 2 seg g.writer p (x.now.log seg p) g gen
    (by rw [members]; decide) rfl b openB second bound rfl)

private def commit (x : Run s) (seg : Nat) (g : Genesis Nat Nat) (t p : Nat)
    (gen : x.now.gen seg = some g) (members : g.members = [1,2,3])
    (installed : x.now.installed seg = some t) (lo : g.base ≤ p) (mono : x.now.wcommit seg ≤ p)
    (one : p ≤ x.now.aacc 1 seg) (two : p ≤ x.now.aacc 2 seg) : Run s :=
  push x (.commit _ seg p HistoryA.votes g t gen installed (by rw [members]; exact majority)
    (by rw [members]; exact voters (P := fun k => p ≤ x.now.aacc k seg) one two) lo mono)

variable (row : Nat → R)

private def initial : State R := Sys.init (fun _ => row 0) (fun _ _ => row 0)

private def born : Run (initial row) :=
  let k := push (start (initial row)) (.createKey _ 1 1 (some 0) rfl (by
    change 1 ∉ ([] : List Nat)
    decide))
  let g := push k (.genesis _ 1 oldGen (fun _ => row 0) rfl (by decide))
  let a := push g (.createMember _ 1 1 oldGen rfl (by decide) rfl rfl)
  let b := push a (.createMember _ 2 1 oldGen rfl (by decide) rfl rfl)
  let w := push b (.wake _ 1 0 (fun _ => row 0) oldGen rfl rfl rfl rfl rfl
    ⟨⟨1, rfl⟩, fun _ h => (Option.some.inj h).symm⟩)
  let birth := write w 1 oldGen 4 (row 1) rfl rfl (show 1 ≤ 6 by decide)
  let ack := accept birth 1 oldGen 1 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 1)
  commit ack 1 oldGen 4 1 rfl rfl rfl (by decide) (Nat.zero_le _) (Nat.le_refl 1) (Nat.le_refl 1)

private def early : Run (initial row) :=
  let auth := write (born row) 1 oldGen 4 (row 2) rfl rfl (show 2 ≤ 6 by decide)
  let pair := write auth 1 oldGen 4 (row 3) rfl rfl (show 3 ≤ 6 by decide)
  let u := accept pair 1 oldGen 2 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_succ 2)
  let v := accept u 1 oldGen 3 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 3)
  commit v 1 oldGen 4 3 rfl rfl rfl (by decide) (show 1 ≤ 3 by decide) (Nat.le_refl 3) (Nat.le_refl 3)

def installedAt := 25
def «seal» : SealRec Nat := ⟨3, HistoryA.votes, installedAt⟩

private def roll : Run (initial row) :=
  let q := push (early row) (.invoke _ 1 rfl)
  let a := push q (.fence _ 1 1 oldGen rfl (by decide) ⟨rfl,rfl⟩)
  let b := push a (.fence _ 2 1 oldGen rfl (by decide) ⟨rfl,rfl⟩)
  let u := push b (.respond _ 1 1 1 oldGen 16 rfl rfl (by decide) ⟨rfl,rfl⟩)
  let v := push u (.respond _ 1 2 1 oldGen 16 rfl rfl (by decide) ⟨rfl,rfl⟩)
  let k := push v (.createKey _ 2 2 (some 1) rfl (show 2 ∉ [1] by decide))
  let g := push k (.genesis _ 2 liveGen (v.now.log 1) rfl (by decide))
  let m := push g (.createMember _ 1 2 liveGen rfl (by decide) rfl rfl)
  let n := push m (.createMember _ 2 2 liveGen rfl (by decide) rfl rfl)
  let cert : Cert n.now 1 HistoryA.votes 3 :=
    ⟨oldGen, rfl, majority,
      voters (P := fun i => n.now.fenced i 1 = true ∧ n.now.aacc i 1 ≤ 3)
        ⟨rfl, Nat.le_refl 3⟩ ⟨rfl, Nat.le_refl 3⟩,
      1, by decide, rfl, Nat.le_refl 3⟩
  let replicated : Replicated n.now 1 3 := by
    refine ⟨oldGen, HistoryA.votes, 1, rfl, majority, ?_⟩
    apply voters
    · exact ⟨⟨1,3,1,true⟩, rfl, rfl, Nat.le_refl 3⟩
    · exact ⟨⟨1,3,1,true⟩, rfl, rfl, Nat.le_refl 3⟩
  push n (.sealTo _ 1 HistoryA.votes 3 (.hot 2) 0 rfl cert replicated
    ⟨liveGen, rfl, rfl, rfl, rfl⟩ ⟨⟨2,rfl⟩, fun _ h => (Option.some.inj h).symm⟩)

private def tables : Run (initial row) :=
  let cut := write (roll row) 2 liveGen installedAt (row 4) rfl rfl (show 4 ≤ 15 by decide)
  let a := accept cut 2 liveGen 4 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 4)
  let b := commit a 2 liveGen installedAt 4 rfl rfl rfl (by decide) (Nat.zero_le _) (Nat.le_refl 4) (Nat.le_refl 4)
  let c := write b 2 liveGen installedAt (row 5) rfl rfl (show 5 ≤ 15 by decide)
  let d := write c 2 liveGen installedAt (row 6) rfl rfl (show 6 ≤ 15 by decide)
  let e := write d 2 liveGen installedAt (row 7) rfl rfl (show 7 ≤ 15 by decide)
  let f := write e 2 liveGen installedAt (row 8) rfl rfl (show 8 ≤ 15 by decide)
  let g := write f 2 liveGen installedAt (row 9) rfl rfl (show 9 ≤ 15 by decide)
  let h := write g 2 liveGen installedAt (row 10) rfl rfl (show 10 ≤ 15 by decide)
  let i := accept h 2 liveGen 5 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (show 5 ≤ 10 by decide)
  let j := accept i 2 liveGen 6 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (show 6 ≤ 10 by decide)
  let k := accept j 2 liveGen 7 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (show 7 ≤ 10 by decide)
  let l := accept k 2 liveGen 8 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (show 8 ≤ 10 by decide)
  let m := accept l 2 liveGen 9 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_succ 9)
  let n := accept m 2 liveGen 10 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 10)
  commit n 2 liveGen installedAt 10 rfl rfl rfl (by decide) (show 4 ≤ 10 by decide)
    (Nat.le_refl 10) (Nat.le_refl 10)

def ready := (tables row).now

private def publish : Run (ready row) :=
  let w := write (start (ready row)) 2 liveGen installedAt (row 11) rfl rfl (show 11 ≤ 15 by decide)
  let a := accept w 2 liveGen 11 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 11)
  commit a 2 liveGen installedAt 11 rfl rfl rfl (by decide) (Nat.le_succ 10)
    (Nat.le_refl 11) (Nat.le_refl 11)

def published := (publish row).now

/-- The ideal checkpoint needs a total ghost log. Use the same padding
as Sys.init outside its certified prefix, never later writer decisions. -/
def root : Checkpoint (Digest R) R :=
  ⟨3, chainTo link seed row 3, fun p => if p ≤ 3 then row p else row 0, .sealed 1⟩

theorem root_independent (other : Nat → R) (padding : row 0 = other 0)
    (same : Agree row other 3) : root row = root other := by
  have noSuffix : (fun p => if p ≤ 3 then row p else row 0) =
      (fun p => if p ≤ 3 then other p else other 0) := by
    funext p
    by_cases zero : p = 0
    · subst p
      exact padding
    by_cases inside : p ≤ 3
    · rw [ite_eq_left inside, ite_eq_left inside]
      exact same p (by omega) inside
    · rw [ite_eq_right inside, ite_eq_right inside, padding]
  unfold root
  rw [chainTo_congr link seed same, noSuffix]

theorem verified_ready : (root row).Verified link seed (ready row) :=
  ⟨rfl, «seal», rfl, rfl, rfl⟩

theorem verified : (root row).Verified link seed (published row) :=
  ⟨rfl, «seal», rfl, rfl, rfl⟩

/-- Only the keeper guard here. The RTDB gate additionally needs the
promoted register, reader bounds and pack before authorizing this path. -/
private def retire : Run (published row) :=
  let k := push (start (published row))
    (.dropKey _ 1 (root row) «seal» rfl (verified row) (Nat.le_refl 3))
  push k (.drop _ 1 (root row) «seal» rfl
    ⟨rfl, «seal», rfl, rfl, rfl⟩ (Nat.le_refl 3) rfl)

def retired := (retire row).now

private def resume : Run (retired row) :=
  let a := write (start (retired row)) 2 liveGen installedAt (row 12) rfl rfl (show 12 ≤ 15 by decide)
  let b := write a 2 liveGen installedAt (row 13) rfl rfl (show 13 ≤ 15 by decide)
  let c := accept b 2 liveGen 12 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_succ 12)
  let d := accept c 2 liveGen 13 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 13)
  commit d 2 liveGen installedAt 13 rfl rfl rfl (by decide) (show 11 ≤ 13 by decide)
    (Nat.le_refl 13) (Nat.le_refl 13)

def restart := (resume row).now

private def later : Run (restart row) :=
  let a := write (start (restart row)) 2 liveGen installedAt (row 14) rfl rfl (Nat.le_succ 14)
  let b := accept a 2 liveGen 14 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 14)
  let c := commit b 2 liveGen installedAt 14 rfl rfl rfl (by decide) (Nat.le_succ 13)
    (Nat.le_refl 14) (Nat.le_refl 14)
  let d := write c 2 liveGen installedAt (row 15) rfl rfl (Nat.le_refl 15)
  let e := accept d 2 liveGen 15 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 15)
  commit e 2 liveGen installedAt 15 rfl rfl rfl (by decide) (Nat.le_succ 14)
    (Nat.le_refl 15) (Nat.le_refl 15)

def finalState := (later row).now

theorem append_steps : Steps link seed (ready row) (published row) := (publish row).steps
theorem drop_steps : Steps link seed (published row) (retired row) := (retire row).steps
theorem resume_steps : Steps link seed (retired row) (restart row) := (resume row).steps
theorem extension : Steps link seed (restart row) (finalState row) := (later row).steps

theorem ready_reachable : Reachable link seed (ready row) :=
  (tables row).steps.reachable (.init _ _)

theorem reachable : Reachable link seed (restart row) :=
  (resume_steps row).reachable ((drop_steps row).reachable
    ((append_steps row).reachable (ready_reachable row)))

theorem old_gen : (restart row).gen 1 = some oldGen := rfl
theorem old_sealed : (restart row).sealed 1 = some «seal» := rfl
theorem live_gen : (restart row).gen 2 = some liveGen := rfl
theorem live_installed : (restart row).installed 2 = some installedAt := rfl
theorem live_kept : (restart row).lost 2 = none := rfl

private theorem counted {p : Nat} (gen : s.gen 2 = some liveGen)
    (a : p ≤ s.aacc 1 2) (b : p ≤ s.aacc 2 2) : Committed s 2 p :=
  ⟨liveGen, gen, HistoryA.votes, majority, voters (P := fun k => p ≤ s.aacc k 2) a b⟩

theorem ready_committed : Committed (ready row) 2 10 :=
  counted rfl (Nat.le_refl 10) (Nat.le_refl 10)

theorem published_committed : Committed (published row) 2 11 :=
  counted rfl (Nat.le_refl 11) (Nat.le_refl 11)

theorem committed : Committed (restart row) 2 13 :=
  counted rfl (Nat.le_refl 13) (Nat.le_refl 13)

theorem ack3 : Acked (restart row) 1 3 :=
  ⟨15, ⟨1,3,HistoryA.votes,15,.writer⟩,
    List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _
      (List.mem_cons_of_mem _ List.mem_cons_self))), rfl, rfl, rfl, rfl⟩

theorem ack13 : Acked (restart row) 2 13 :=
  ⟨61, ⟨2,13,HistoryA.votes,61,.writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩

theorem dispatch :
    Committed (finalState row) 2 14 ∧ Committed (finalState row) 2 15 ∧
    history (finalState row) 14 = row 14 ∧ history (finalState row) 15 = row 15 :=
  ⟨counted rfl (Nat.le_succ 14) (Nat.le_succ 14),
   counted rfl (Nat.le_refl 15) (Nat.le_refl 15), rfl, rfl⟩

/-! Each original seal carries the commit known when sent. A later
beacon or checkpoint can re-sign an end, but is not the original token. -/

private def packet (prior : Nat) (rs : List R) : BatchSeal (Digest R) :=
  let last := prior + rs.length
  let leaves := (atPositions (prior + 1) rs).map fun e => hash (.leaf e.1 e.2)
  ⟨last, prior, chainTo link seed row prior, chainTo link seed row last, merkle hash leaves, prior⟩

def batch1 := packet row 0 [row 1]
def batch3 := packet row 1 [row 2,row 3]
def batch4 := packet row 3 [row 4]
def batch10 := packet row 4 [row 5,row 6,row 7,row 8,row 9,row 10]
def batch11 := packet row 10 [row 11]
def batch13 := packet row 11 [row 12,row 13]
def batch14 := packet row 13 [row 14]
def batch15 := packet row 14 [row 15]

def oldPackets := [batch3 row, batch1 row]
def livePackets := [batch13 row, batch11 row, batch10 row, batch4 row]
def extendedPackets := batch15 row :: batch14 row :: livePackets row

def signed (writer segment : Nat) (b : BatchSeal (Digest R)) : Prop :=
  b.signedPayload writer segment ∈
    (oldPackets row).map (fun a => a.signedPayload 1 1) ++
    (livePackets row).map (fun a => a.signedPayload 2 2)

theorem oldSigned : signed row 1 1 (batch3 row) := List.mem_cons_self
theorem liveSigned : signed row 2 2 (batch13 row) :=
  List.mem_append.mpr (.inr List.mem_cons_self)

theorem old_run : PacketRun link seed ((restart row).log 1) 0 3 (oldPackets row) :=
  .append (batch3 row) (.append (batch1 row) .start (show 0 < 1 by decide) rfl rfl)
    (show 1 < 3 by decide) rfl rfl

private theorem successor_run (log : Nat → R)
    (same : chainTo link seed log 13 = chainTo link seed row 13) :
    PacketRun link seed log 3 13 (livePackets row) := by
  have agree := agree_of_chainTo injective seed same
  have eq (p : Nat) (hp : p ≤ 13) : chainTo link seed row p = chainTo link seed log p :=
    chainTo_congr link seed (fun i lo hi => (agree i lo (Nat.le_trans hi hp)).symm)
  exact .append (batch13 row)
    (.append (batch11 row)
      (.append (batch10 row)
        (.append (batch4 row) .start (show 3 < 4 by decide) (eq 3 (by decide)) (eq 4 (by decide)))
        (show 4 < 10 by decide) (eq 4 (by decide)) (eq 10 (by decide)))
      (show 10 < 11 by decide) (eq 10 (by decide)) (eq 11 (by decide)))
    (show 11 < 13 by decide) (eq 11 (by decide)) (eq 13 (by decide))

theorem live_run : PacketRun link seed ((restart row).log 2) 3 13 (livePackets row) :=
  successor_run row ((restart row).log 2) rfl

theorem extended_run :
    PacketRun link seed ((finalState row).log 2) 3 15 (extendedPackets row) :=
  .append (batch15 row)
    (.append (batch14 row) (successor_run row ((finalState row).log 2) rfl)
      (show 13 < 14 by decide) rfl rfl)
    (show 14 < 15 by decide) rfl rfl

theorem old_held : PacketRun.Holds (oldPackets row) 2 (batch3 row) :=
  ⟨List.mem_cons_self, show 1 < 2 by decide, show 2 ≤ 3 by decide⟩

theorem live_held : PacketRun.Holds (livePackets row) 12 (batch13 row) :=
  ⟨List.mem_cons_self, show 11 < 12 by decide, show 12 ≤ 13 by decide⟩

def suffix :=
  [row 4,row 5,row 6,row 7,row 8,row 9,row 10,row 11,row 12,row 13]

theorem suffix_chain : (suffix row).foldl link (root row).chain = (batch13 row).chain := rfl

/-- All recorded frames, including every individual publication, at their
actual segment and position. Only writer packet ends become facts. -/
theorem scheduled :
    frames.map (fun f => (finalState row).log f.segment f.lsn) =
      frames.map (fun f => row f.lsn) ∧
    (frames.filter (fun f => f.lsn == f.packetEnd)).map (fun f => (f.segment, f.lsn)) =
      (finalState row).facts.reverse.map (fun f => (f.seg, f.pos)) ∧
    (finalState row).facts.map Fact.pos =
      (extendedPackets row ++ oldPackets row).map BatchSeal.last ∧
    (frames.take 13).map (fun f => HistoryA.basis.version f.lsn) =
      (frames.take 13).map (fun f => some f.version) ∧
    ((frames.take 13).drop 3).map (fun f => (restart row).log 2 f.lsn) = suffix row :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

def extendedSigned (writer segment : Nat) (b : BatchSeal (Digest R)) : Prop :=
  b.signedPayload writer segment ∈
    (extendedPackets row).map (fun a => a.signedPayload 2 2) ++
    (oldPackets row).map (fun a => a.signedPayload 1 1)

theorem claimSigned : extendedSigned row 2 2 (batch14 row) :=
  List.mem_cons_of_mem _ List.mem_cons_self

theorem markSigned : extendedSigned row 2 2 (batch15 row) := List.mem_cons_self

namespace Alt

def middleGen : Genesis Nat Nat where
  writer := 2
  base := 3
  members := [1,2,3]
  lastAllowed := 14
  maxRecords := 12
  validCutoff := by decide
  nodup := by decide

def liveGen : Genesis Nat Nat where
  writer := 3
  base := 12
  members := [1,2,3]
  lastAllowed := 23
  maxRecords := 12
  validCutoff := by decide
  nodup := by decide

def installedAt := 63
def firstSeal : SealRec Nat := ⟨2, HistoryA.votes, 22⟩
def middleSeal : SealRec Nat := ⟨11, HistoryA.votes, installedAt⟩
def coldSeal : SealRec Nat := ⟨15, HistoryA.votes, 88⟩

private def checkpoint (seg p : Nat) : Checkpoint (Digest R) R :=
  ⟨p, chainTo link seed row p, fun i => if i ≤ p then row i else row 0, .sealed seg⟩

def firstRoot := checkpoint row 1 2
def root := checkpoint row 2 11
def coldRoot := checkpoint row 3 15

private def firstRoll : Run (initial row) :=
  let w := write (born row) 1 oldGen 4 (row 2) rfl rfl (show 2 ≤ 6 by decide)
  let a := accept w 1 oldGen 2 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 2)
  let c := commit a 1 oldGen 4 2 rfl rfl rfl (by decide) (Nat.le_succ 1) (Nat.le_refl 2) (Nat.le_refl 2)
  let q := push c (.invoke _ 1 rfl)
  let x := push q (.fence _ 1 1 oldGen rfl (by decide) ⟨rfl,rfl⟩)
  let y := push x (.fence _ 2 1 oldGen rfl (by decide) ⟨rfl,rfl⟩)
  let u := push y (.respond _ 1 1 1 oldGen 13 rfl rfl (by decide) ⟨rfl,rfl⟩)
  let v := push u (.respond _ 1 2 1 oldGen 13 rfl rfl (by decide) ⟨rfl,rfl⟩)
  let k := push v (.createKey _ 2 2 (some 1) rfl (show 2 ∉ [1] by decide))
  let g := push k (.genesis _ 2 middleGen (v.now.log 1) rfl (by decide))
  let m := push g (.createMember _ 1 2 middleGen rfl (by decide) rfl rfl)
  let n := push m (.createMember _ 2 2 middleGen rfl (by decide) rfl rfl)
  let cert : Cert n.now 1 HistoryA.votes 2 :=
    ⟨oldGen, rfl, majority,
      voters (P := fun i => n.now.fenced i 1 = true ∧ n.now.aacc i 1 ≤ 2)
        ⟨rfl, Nat.le_refl 2⟩ ⟨rfl, Nat.le_refl 2⟩,
      1, by decide, rfl, Nat.le_refl 2⟩
  let copies : Replicated n.now 1 2 := by
    refine ⟨oldGen, HistoryA.votes, 1, rfl, majority, ?_⟩
    apply voters
    · exact ⟨⟨1,2,1,true⟩, rfl, rfl, Nat.le_refl 2⟩
    · exact ⟨⟨1,2,1,true⟩, rfl, rfl, Nat.le_refl 2⟩
  push n (.sealTo _ 1 HistoryA.votes 2 (.hot 2) 0 rfl cert copies
    ⟨middleGen, rfl, rfl, rfl, rfl⟩ ⟨⟨2,rfl⟩, fun _ h => (Option.some.inj h).symm⟩)

private def upload : Run (initial row) :=
  let cut := write (firstRoll row) 2 middleGen 22 (row 3) rfl rfl (show 3 ≤ 14 by decide)
  let a := accept cut 2 middleGen 3 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 3)
  let b := commit a 2 middleGen 22 3 rfl rfl rfl (by decide) (Nat.zero_le _) (Nat.le_refl 3) (Nat.le_refl 3)
  let side := write b 2 middleGen 22 (row 4) rfl rfl (show 4 ≤ 14 by decide)
  let ack := accept side 2 middleGen 4 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 4)
  let done := commit ack 2 middleGen 22 4 rfl rfl rfl (by decide) (Nat.le_succ 3) (Nat.le_refl 4) (Nat.le_refl 4)
  let c := write done 2 middleGen 22 (row 5) rfl rfl (show 5 ≤ 14 by decide)
  let d := write c 2 middleGen 22 (row 6) rfl rfl (show 6 ≤ 14 by decide)
  let e := write d 2 middleGen 22 (row 7) rfl rfl (show 7 ≤ 14 by decide)
  let f := write e 2 middleGen 22 (row 8) rfl rfl (show 8 ≤ 14 by decide)
  let g := write f 2 middleGen 22 (row 9) rfl rfl (show 9 ≤ 14 by decide)
  let h := write g 2 middleGen 22 (row 10) rfl rfl (show 10 ≤ 14 by decide)
  let i := accept h 2 middleGen 5 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (show 5 ≤ 10 by decide)
  let j := accept i 2 middleGen 6 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (show 6 ≤ 10 by decide)
  let k := accept j 2 middleGen 7 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (show 7 ≤ 10 by decide)
  let l := accept k 2 middleGen 8 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (show 8 ≤ 10 by decide)
  let m := accept l 2 middleGen 9 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_succ 9)
  let n := accept m 2 middleGen 10 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 10)
  commit n 2 middleGen 22 10 rfl rfl rfl (by decide) (show 4 ≤ 10 by decide)
    (Nat.le_refl 10) (Nat.le_refl 10)

def ready := (upload row).now

private def interrupt : Run (ready row) :=
  let w := write (start (ready row)) 2 middleGen 22 (row 11) rfl rfl (show 11 ≤ 14 by decide)
  let a := accept w 2 middleGen 11 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 11)
  commit a 2 middleGen 22 11 rfl rfl rfl (by decide) (Nat.le_succ 10) (Nat.le_refl 11) (Nat.le_refl 11)

def published := (interrupt row).now

/-- Crash after the writer fact, before its return to the RTDB actor.
The successor recovers 11 independently from the fenced keepers. -/
private def recover : Run (published row) :=
  let q := push (start (published row)) (.invoke _ 2 rfl)
  let a := push q (.fence _ 1 2 middleGen rfl (by decide) ⟨rfl,rfl⟩)
  let b := push a (.fence _ 2 2 middleGen rfl (by decide) ⟨rfl,rfl⟩)
  let u := push b (.respond _ 2 1 2 middleGen 54 rfl rfl (by decide) ⟨rfl,rfl⟩)
  let v := push u (.respond _ 2 2 2 middleGen 54 rfl rfl (by decide) ⟨rfl,rfl⟩)
  let k := push v (.createKey _ 3 3 (some 2) rfl (show 3 ∉ [2,1] by decide))
  let g := push k (.genesis _ 3 liveGen (v.now.log 2) rfl (by decide))
  let m := push g (.createMember _ 1 3 liveGen rfl (by decide) rfl rfl)
  let n := push m (.createMember _ 2 3 liveGen rfl (by decide) rfl rfl)
  let cert : Cert n.now 2 HistoryA.votes 11 :=
    ⟨middleGen, rfl, majority,
      voters (P := fun i => n.now.fenced i 2 = true ∧ n.now.aacc i 2 ≤ 11)
        ⟨rfl, Nat.le_refl 11⟩ ⟨rfl, Nat.le_refl 11⟩,
      1, by decide, rfl, Nat.le_refl 11⟩
  let copies : Replicated n.now 2 11 := by
    refine ⟨middleGen, HistoryA.votes, 2, rfl, majority, ?_⟩
    apply voters
    · exact ⟨⟨2,11,10,true⟩, rfl, rfl, Nat.le_refl 11⟩
    · exact ⟨⟨2,11,10,true⟩, rfl, rfl, Nat.le_refl 11⟩
  push n (.sealTo _ 2 HistoryA.votes 11 (.hot 3) 0 rfl cert copies
    ⟨liveGen, rfl, rfl, rfl, rfl⟩ ⟨⟨3,rfl⟩, fun _ h => (Option.some.inj h).symm⟩)

def takeover := (recover row).now

private def replaceFiles : Run (takeover row) :=
  let x := write (start (takeover row)) 3 liveGen 63 (row 12) rfl rfl (show 12 ≤ 23 by decide)
  let y := accept x 3 liveGen 12 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 12)
  let z := commit y 3 liveGen 63 12 rfl rfl rfl (by decide) (Nat.zero_le _) (Nat.le_refl 12) (Nat.le_refl 12)
  let a := write z 3 liveGen 63 (row 13) rfl rfl (show 13 ≤ 23 by decide)
  let b := write a 3 liveGen 63 (row 14) rfl rfl (show 14 ≤ 23 by decide)
  let c := accept b 3 liveGen 13 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_succ 13)
  let d := accept c 3 liveGen 14 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 14)
  commit d 3 liveGen 63 14 rfl rfl rfl (by decide) (show 12 ≤ 14 by decide) (Nat.le_refl 14) (Nat.le_refl 14)

def prepared := (replaceFiles row).now

private def promote : Run (prepared row) :=
  let w := write (start (prepared row)) 3 liveGen 63 (row 15) rfl rfl (show 15 ≤ 23 by decide)
  let a := accept w 3 liveGen 15 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 15)
  commit a 3 liveGen 63 15 rfl rfl rfl (by decide) (Nat.le_succ 14) (Nat.le_refl 15) (Nat.le_refl 15)

def applied := (promote row).now

theorem verified_ready : (firstRoot row).Verified link seed (ready row) :=
  ⟨rfl, firstSeal, rfl, rfl, rfl⟩

theorem verified_published : (firstRoot row).Verified link seed (published row) :=
  ⟨rfl, firstSeal, rfl, rfl, rfl⟩

theorem verified_prepared : (root row).Verified link seed (prepared row) :=
  ⟨rfl, middleSeal, rfl, rfl, rfl⟩

theorem verified_applied : (root row).Verified link seed (applied row) :=
  ⟨rfl, middleSeal, rfl, rfl, rfl⟩

/-- The extra RTDB registration, evidence and retention gates are external
to Step.drop. This branch takes them only after the second publication. -/
private def release : Run (applied row) :=
  let a := push (start (applied row))
    (.dropKey _ 1 (root row) firstSeal rfl (verified_applied row) (show 2 ≤ 11 by decide))
  let b := push a (.drop _ 1 (root row) firstSeal rfl
    ⟨rfl,middleSeal,rfl,rfl,rfl⟩ (show 2 ≤ 11 by decide) rfl)
  let c := push b (.dropKey _ 2 (root row) middleSeal rfl ⟨rfl,middleSeal,rfl,rfl,rfl⟩ (Nat.le_refl 11))
  push c (.drop _ 2 (root row) middleSeal rfl ⟨rfl,middleSeal,rfl,rfl,rfl⟩ (Nat.le_refl 11) rfl)

def retired := (release row).now

private def park : Run (retired row) :=
  let q := push (start (retired row)) (.invoke _ 3 rfl)
  let a := push q (.fence _ 1 3 liveGen rfl (by decide) ⟨rfl,rfl⟩)
  let b := push a (.fence _ 2 3 liveGen rfl (by decide) ⟨rfl,rfl⟩)
  let u := push b (.respond _ 3 1 3 liveGen 83 rfl rfl (by decide) ⟨rfl,rfl⟩)
  let v := push u (.respond _ 3 2 3 liveGen 83 rfl rfl (by decide) ⟨rfl,rfl⟩)
  let cert : Cert v.now 3 HistoryA.votes 15 :=
    ⟨liveGen, rfl, majority,
      voters (P := fun i => v.now.fenced i 3 = true ∧ v.now.aacc i 3 ≤ 15)
        ⟨rfl, Nat.le_refl 15⟩ ⟨rfl, Nat.le_refl 15⟩,
      1, by decide, rfl, Nat.le_refl 15⟩
  let copies : Replicated v.now 3 15 := by
    refine ⟨liveGen, HistoryA.votes, 3, rfl, majority, ?_⟩
    apply voters
    · exact ⟨⟨3,15,14,true⟩, rfl, rfl, Nat.le_refl 15⟩
    · exact ⟨⟨3,15,14,true⟩, rfl, rfl, Nat.le_refl 15⟩
  push v (.sealTo _ 3 HistoryA.votes 15 (.cold (coldRoot row).root) 0 rfl cert copies rfl trivial)

def cold := (park row).now

theorem verified_cold : (coldRoot row).Verified link seed (cold row) :=
  ⟨rfl, coldSeal, rfl, rfl, rfl⟩

/-- Two distinct claims. Both packets arrive while the writer still
advertises 15. Only the oldest completion can advance the prefix. -/
private def overlap : Run (retired row) :=
  let a := write (start (retired row)) 3 liveGen 63 (row 16) rfl rfl (show 16 ≤ 23 by decide)
  let b := write a 3 liveGen 63 (row 17) rfl rfl (show 17 ≤ 23 by decide)
  let c := accept b 3 liveGen 16 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_succ 16)
  accept c 3 liveGen 17 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 17)

def pending := (overlap row).now

private def observe : Run (pending row) :=
  let a := commit (start (pending row)) 3 liveGen 63 16 rfl rfl rfl (by decide)
    (Nat.le_succ 15) (Nat.le_succ 16) (Nat.le_succ 16)
  commit a 3 liveGen 63 17 rfl rfl rfl (by decide)
    (Nat.le_succ 16) (Nat.le_refl 17) (Nat.le_refl 17)

def restart := (observe row).now

private def later : Run (restart row) :=
  let a := write (start (restart row)) 3 liveGen 63 (row 18) rfl rfl (show 18 ≤ 23 by decide)
  let b := accept a 3 liveGen 18 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 18)
  let c := commit b 3 liveGen 63 18 rfl rfl rfl (by decide) (Nat.le_succ 17)
    (Nat.le_refl 18) (Nat.le_refl 18)
  let d := write c 3 liveGen 63 (row 19) rfl rfl (show 19 ≤ 23 by decide)
  let e := accept d 3 liveGen 19 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 19)
  commit e 3 liveGen 63 19 rfl rfl rfl (by decide) (Nat.le_succ 18)
    (Nat.le_refl 19) (Nat.le_refl 19)

def finalState := (later row).now

theorem ready_reachable : Reachable link seed (ready row) :=
  (upload row).steps.reachable (.init _ _)

theorem append_steps : Steps link seed (ready row) (published row) := (interrupt row).steps
theorem takeover_steps : Steps link seed (published row) (takeover row) := (recover row).steps
theorem prepare_steps : Steps link seed (takeover row) (prepared row) := (replaceFiles row).steps
theorem apply_steps : Steps link seed (prepared row) (applied row) := (promote row).steps
theorem drop_steps : Steps link seed (applied row) (retired row) := (release row).steps
theorem cold_steps : Steps link seed (retired row) (cold row) := (park row).steps
theorem resume_steps : Steps link seed (retired row) (restart row) :=
  (overlap row).steps.trans (observe row).steps
theorem extension : Steps link seed (restart row) (finalState row) := (later row).steps

theorem applied_reachable : Reachable link seed (applied row) :=
  (apply_steps row).reachable ((prepare_steps row).reachable ((takeover_steps row).reachable
    ((append_steps row).reachable (ready_reachable row))))

theorem cold_reachable : Reachable link seed (cold row) :=
  (cold_steps row).reachable ((drop_steps row).reachable (applied_reachable row))

theorem reachable : Reachable link seed (restart row) :=
  (resume_steps row).reachable ((drop_steps row).reachable (applied_reachable row))

private theorem counted {p : Nat} (gen : s.gen 3 = some liveGen)
    (a : p ≤ s.aacc 1 3) (b : p ≤ s.aacc 2 3) : Committed s 3 p :=
  ⟨liveGen, gen, HistoryA.votes, majority, voters (P := fun k => p ≤ s.aacc k 3) a b⟩

theorem published_committed : Committed (published row) 2 11 :=
  ⟨middleGen, rfl, HistoryA.votes, majority,
    voters (P := fun k => 11 ≤ (published row).aacc k 2) (Nat.le_refl 11) (Nat.le_refl 11)⟩

theorem applied_committed : Committed (applied row) 3 15 :=
  counted rfl (Nat.le_refl 15) (Nat.le_refl 15)

theorem committed : Committed (restart row) 3 17 :=
  counted rfl (Nat.le_refl 17) (Nat.le_refl 17)

theorem dispatch :
    Committed (finalState row) 3 18 ∧ Committed (finalState row) 3 19 ∧
    history (finalState row) 18 = row 18 ∧ history (finalState row) 19 = row 19 :=
  ⟨counted rfl (Nat.le_succ 18) (Nat.le_succ 18),
   counted rfl (Nat.le_refl 19) (Nat.le_refl 19), rfl, rfl⟩

def batch1 := packet row 0 [row 1]
def batch2 := packet row 1 [row 2]
def batch3 := packet row 2 [row 3]
def batch4 := packet row 3 [row 4]
def batch10 := packet row 4 [row 5,row 6,row 7,row 8,row 9,row 10]
def batch11 := packet row 10 [row 11]
def batch12 := packet row 11 [row 12]
def batch14 := packet row 12 [row 13,row 14]
def batch15 := packet row 14 [row 15]
def batch16 := packet row 15 [row 16]
def batch17 := { packet row 16 [row 17] with commit := (pending row).wcommit 3 }
def batch18 := packet row 17 [row 18]
def batch19 := packet row 18 [row 19]

def oldPackets := [batch2 row, batch1 row]
def middlePackets := [batch11 row, batch10 row, batch4 row, batch3 row]
def livePackets := [batch17 row, batch16 row, batch15 row, batch14 row, batch12 row]
def extendedPackets := batch19 row :: batch18 row :: livePackets row

def signed (writer segment : Nat) (b : BatchSeal (Digest R)) : Prop :=
  b.signedPayload writer segment ∈
    (extendedPackets row).map (fun a => a.signedPayload 3 3) ++
    ((middlePackets row).map (fun a => a.signedPayload 2 2) ++
    (oldPackets row).map (fun a => a.signedPayload 1 1))

theorem authSigned : signed row 1 1 (batch2 row) :=
  List.mem_append.mpr (.inr (List.mem_append.mpr (.inr List.mem_cons_self)))

theorem terminalSigned : signed row 3 3 (batch16 row) :=
  List.mem_cons_of_mem _ (List.mem_cons_of_mem _ (List.mem_cons_of_mem _ List.mem_cons_self))

theorem claimSigned : signed row 3 3 (batch18 row) :=
  List.mem_cons_of_mem _ List.mem_cons_self

theorem markSigned : signed row 3 3 (batch19 row) := List.mem_cons_self

theorem old_run : PacketRun link seed ((restart row).log 1) 0 2 (oldPackets row) :=
  .append (batch2 row) (.append (batch1 row) .start (show 0 < 1 by decide) rfl rfl)
    (show 1 < 2 by decide) rfl rfl

theorem middle_run : PacketRun link seed ((restart row).log 2) 2 11 (middlePackets row) :=
  .append (batch11 row)
    (.append (batch10 row)
      (.append (batch4 row)
        (.append (batch3 row) .start (show 2 < 3 by decide) rfl rfl)
        (show 3 < 4 by decide) rfl rfl)
      (show 4 < 10 by decide) rfl rfl)
    (show 10 < 11 by decide) rfl rfl

private theorem toRestart (log : Nat → R)
    (same : chainTo link seed log 17 = chainTo link seed row 17) :
    PacketRun link seed log 11 17 (livePackets row) := by
  have agree := agree_of_chainTo injective seed same
  have eq (p : Nat) (hp : p ≤ 17) : chainTo link seed row p = chainTo link seed log p :=
    chainTo_congr link seed (fun i lo hi => (agree i lo (Nat.le_trans hi hp)).symm)
  exact .append (batch17 row)
    (.append (batch16 row)
      (.append (batch15 row)
        (.append (batch14 row)
          (.append (batch12 row) .start (show 11 < 12 by decide) (eq 11 (by decide)) (eq 12 (by decide)))
          (show 12 < 14 by decide) (eq 12 (by decide)) (eq 14 (by decide)))
        (show 14 < 15 by decide) (eq 14 (by decide)) (eq 15 (by decide)))
      (show 15 < 16 by decide) (eq 15 (by decide)) (eq 16 (by decide)))
    (show 16 < 17 by decide) (eq 16 (by decide)) (eq 17 (by decide))

theorem live_run : PacketRun link seed ((restart row).log 3) 11 17 (livePackets row) :=
  toRestart row _ rfl

theorem extended_run : PacketRun link seed ((finalState row).log 3) 11 19 (extendedPackets row) :=
  .append (batch19 row)
    (.append (batch18 row) (toRestart row ((finalState row).log 3) rfl)
      (show 17 < 18 by decide) rfl rfl)
    (show 18 < 19 by decide) rfl rfl

def suffix := [row 12,row 13,row 14,row 15,row 16,row 17]

theorem suffix_chain : (suffix row).foldl link (root row).chain = (batch17 row).chain := rfl

theorem scheduled :
    alternate.map (fun f => (finalState row).log f.segment f.lsn) =
      alternate.map (fun f => row f.lsn) ∧
    (alternate.filter (fun f => f.lsn == f.packetEnd)).map (fun f => (f.segment, f.lsn)) =
      (finalState row).facts.reverse.map (fun f => (f.seg, f.pos)) ∧
    (finalState row).facts.map Fact.pos =
      (extendedPackets row ++ middlePackets row ++ oldPackets row).map BatchSeal.last ∧
    alternate.map (fun f => HistoryA.basis.version f.lsn) = alternate.map (fun f => some f.version) ∧
    ((alternate.take 17).drop 11).map (fun f => (restart row).log 3 f.lsn) = suffix row :=
  ⟨rfl,rfl,rfl,rfl,rfl⟩

theorem in_flight :
    (pending row).aacc 1 3 = 17 ∧ (pending row).aacc 2 3 = 17 ∧
    (pending row).wcommit 3 = 15 ∧
    (batch17 row).previousLast = 16 ∧ (batch17 row).commit = 15 ∧
    Acked (restart row) 3 16 ∧ Acked (restart row) 3 17 :=
  ⟨rfl,rfl,rfl,rfl,rfl,
    ⟨89, ⟨3,16,HistoryA.votes,89,.writer⟩, List.mem_cons_of_mem _ List.mem_cons_self, rfl,rfl,rfl,rfl⟩,
    ⟨90, ⟨3,17,HistoryA.votes,90,.writer⟩, List.mem_cons_self, rfl,rfl,rfl,rfl⟩⟩

/-- Sufficient dispatch conditions for the two ordinary application
groups here. No expiry, cancellation, reaction, erase, throttle, outstanding
barrier or other seat user. Encoded byte sizes are caller evidence.
An oversized group that needs a split cannot use this single-claim law. -/
def ordinaryPacket (fs : List Frame) (bytes : Nat) : Prop :=
  0 < fs.length ∧ fs.length ≤ 4096 ∧ 0 < bytes ∧ bytes ≤ 4194304 ∧
  ∀ f ∈ fs, f.kind = .terminal ∨ f.kind = .sibling

def mayOverlap (first later : List Frame) (a b depth budget : Nat) : Prop :=
  ordinaryPacket first a ∧ ordinaryPacket later b ∧ 1 < depth ∧ a < budget

theorem split_admission (a b : Nat) (small : 0 < a) (spare : a < 262144)
    (positive : 0 < b) (fits : b ≤ 4194304) :
    let first := (alternate.drop 15).take 1
    let later := (alternate.drop 16).take 1
    mayOverlap first later a b 2 262144 ∧
    ¬ mayOverlap first later a b 1 262144 ∧
    ¬ mayOverlap first later 262144 b 2 262144 ∧
    ¬ mayOverlap ((frames.drop 1).take 2) later a b 2 262144 ∧
    (pending row).wcommit 3 = (batch17 row).commit ∧
    Acked (restart row) 3 16 ∧ Acked (restart row) 3 17 := by
  intro first later
  refine ⟨⟨⟨Nat.lt_succ_self 0, show 1 ≤ 4096 by decide, small, by omega, ?_⟩,
      ⟨Nat.lt_succ_self 0, show 1 ≤ 4096 by decide, positive, fits, ?_⟩, by decide, spare⟩,
    fun h => (Nat.lt_irrefl 1) h.2.2.1, fun h => (Nat.lt_irrefl 262144) h.2.2.2,
    ?_, rfl, (in_flight row).2.2.2.2.2⟩
  · intro f member
    obtain rfl := List.mem_singleton.mp member
    exact Or.inl rfl
  · intro f member
    obtain rfl := List.mem_singleton.mp member
    exact Or.inr rfl
  · intro h
    have bad : Kind.authorization = .terminal ∨ Kind.authorization = .sibling :=
      h.1.2.2.2.2 ⟨1,2,42,.authorization,40,0,41,100,3⟩ List.mem_cons_self
    cases bad <;> contradiction

end Alt

/-! Specialize the transport to the actual frame projection. The producer
uses the original read round and samples. A receipt reader has neither. -/

namespace Interpretation

open Core.Resolve Record.ExampleA

/-- These tickets identify the applications before placement. The two
empty fallback requests follow different applications in both orders. -/
private def decision (f : Frame) : Option (UInt8 × Core.Time × List (Core.Op Nat)) :=
  match f.kind with
  | .authorization => some (2, 90, [effect 10, effect 20])
  | .sibling => if f.priorTime = 100 then some (3, 90, []) else some (13, 190, [])
  | .terminal => some (12, 190, [effect 11])
  | .claim => some (14, 260, [effect 14])
  | .mark => some (15, 300, [effect 15])
  | .imported | .boundary .. | .publish .. | .sketchesDropped | .rootPublish .. => none

private def ordersFor (lookup : Nat → Option Frame) : Record.Producer Nat Nat where
  birth := (HistoryA.basis.offset, 0)
  input v := do
    let p ← HistoryA.basis.position v
    let f ← lookup p
    let (key, sample, ops) ← decision f
    return intake key f.version f.globalThrough f.priorRow
      (Int.ofNat f.priorTime) sample (Int.ofNat f.time) ops

def item (f : Frame) : Record.Item Nat Nat Kind :=
  match decision f with
  | some (key, sample, ops) =>
    .tx (issued key f.version (Int.ofNat f.time) sample) ops
  | none => .control f.version (.material f.kind)

def producer := ordersFor atLsn
def alternateProducer := ordersFor alternateAt
def items := frames.map item
def alternateItems := alternate.map item

theorem valid : Record.Valid producer (Retained.project []) items :=
  ⟨trivial, ⟨rfl,rfl,rfl,rfl⟩, ⟨rfl,rfl,rfl,rfl⟩,
    trivial, trivial, trivial, trivial, trivial, trivial, trivial, trivial,
    ⟨rfl,rfl,rfl,rfl⟩, ⟨rfl,rfl,rfl,rfl⟩, ⟨rfl,rfl,rfl,rfl⟩, ⟨rfl,rfl,rfl,rfl⟩, trivial⟩

/-- A concrete reachable run whose signed records are the frame values.
The complete history is used only to establish origin. The keyed directory
is derived from the transaction projection, including the empty arms. -/
theorem realized :
    Reachable link seed (finalState atLsn) ∧
    (List.range 15).mapM (fun i => (history (finalState atLsn) (i+1)).map item) = some items ∧
    Retained.Serialized producer.orders (Retained.project []) (items.map Record.Item.events).flatten ∧
    Record.writesAt (req 2).slot items = [effect 10, effect 20] ∧
    Record.writesAt (req 12).slot items = [effect 11] ∧
    (root atLsn).root 12 = none ∧ (root atLsn).root 15 = none :=
  ⟨(extension atLsn).reachable (reachable atLsn), rfl, valid.serialized, rfl, rfl, rfl, rfl⟩

theorem alternateValid : Record.Valid alternateProducer (Retained.project []) alternateItems :=
  ⟨trivial, ⟨rfl,rfl,rfl,rfl⟩, trivial, ⟨rfl,rfl,rfl,rfl⟩,
    trivial,trivial,trivial,trivial,trivial,trivial,trivial,
    trivial,trivial,trivial,trivial,
    ⟨rfl,rfl,rfl,rfl⟩, ⟨rfl,rfl,rfl,rfl⟩, ⟨rfl,rfl,rfl,rfl⟩, ⟨rfl,rfl,rfl,rfl⟩, trivial⟩

theorem alternateRealized :
    Reachable link seed (Alt.finalState alternateAt) ∧
    (List.range 19).mapM (fun i => (history (Alt.finalState alternateAt) (i+1)).map item) =
      some alternateItems ∧
    Retained.Serialized alternateProducer.orders (Retained.project [])
      (alternateItems.map Record.Item.events).flatten ∧
    (Alt.root alternateAt).root 16 = none ∧ (Alt.coldRoot alternateAt).root 19 = none :=
  ⟨(Alt.extension alternateAt).reachable (Alt.reachable alternateAt), rfl,
    alternateValid.serialized, rfl, rfl⟩

/-- An accepted decision before the writer assigns a local receipt.
The exact scoped request, original sample, time and effects survive
comparison. This alphabet has no masks, unit edits or retired answers. -/
structure Accepted where
  ticket : UInt8
  time : Core.Time
  sample : Core.Time
  effects : List (Core.Op Nat)

private abbrev Entry := Record.Item Nat Nat Kind

/-- Walk the physical sequence, charging every control one position.
Only material controls of the native alphabet may be interposed.
The list of positions is an output witness for the application order. -/
inductive Layout (offset : Nat) :
    Nat → List Entry → List Accepted → List Nat → Prop where
  | done (n) : Layout offset n [] [] []
  | control {n xs ds ps} (c : Kind) (tail : Layout offset (n+1) xs ds ps) :
      Layout offset n (.control (n+1+offset) (.material c) :: xs) ds ps
  | accept {n xs ds ps} (d : Accepted) (tail : Layout offset (n+1) xs ds ps) :
      Layout offset n (.tx (issued d.ticket (n+1+offset) d.time d.sample) d.effects :: xs)
        (d :: ds) ((n+1) :: ps)

def receiptVersions (xs : List Entry) :=
  xs.filterMap fun r => match r with
    | .tx tx _ => some tx.pos
    | .control .. => none

def selected (slot : Retained.Slot) (ds : List Accepted) :=
  ds.flatMap fun d => if (req d.ticket).slot = slot then d.effects else []

theorem Layout.project {offset n xs ds ps} (h : Layout offset n xs ds ps)
    (slot : Retained.Slot) :
    receiptVersions xs = ps.map (· + offset) ∧
    Record.writesAt slot xs = selected slot ds := by
  induction h with
  | done => exact ⟨rfl,rfl⟩
  | control _ _ ih => exact ih
  | accept d _ ih =>
    constructor
    · exact congrArg (List.cons _) ih.1
    · have tail := ih.2
      unfold Record.writesAt selected at tail ⊢
      by_cases same : (req d.ticket).slot = slot <;>
        simp [Record.operationsAt, issued, same, tail]

def order : List Accepted :=
  [⟨2,100,90,[effect 10,effect 20]⟩, ⟨3,120,90,[]⟩, ⟨12,200,190,[effect 11]⟩,
   ⟨13,220,190,[]⟩, ⟨14,260,260,[effect 14]⟩, ⟨15,300,300,[effect 15]⟩]

theorem originalLayout : Layout 40 0 items order [2,3,12,13,14,15] := by
  unfold order
  refine .control .imported (.accept ⟨2,100,90,[effect 10,effect 20]⟩ (.accept ⟨3,120,90,[]⟩ ?_))
  refine .control (.boundary 3 43) ?_
  refine .control (.publish .batches 43) (.control (.publish .receipts 43) ?_)
  refine .control (.publish .deadlines 43) (.control (.publish .material 43) ?_)
  refine .control (.publish .changes 43) (.control (.publish .places 43) ?_)
  refine .control (.rootPublish 3 43) ?_
  exact .accept ⟨12,200,190,[effect 11]⟩ (.accept ⟨13,220,190,[]⟩
    (.accept ⟨14,260,260,[effect 14]⟩ (.accept ⟨15,300,300,[effect 15]⟩ (.done _))))

theorem alternateLayout : Layout 40 0 alternateItems order [2,4,16,17,18,19] := by
  unfold order
  refine .control .imported (.accept ⟨2,100,90,[effect 10,effect 20]⟩ ?_)
  refine .control (.boundary 2 42) (.accept ⟨3,120,90,[]⟩ ?_)
  refine .control (.publish .batches 42) (.control (.publish .receipts 42) ?_)
  refine .control (.publish .deadlines 42) (.control (.publish .material 42) ?_)
  refine .control (.publish .changes 42) (.control (.publish .places 42) ?_)
  refine .control (.rootPublish 2 42) (.control (.boundary 11 44) ?_)
  refine .control (.publish .batches 44) (.control (.publish .receipts 44) ?_)
  refine .control (.rootPublish 11 51) ?_
  exact .accept ⟨12,200,190,[effect 11]⟩ (.accept ⟨13,220,190,[]⟩
    (.accept ⟨14,260,260,[effect 14]⟩ (.accept ⟨15,300,300,[effect 15]⟩ (.done _))))

/-- Correspondence is conditional on both producer judgements. Neither
the physical through cut nor the answer carried in an applied receipt is
interchangeable. Query errors and availability are outside this projection. -/
theorem compareOrders {left right : Record.Producer Nat Nat} {xs ys ds ps qs a b}
    (lx : Record.Valid left (Retained.project []) xs)
    (ly : Record.Valid right (Retained.project []) ys)
    (x : Layout a 0 xs ds ps) (y : Layout b 0 ys ds qs) (slot : Retained.Slot) :
    Retained.Serialized left.orders (Retained.project []) (xs.map Record.Item.events).flatten ∧
    Retained.Serialized right.orders (Retained.project []) (ys.map Record.Item.events).flatten ∧
    receiptVersions xs = ps.map (· + a) ∧ receiptVersions ys = qs.map (· + b) ∧
    Record.writesAt slot xs = Record.writesAt slot ys :=
  ⟨lx.serialized, ly.serialized, (x.project slot).1, (y.project slot).1,
    (x.project slot).2.trans (y.project slot).2.symm⟩

theorem correspondence (slot : Retained.Slot) :
    receiptVersions items = [42,43,52,53,54,55] ∧
    receiptVersions alternateItems = [42,44,56,57,58,59] ∧
    Record.writesAt slot items = Record.writesAt slot alternateItems :=
  (compareOrders valid alternateValid originalLayout alternateLayout slot).2.2

end Interpretation

end
end RTDB.System.Multi.NativeHistory
