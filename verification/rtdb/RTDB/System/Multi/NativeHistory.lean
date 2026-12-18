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
    · rw [if_pos inside, if_pos inside]
      exact same p (by omega) inside
    · rw [if_neg inside, if_neg inside, padding]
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

/-! Specialize the transport to the actual frame projection. The producer
uses the original read round and samples. A receipt reader has neither. -/

namespace Interpretation

open Core.Resolve Record.ExampleA

private def decision (f : Frame) : Option (Core.Time × List (Core.Op Nat)) :=
  match f.kind with
  | .authorization => some (90, [effect 10, effect 20])
  | .sibling => some (if f.segment = 1 then 90 else 190, [])
  | .terminal => some (190, [effect 11])
  | .claim => some (260, [effect 14])
  | .mark => some (300, [effect 15])
  | .imported | .boundary .. | .publish .. | .sketchesDropped | .rootPublish .. => none

def producer : Record.Producer Nat Nat where
  birth := (HistoryA.basis.offset, 0)
  input v := do
    let p ← HistoryA.basis.position v
    let f ← atLsn p
    let (sample, ops) ← decision f
    return intake (UInt8.ofNat p) f.version f.globalThrough f.priorRow
      (Int.ofNat f.priorTime) sample (Int.ofNat f.time) ops

def item (f : Frame) : Record.Item Nat Nat Kind :=
  match decision f with
  | some (sample, ops) =>
    .tx (issued (UInt8.ofNat f.lsn) f.version (Int.ofNat f.time) sample) ops
  | none => .control f.version (.material f.kind)

def items := frames.map item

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

end Interpretation

end
end RTDB.System.Multi.NativeHistory
