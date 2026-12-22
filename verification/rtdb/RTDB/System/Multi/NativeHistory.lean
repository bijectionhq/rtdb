import RTDB.System.Multi.AuthenticatedHistory
import RTDB.System.Multi.RecoveredImage
import RTDB.Writer.Schedule

set_option autoImplicit false

namespace RTDB.System.Multi.NativeHistory

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Plain
open Schedule (Table Kind Frame Change predecessorChanges files)

noncomputable section

/-! A reseal with a nonempty boundary. HistoryA remains the lower-level
checkpoint and trim control. Here every entry consumes a physical slot.

The native writer has no step of its own. Each chosen history is a run of `Schedule`, the one writer model
(`Writes.Primary`, `Writes.Alternate`), and its frames are what that run recorded (`Schedule.W.frames`, a view of the
writer by `Schedule.recorderView`), placed in the imported stream by the import basis' offset (`Frame.shift`). -/

/-- The changes a history's decisions leave for its next cut to publish. -/
def frozen (fs : List Frame) : List Change := fs.flatMap fun f => predecessorChanges f.kind

/-- Whether a frame is a decision with its own time. -/
def timed : Kind → Bool
  | .authorization | .sibling | .terminal | .claim | .mark => true
  | _ => false

/-- The version of the newest timed decision among `fs`: the row a cut through them freezes. -/
def lastRow (fs : List Frame) : Nat := (((fs.filter fun f => timed f.kind).getLast?).map Frame.version).getD 0

/-- Once all the frozen tables have applied, absorb through that transaction
only. Replaying a cut with a missing table may not discard even one row. -/
def absorbed (cut tail : List Frame) : Option (List Change) := do
  let expected := (files (frozen cut)).map fun t => Kind.publish t (lastRow cut)
  let actual := tail.filterMap fun f => match f.kind with
    | .publish .. => some f.kind
    | _ => none
  guard (actual = expected)
  return tail.flatMap fun f => predecessorChanges f.kind

namespace Writes

/-! ### The primary history -/

namespace Primary

/-- The image the successor writer (Logkeeper writer 2) opens: the import and two decisions through 3, the newest
    timed one the sibling at 3, time 120. -/
def opening : Schedule.Root := ⟨3, 0, ⟨3, 3, 120⟩, 0⟩

/-- The predecessor on segment 1: the import, then the authorization (100) and a sibling (120) in one packet. -/
def oldEvents : List Schedule.Event :=
  [.tx .imported, .packet 2, .tx (.at .authorization 100), .tx (.at .sibling 120)]

def old : Schedule.W := Schedule.exec Schedule.fixed Schedule.init oldEvents

/-- The successor on segment 2: the claim, its boundary cut at 4, the table files of the predecessor's frozen
    changes in one packet (and the dropped-sketch control when sketches are dropped), the root publication covering
    3, its promotion, then the terminal (200) and a sibling (220) in one packet, the claim (260) and the mark (300). -/
def liveEvents (dropSketches : Bool) : List Schedule.Event :=
  ([.claim opening 0, .boundaryCut, .packet 6] : List Schedule.Event) ++
    (files (frozen old.frames)).map Schedule.Event.file ++
    (if dropSketches then [Schedule.Event.dropSketches] else []) ++
    ([.publish false, .promote opening, .packet 2, .tx (.at .terminal 200), .tx (.at .sibling 220),
      .tx (.at .claim 260), .tx (.at .mark 300)] : List Schedule.Event)

def run (dropSketches : Bool) : Schedule.W := Schedule.exec Schedule.fixed old (liveEvents dropSketches)

def live : Schedule.W := run false

end Primary

/-! ### The alternate history -/

namespace Alternate

/-- The image at 2 that the first successor (Logkeeper writer 2) opens; its root publication at 11 names it. -/
def middle : Schedule.Root := ⟨2, 0, ⟨2, 2, 100⟩, 0⟩

/-- The predecessor on segment 1: the import and the authorization (100). -/
def firstEvents : List Schedule.Event := [.tx .imported, .tx (.at .authorization 100)]

def first : Schedule.W := Schedule.exec Schedule.fixed Schedule.init firstEvents

/-- The first successor on segment 2: the claim, its boundary cut at 3, a sibling (120) at 4, the table files of the
    predecessor's frozen changes in one packet, and the root publication at 11 whose reply is lost. -/
def middleEvents : List Schedule.Event :=
  ([.claim middle 0, .boundaryCut, .tx (.at .sibling 120), .packet 6] : List Schedule.Event) ++
    (files (frozen first.frames)).map Schedule.Event.file ++ [Schedule.Event.lost false]

def lost : Schedule.W := Schedule.exec Schedule.fixed first middleEvents

/-- What the takeover still owes the cut: the changes of the decisions after the predecessor, once every frozen
    table has applied (`absorbed`). -/
def remaining : Option (List Change) := absorbed first.frames (lost.frames.drop first.frames.length)

/-- The image at 11 that the takeover (Logkeeper writer 3) opens and replaces at 15: the lost publication's replayed
    image, whose newest timed decision is the sibling at 4. -/
def taken : Schedule.Root := ⟨11, 0, ⟨3, 4, 120⟩, 0⟩

/-- The takeover on segment 3: the claim, its boundary cut at 12, the owed table files in one packet, the
    replacement root publication at 15, its promotion, then the terminal (200), a sibling (220), the claim (260) and
    the mark (300). -/
def liveEvents : List Schedule.Event :=
  ([.claim taken 0, .boundaryCut, .packet 2] : List Schedule.Event) ++
    (files (remaining.getD [])).map Schedule.Event.file ++
    ([.publish false, .promote taken, .tx (.at .terminal 200), .tx (.at .sibling 220), .tx (.at .claim 260),
      .tx (.at .mark 300)] : List Schedule.Event)

def live : Schedule.W := Schedule.exec Schedule.fixed lost liveEvents

end Alternate

end Writes

def produce (attempt : HistoryA.Transfer) (image : HistoryA.ImportedRoot) (birth : Option HistoryA.Birth)
    (base : Nat) (dropSketches : Bool) : Option (List Frame) := do
  let stream ← attempt.opening HistoryA.source image 1 birth
  guard (base = Writes.Primary.old.rs.lsn + 1)
  return (Writes.Primary.run dropSketches).frames.map (Frame.shift stream.offset)

/-- The non-retiring import slot uses the first-winner projection of Register.add.
Only the winner is observed. A missing write changes nothing, and a lost reply
to an applied write is represented by its durable value, independent of delivery. -/
private def importWrite (slot : RecoveredImage.Register (Nat × Nat × HistoryA.ImportedRoot))
    (write : Option (Nat × Nat × HistoryA.ImportedRoot)) :=
  match write with
  | none => slot
  | some value => slot.add value true

theorem settled_transfer {a b : HistoryA.Transfer} {x y r s m n u v f g}
    (first : a.opening x r m u = some f) (second : b.opening y s n v = some g)
    (slot : RecoveredImage.Register (Nat × Nat × HistoryA.ImportedRoot))
    (writes : List (Option (Nat × Nat × HistoryA.ImportedRoot)))
    (start : slot.winner = a.receipt) (finish : (writes.foldl importWrite slot).winner = b.receipt) :
    m = n ∧ r = s ∧ x = y := by
  have won := (HistoryA.transfer_opening first).1.2.1
  have keep : ∀ (xs : List (Option (Nat × Nat × HistoryA.ImportedRoot)))
      (reg : RecoveredImage.Register (Nat × Nat × HistoryA.ImportedRoot)),
      reg.winner = a.receipt → (xs.foldl importWrite reg).winner = a.receipt := by
    intro xs
    induction xs with
    | nil => exact fun _ h => h
    | cons w tail ih =>
      intro reg h
      rw [List.foldl_cons]
      apply ih
      cases w <;> simp [importWrite, RecoveredImage.Register.add, h, won]
  exact HistoryA.competing_imports first second ((keep writes slot start).symm.trans finish)

def frames : List Frame :=
  (produce HistoryA.admittedTransfer HistoryA.installed (HistoryA.birthAt (HistoryA.digest 1)) 4 false).get (by exact rfl)

theorem interrupted_start :
    let a := HistoryA.admittedTransfer
    let replay := fun t => produce t HistoryA.installed (HistoryA.birthAt (HistoryA.digest 1)) 4 false
    replay { a with published := none } = none ∧
    replay { a with hot := some (3, 2, 3) } = none ∧
    replay { a with held := none } = none ∧ replay a = some frames :=
  ⟨rfl, rfl, rfl, rfl⟩

def atLsn (p : Nat) : Option Frame :=
  if p = 0 then none else frames[p - 1]?

def alternate : List Frame :=
  let birth := HistoryA.birthAt (HistoryA.digest 1)
  let stream := HistoryA.admittedTransfer.opening HistoryA.source HistoryA.installed 1 birth
  (stream.bind fun s => Writes.Alternate.remaining.map fun _ =>
    Writes.Alternate.live.frames.map (Frame.shift s.offset)).get (by exact rfl)

def alternateAt (p : Nat) : Option Frame :=
  if p = 0 then none else alternate[p - 1]?

theorem takeover_files :
    let first := Writes.Alternate.first.frames
    let lost := Writes.Alternate.lost.frames
    absorbed first ((lost.take 9).drop 2) = none ∧
    absorbed first (lost.drop 2) = some [.receipt, .batch] ∧
    (absorbed first (lost.drop 2)).map files = some [.batches, .receipts] ∧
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
    let rows := frozen (frames.take 3)
    rows = [.putAuthorization, .putRecovery, .armRecovery, .receipt, .batch, .receipt, .batch] ∧
    files rows = [.batches, .receipts, .deadlines, .material, .changes, .places] ∧
    atLsn 4 = some ⟨2,4,44,.boundary 3 43,43,120,43,120,4⟩ ∧
    atLsn 12 = some ⟨2,12,52,.terminal,43,120,51,200,13⟩ ∧
    HistoryA.basis.position 43 = some 3 ∧ HistoryA.basis.version 11 = some 51 :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem altered_start :
    let birth := HistoryA.birthAt (HistoryA.digest 1)
    produce HistoryA.admittedTransfer HistoryA.installed birth 4 false = some frames ∧
    produce HistoryA.admittedTransfer HistoryA.installed birth 5 false = none ∧
    produce HistoryA.admittedTransfer HistoryA.installed (some (.created 1)) 4 false = none ∧
    produce HistoryA.admittedTransfer { HistoryA.installed with image := { HistoryA.source with version := 41 } } birth 4 false = none ∧
    produce HistoryA.admittedTransfer { HistoryA.installed with image := { HistoryA.source with recorded := 1 } } birth 4 false = none ∧
    produce HistoryA.admittedTransfer { HistoryA.installed with image := { HistoryA.source with base := HistoryA.digest 22 } } birth 4 false = none ∧
    (produce HistoryA.admittedTransfer HistoryA.installed birth 4 true).map (fun xs => (xs.map Frame.kind)[11]?) =
      some (some (.rootPublish 3 43)) :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Compare the projected control trace independently of the covered frontier. -/
def controls (rows : List Change) (endLsn throughTx frontier : Nat)
    (sketches : Bool) : List Kind :=
  [.boundary endLsn throughTx] ++ ((files rows).map fun t => .publish t throughTx) ++
    (if sketches then [.sketchesDropped] else []) ++ [.rootPublish endLsn frontier]

def admits (candidate : List Kind) (sketches : Bool) : Prop :=
  candidate = controls (frozen (frames.take 3)) 3 43 43 sketches

theorem required_controls :
    admits (((frames.drop 3).take 8).map Frame.kind) false ∧
    (∀ candidate : List Kind, candidate.length < 8 → ¬ admits candidate false) ∧
    (∀ candidate : List Kind, candidate.length < 9 → ¬ admits candidate true) ∧
    ¬ admits (controls [.putAuthorization, .receipt, .batch] 3 43 43 false) false ∧
    ¬ admits (controls (frozen (frames.take 3)) 11 43 51 false) false := by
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
def link : ChainHash (Digest R) R := .all fun previous r => .chain previous r

theorem injective : ChainInjective (link (R := R)) :=
  .of_all fun _ _ _ _ h => Digest.chain.inj h

/-- This symbolic digest hashes every input, so every comparison is covered. -/
theorem compared (d0 : Digest R) (f g : Nat → R) (n : Nat) : Compared link d0 f g n :=
  .inr ⟨fun _ _ => trivial, fun _ _ => trivial⟩

theorem sameChain {d0 : Digest R} {f g : Nat → R} {n : Nat}
    (same : chainTo link d0 f n = chainTo link d0 g n) : SameChain link d0 f g n :=
  ⟨same, compared d0 f g n⟩

def hash : PlainHash R (Digest R) := RunHash.all fun
  | .empty => .empty
  | .leaf p r => .leaf p r
  | .node l r => .node l r

theorem free : RunInjective (hash (R := R)) :=
  .of_all fun a b h => by cases a <;> cases b <;> simp_all

/-- This symbolic digest hashes every input, so it hashed the tree over any commitments. -/
theorem hashedVector (first : Nat) (rows : List R) :
    Path.HashedVector (hash (R := R)) first rows :=
  Log.Logkeeper.hashedVector _ first rows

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
  let w := push b (.wake _ 1 0 (fun _ => row 0) oldGen rfl rfl rfl rfl (sameChain rfl)
    ⟨⟨1, rfl⟩, fun _ h => (Option.some.inj h).symm⟩)
  let birth := write w 1 oldGen 4 (row 1) rfl rfl (show 1 ≤ 7 by decide)
  let ack := accept birth 1 oldGen 1 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 1)
  commit ack 1 oldGen 4 1 rfl rfl rfl (by decide) (Nat.zero_le _) (Nat.le_refl 1) (Nat.le_refl 1)

private def early : Run (initial row) :=
  let auth := write (born row) 1 oldGen 4 (row 2) rfl rfl (show 2 ≤ 7 by decide)
  let pair := write auth 1 oldGen 4 (row 3) rfl rfl (show 3 ≤ 7 by decide)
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
    ⟨liveGen, rfl, rfl, rfl, sameChain rfl⟩ ⟨⟨2,rfl⟩, fun _ h => (Option.some.inj h).symm⟩)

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

/-- Alternate continuation of the primary publication. Position 12 here
is a singleton coverage Beacon. It cannot also contain the terminal decision
of the original two-record packet. -/
private def appendCoverage : Run (published row) :=
  let w := write (start (published row)) 2 liveGen installedAt (row 12) rfl rfl (show 12 ≤ 15 by decide)
  let a := accept w 2 liveGen 12 rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl (Nat.le_refl 12)
  commit a 2 liveGen installedAt 12 rfl rfl rfl (by decide) (Nat.le_succ 11)
    (Nat.le_refl 12) (Nat.le_refl 12)

def coverageState := (appendCoverage row).now

def coverageWriter : Schedule.W :=
  (Schedule.exec Schedule.fixed Writes.Primary.old ((Writes.Primary.liveEvents false).take 10)).emit .beacon

def coverageFrames := coverageWriter.frames.map (Frame.shift 40)

theorem coverage_frames :
    coverageFrames = frames.take 11 ++ [⟨2,12,52,.beacon,43,120,51,120,12⟩] := rfl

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
  ⟨rfl, ⟨«seal», rfl, rfl, rfl⟩, compared _ _ _ _⟩

theorem verified : (root row).Verified link seed (published row) :=
  ⟨rfl, ⟨«seal», rfl, rfl, rfl⟩, compared _ _ _ _⟩

/-- Only the keeper guard here. The RTDB gate additionally needs the
promoted register, reader bounds and pack before authorizing this path. -/
private def retire : Run (published row) :=
  let k := push (start (published row))
    (.dropKey _ 1 (root row) «seal» rfl (verified row) (Nat.le_refl 3))
  push k (.drop _ 1 (root row) «seal» rfl
    ⟨rfl, ⟨«seal», rfl, rfl, rfl⟩, compared _ _ _ _⟩ (Nat.le_refl 3) rfl)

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

theorem coverage_reachable : Reachable link seed (coverageState row) :=
  (appendCoverage row).steps.reachable ((append_steps row).reachable (ready_reachable row))

theorem coverage_committed : Committed (coverageState row) 2 12 :=
  counted rfl (Nat.le_refl 12) (Nat.le_refl 12)

theorem coverage_verified : (root row).Verified link seed (coverageState row) :=
  ⟨rfl, ⟨«seal», rfl, rfl, rfl⟩, compared _ _ _ _⟩

private def releaseKey : Run (coverageState row) :=
  push (start (coverageState row))
    (.dropKey _ 1 (root row) «seal» rfl (coverage_verified row) (Nat.le_refl 3))

def keyDropped := (releaseKey row).now

theorem release_steps : Steps link seed (coverageState row) (keyDropped row) :=
  (releaseKey row).steps

/-- Process loss after the key step leaves the covered successor intact. -/
theorem resume_release :
    ∃ t, Step link seed (keyDropped row) t ∧ history t 11 = row 11 ∧ history t 12 = row 12 :=
  ⟨_, .drop _ 1 (root row) «seal» rfl ⟨rfl, ⟨«seal», rfl, rfl, rfl⟩, compared _ _ _ _⟩ (Nat.le_refl 3) rfl, rfl, rfl⟩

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
  have agree := agree_of_chainTo injective seed
    (fun _ _ => trivial) (fun _ _ => trivial) same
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
  let w := write (born row) 1 oldGen 4 (row 2) rfl rfl (show 2 ≤ 7 by decide)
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
    ⟨middleGen, rfl, rfl, rfl, sameChain rfl⟩ ⟨⟨2,rfl⟩, fun _ h => (Option.some.inj h).symm⟩)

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
    ⟨liveGen, rfl, rfl, rfl, sameChain rfl⟩ ⟨⟨3,rfl⟩, fun _ h => (Option.some.inj h).symm⟩)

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
  ⟨rfl, ⟨firstSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩

theorem verified_published : (firstRoot row).Verified link seed (published row) :=
  ⟨rfl, ⟨firstSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩

theorem verified_prepared : (root row).Verified link seed (prepared row) :=
  ⟨rfl, ⟨middleSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩

theorem verified_applied : (root row).Verified link seed (applied row) :=
  ⟨rfl, ⟨middleSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩

/-- The extra RTDB registration, evidence and retention gates are external
to Step.drop. This branch takes them only after the second publication. -/
private def release : Run (applied row) :=
  let a := push (start (applied row))
    (.dropKey _ 1 (root row) firstSeal rfl (verified_applied row) (show 2 ≤ 11 by decide))
  let b := push a (.drop _ 1 (root row) firstSeal rfl
    ⟨rfl, ⟨middleSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩ (show 2 ≤ 11 by decide) rfl)
  let c := push b (.dropKey _ 2 (root row) middleSeal rfl ⟨rfl, ⟨middleSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩ (Nat.le_refl 11))
  push c (.drop _ 2 (root row) middleSeal rfl ⟨rfl, ⟨middleSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩ (Nat.le_refl 11) rfl)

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
  push v (.sealTo _ 3 HistoryA.votes 15 (.cold (coldRoot row).root) 0 rfl cert copies
    (sameChain rfl) trivial)

def cold := (park row).now

theorem verified_cold : (coldRoot row).Verified link seed (cold row) :=
  ⟨rfl, ⟨coldSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩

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
  have agree := agree_of_chainTo injective seed
    (fun _ _ => trivial) (fun _ _ => trivial) same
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
  | .imported | .boundary .. | .publish .. | .sketchesDropped | .rootPublish .. | .cut .. | .beacon => none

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

/-!
# Publication over the native histories

`RTDB.System.Multi.NativePublication` (formerly its own module): the register, publication records, handover and
park over the chosen histories above. Namespace and declaration names are unchanged.
-/

namespace RTDB.System.Multi.NativePublication

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open NativeHistory RecoveredImage
open Schedule (Frame Kind predecessorChanges files)

noncomputable section

variable {R D : Type}

/- One database. Live lists denote membership, including pending attempts.
   Edges are independent of this register.
   Epochs are ordered tenure labels, independent of annex revision numbers. -/
structure Inventory (D : Type) where
  epoch : Nat
  latest : Nat
  scan : Option (Nat × D)
  roots : Nat → Register D

def empty (D : Type) : Inventory D := ⟨0, 0, none, fun _ => ⟨[], none, []⟩⟩

abbrev Point (D : Type) := Nat × D

inductive Proposal (D : Type) where
  | covered (root : Point D)
  | withheld (root : Point D)
  | absent

inductive Edit (D : Type) where
  | add (root : Point D) (publish : Bool)
  | hot (required : List Nat) (newest : Proposal D) (staging : Option (Point D))
  | parked (root : Point D)

def Inventory.add (s : Inventory D) (root : Point D) (publish : Bool) : Inventory D :=
  { s with
    latest := if publish then max s.latest root.1 else s.latest
    roots := fun n => if n = root.1 then (s.roots n).add root.2 publish else s.roots n }

/-- Required positions and the two incoming positions retain the actual
    incumbent. Off those positions keep the last winner until superseded. -/
def Inventory.select (s : Inventory D) (epoch : Nat) (required : List Nat)
    (newest : Proposal D) (staging : Option (Point D)) : Inventory D :=
  { s with roots := fun n =>
    let prior := s.roots n
    let retain := match newest with
      | .absent => n == s.latest
      | .withheld p => p.1 == n || n == s.latest
      | .covered p => p.1 == n || (n == s.latest && decide (p.1 < n))
    let winner := if required.contains n || staging.map Prod.fst == some n || retain
      then prior.winner else none
    let live := if epoch == s.epoch && required.contains n then prior.live else winner.toList
    ⟨live, winner, prior.pinned⟩ }

def Inventory.propose (s : Inventory D) : Proposal D → Inventory D
  | .absent => s
  | .covered p => s.add p true
  | .withheld p => s.add p false

def Inventory.stage (s : Inventory D) : Option (Point D) → Inventory D
  | none => s
  | some p => s.add p false

def Inventory.hot (s : Inventory D) (epoch : Nat) (required : List Nat)
    (newest : Proposal D) (staging : Option (Point D)) : Inventory D :=
  ((s.select epoch required newest staging).propose newest).stage staging

def Inventory.edit (s : Inventory D) (epoch : Nat) (op : Edit D) : Inventory D :=
  let next := match op with
    | .hot required newest staging => s.hot epoch required newest staging
    | .add p publish => s.add p publish
    | .parked p =>
      let cleared : Inventory D := { s with latest := 0, roots := fun n => ⟨[], none, (s.roots n).pinned⟩ }
      cleared.add p true
  { next with epoch, scan := if epoch = s.epoch then s.scan else none }

structure Tagged (D : Type) where
  tag : Nat
  value : Inventory D

inductive Reply where
  | conflict
  | fenced
  | applied

/-- X-2. A mismatched tag cannot install the old selection. The result carries
    the durable value even on refusal. Tags count edits in this recording. -/
def cas (current : Tagged D) (tag epoch : Nat) (op : Edit D) : Reply × Tagged D :=
  if tag ≠ current.tag then (.conflict, current)
  else if epoch < current.value.epoch then (.fenced, current)
  else (.applied, ⟨current.tag + 1, current.value.edit epoch op⟩)

def write (current : Tagged D) (epoch : Nat) (op : Edit D) : Tagged D :=
  (cas current current.tag epoch op).2

theorem fenced (s : Tagged D) (epoch : Nat) (op : Edit D) (stale : epoch < s.value.epoch) :
    cas s s.tag epoch op = (.fenced, s) := by
  simp [cas, stale]

theorem conflict (s : Tagged D) (tag epoch : Nat) (op : Edit D) (changed : tag ≠ s.tag) :
    cas s tag epoch op = (.conflict, s) := by
  simp [cas, changed]

private theorem add_keeps {s : Inventory D} {n : Nat} {d : D}
    (p : Point D) (publish : Bool) (held : (s.roots n).winner = some d) :
    ((s.add p publish).roots n).winner = some d := by
  by_cases same : n = p.1
  · subst n
    cases publish <;> simp [Inventory.add, Register.add, held]
  · simp [Inventory.add, same, held]

theorem retained (s : Inventory D) (epoch n : Nat) (required : List Nat)
    (newest : Proposal D) (staging : Option (Point D)) (held : n ∈ required)
    (d : D) (won : (s.roots n).winner = some d) :
    ((s.hot epoch required newest staging).roots n).winner = some d := by
  have selected : ((s.select epoch required newest staging).roots n).winner = some d := by
    simp [Inventory.select, held, won]
  have applied : (((s.select epoch required newest staging).propose newest).roots n).winner = some d := by
    cases newest with
    | absent => exact selected
    | covered p => exact add_keeps p true selected
    | withheld p => exact add_keeps p false selected
  cases staging with
  | none => exact applied
  | some p => exact add_keeps p false applied

inductive Addition where
  | stage
  | promote
  | woken

/-- Guard an additive edit on each tagged input. An omitted or superseded
    boundary cannot be brought back by an earlier coverage run. -/
def recovery [DecidableEq D] (current : Tagged D) (epoch : Nat) (p : Point D)
    (addition : Addition) : Option (Tagged D) :=
  if epoch < current.value.epoch ∨ p.1 < current.value.latest then none
  else match addition with
    | .stage => some (write current epoch (.add p false))
    | .woken => some (write current epoch (.add p true))
    | .promote =>
      if current.value.epoch = epoch ∧ p.2 ∈ (current.value.roots p.1).live
      then if (current.value.roots p.1).winner.isSome then some current
        else some (write current epoch (.add p true))
      else none

/-- Stage, then promote, with neither a newer root nor a competing edit
    between these two operations. The two CAS predecessors are distinct. -/
def boundary (s : Tagged Nat) (p : Point Nat) : Option (Tagged Nat) := do
  let staged ← recovery s 2 p .stage
  recovery staged 2 p .promote

/-- Catalog 20 races catalog 30. Both the preceding basis and the competing
    winner arrived after the first read. Upload 40 is still in progress. -/
theorem retry :
    let first := write ⟨0, empty Nat⟩ 2 (.hot [3, 9] .absent (some (9, 20)))
    let op := Edit.hot [3, 9] (.covered (9, 20)) none
    ∃ latest, (do
      let added ← boundary first (3, 10)
      let won ← boundary added (9, 30)
      recovery won 2 (9, 40) .stage) = some latest ∧
      ((first.value.edit 2 op).roots 3).winner = none ∧
      ((first.value.edit 2 op).roots 9).winner = some 20 ∧
      cas latest first.tag 2 op = (.conflict, latest) ∧
      (((write latest 2 op).value.roots 3).winner = some 10 ∧
       ((write latest 2 op).value.roots 9).winner = some 30 ∧
       ((write latest 2 op).value.roots 9).winner ≠ some 20 ∧
       ((write latest 2 op).value.roots 9).protects 20 ∧
       ((write latest 2 op).value.roots 9).protects 40) := by
  refine ⟨_, rfl, rfl, rfl, rfl, rfl, rfl, ?_, ?_, ?_⟩
  · exact show (some 30 : Option Nat) ≠ some 20 by decide
  · exact .inr (.inl List.mem_cons_self)
  · exact .inr (.inl (List.mem_cons_of_mem _ List.mem_cons_self))

theorem delayed :
    let staged := write ⟨0, empty Nat⟩ 2 (.add (3, 10) false)
    let retired := write staged 2 (.hot [] .absent none)
    let parked := write staged 2 (.parked (11, 20))
    recovery retired 2 (3, 10) .promote = none ∧
    recovery parked 2 (3, 10) .promote = none ∧
    recovery parked 2 (3, 10) .stage = none ∧
    (parked.value.roots 3).live = [] ∧ (parked.value.roots 11).winner = some 20 ∧
    ∃ wake, recovery staged 3 (3, 10) .woken = some wake ∧ (wake.value.roots 3).winner = some 10 := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, _, rfl, rfl⟩

/- The page commitment is a parameter of the writer, never an observation
   of a winner. Restart instantiates D with the sealed material and receipt
   inventory. X-1 binds those bytes to the catalog in the native frame. -/
structure Prepared (row : Nat → R) (D : Type) where
  catalog : D
  frontier : Nat
  mapped : HistoryA.basis.version (root row).through = some frontier
  cut : atLsn 4 = some ⟨2,4,44,.boundary (root row).through frontier,43,120,43,120,4⟩
  files : ((frames.drop 4).take 6).map Frame.kind =
    [.publish .batches frontier, .publish .receipts frontier, .publish .deadlines frontier,
     .publish .material frontier, .publish .changes frontier, .publish .places frontier]
  reachable : Reachable link seed (ready row)
  durable : Committed (ready row) 2 10
  certificate : (root row).Verified link seed (ready row)

variable (row : Nat → R) (catalog : D)

def prepare : Prepared row D :=
  ⟨catalog, 43, rfl, rfl, rfl, ready_reachable row, ready_committed row, verified_ready row⟩

def Prepared.point {row : Nat → R} (image : Prepared row D) : Point D :=
  ((root row).through, image.catalog)

/-- The successful append must follow the six file entries of this cut.
    The opaque payload at 11 is the original producer row, not a supplied
    witness at position 3 or an arbitrary later committed head. -/
structure Applied {row : Nat → R} (image : Prepared row D) : Prop where
  complete : admits (((frames.drop 3).take 8).map Frame.kind) false
  control : atLsn 11 =
    some ⟨2,11,51,.rootPublish image.point.1 image.frontier,43,120,50,120,11⟩
  advances : Steps link seed (ready row) (published row)
  committed : Committed (published row) 2 11
  original : history (published row) 11 = row 11
  certificate : (root row).Verified link seed (published row)

theorem applied : Applied (prepare row catalog) :=
  ⟨required_controls.1, publication, append_steps row, published_committed row, rfl, verified row⟩

/-- Durable cut state. Only the last arm can be considered for promotion.
    A lost append reply can leave either of the last two states on storage. -/
inductive Media (row : Nat → R) (D : Type) where
  | staged
  | stored (image : Prepared row D)
  | landed (image : Prepared row D) (evidence : Applied image)

def Media.replay {row : Nat → R} : Media row D → Option (Point D)
  | .staged => none
  | .stored image | .landed image _ => some image.point

inductive Job where
  | current
  | ran
  | armed
  | owed
  deriving DecidableEq

def covered (chain : List Job) : Bool := chain.all fun job => job != .owed

inductive Stop where
  | beforePut
  | afterPut
  | refused
  | unknownMissing
  | unknownLanded
  | beforeCoverage
  | beforeSwap
  | afterSwap (jobs : List Job)

/-- The imported catalog at physical zero is distinct from every locally
    produced catalog. Its position survives while the first segment is kept. -/
def imported (D : Type) : Point (Option D) := (0, none)

def Prepared.identity {row : Nat → R} (image : Prepared row D) : Point (Option D) :=
  (image.point.1, some image.catalog)

structure Recording (row : Nat → R) (D : Type) where
  media : Media row D
  book : Tagged (Option D)

def Recording.localRoots {row : Nat → R} (r : Recording row D) (n : Nat) : Register D :=
  let slot := r.book.value.roots n
  ⟨slot.live.filterMap id, slot.winner.getD none, slot.pinned.filterMap id⟩

/-- A direct flush stages before the X-8 durable put. Start the new
    tenure at its boundary and protect the pending catalog after file 6. -/
def stage (image : Prepared row D) : Tagged (Option D) :=
  let birth := Proposal.covered (imported D)
  let prior := write ⟨0, empty (Option D)⟩ 1 (.hot [0] birth none)
  let started := write prior 2 (.hot [0, 3] birth none)
  write started 2 (.hot [0, image.point.1] birth (some image.identity))

/-- The X-8 successful put returns the exact staged object. Follow-up
    operations consume that image and the register that protected its files. -/
structure Stored (row : Nat → R) (D : Type) where
  image : Prepared row D
  pending : Tagged (Option D)
  protectedFiles : (pending.value.roots image.point.1).protects (some image.catalog)

def put : Stored row D :=
  ⟨prepare row catalog, stage row (prepare row catalog), .inr (.inl List.mem_cons_self)⟩

def finish {row : Nat → R} (stored : Stored row D) (evidence : Applied stored.image)
    (chain : List Job) : Recording row D :=
  let point := stored.image.identity
  let proposal := if covered chain then Proposal.covered point else .withheld point
  ⟨.landed stored.image evidence, write stored.pending 2 (.hot [0, point.1] proposal none)⟩

def record (stop : Stop) : Recording row D :=
  let saved := put row catalog
  match stop with
  | .beforePut => ⟨.staged, stage row (prepare row catalog)⟩
  | .afterPut | .refused | .unknownMissing => ⟨.stored saved.image, saved.pending⟩
  | .unknownLanded | .beforeCoverage | .beforeSwap =>
    ⟨.landed saved.image (applied row catalog), saved.pending⟩
  | .afterSwap jobs => finish saved (applied row catalog) jobs

/-- The selected recording has no unmasked issuer change. A different
    interruption or a failed job without a durable due changes this result. -/
def register : Register D :=
  (record row catalog (.afterSwap [.current])).localRoots 3

theorem won : (register row catalog).winner = some catalog := rfl

theorem no_substitute (other : D) (different : other ≠ catalog) :
    (register row catalog).winner ≠ some other := by
  rw [won]
  exact fun eq => different (Option.some.inj eq.symm)

/-- X-1 for an opaque native payload. Fix one authenticated section
    decoder for all observations of a stream. Its result binds physical
    through, database frontier and the exact catalog in the applied frame.
    It has no access to the register or the caller's candidate. -/
def Names (decodeRoot : R → Option (Nat × Nat × D)) : Prop :=
  decodeRoot (row 11) = some (3, 43, catalog)

/-- Writer-side projection from the committed control. The digest is
    obtained before computing a winner. No covered history is needed by
    a subsequent reader of the resulting register. -/
def fromRecord (decodeRoot : R → Option (Nat × Nat × D)) : Option (Register D) :=
  match decodeRoot (history (published row) 11) with
  | some (3, 43, digest) => some (register row digest)
  | _ => none

theorem bound (decodeRoot : R → Option (Nat × Nat × D))
    (names : Names row catalog decodeRoot) :
    fromRecord row decodeRoot = some (register row catalog) ∧
    (register row catalog).winner = some catalog := by
  refine ⟨?_, won row catalog⟩
  unfold Names at names
  unfold fromRecord
  rw [(applied row catalog).original, names] <;> rfl

theorem only_catalog (decodeRoot : R → Option (Nat × Nat × D))
    (names : Names row catalog decodeRoot) (other : D) (different : other ≠ catalog) :
    ¬ Names row other decodeRoot ∧
    (fromRecord row decodeRoot).bind Register.winner ≠ some other := by
  refine ⟨?_, ?_⟩
  · intro alternative
    unfold Names at names alternative
    exact different (congrArg (fun p : Nat × Nat × D => p.2.2)
      (Option.some.inj (alternative.symm.trans names)))
  · rw [(bound row catalog decodeRoot names).1]
    exact no_substitute row catalog other different

theorem missing_control (decodeRoot : R → Option (Nat × Nat × D))
    (missing : decodeRoot (row 11) = none) : fromRecord row decodeRoot = none := by
  have original : history (published row) 11 = row 11 := rfl
  unfold fromRecord
  rw [original, missing] <;> rfl

theorem wrong_cut (decodeRoot : R → Option (Nat × Nat × D))
    (confused : decodeRoot (row 11) = some (11, 51, catalog)) :
    fromRecord row decodeRoot = none := by
  unfold fromRecord
  rw [(applied row catalog).original, confused] <;> rfl

theorem confirmation (jobs : List Job) :
    let outcome := record row catalog (.afterSwap jobs)
    outcome.media = .landed (prepare row catalog) (applied row catalog) ∧
    (outcome.localRoots 3).winner = if covered jobs then some catalog else none := by
  refine ⟨rfl, ?_⟩
  cases h : covered jobs <;> simp only [record, finish, h] <;> rfl

theorem jobs :
    ((record row catalog (.afterSwap [.ran, .armed])).localRoots 3).winner = some catalog := rfl

def forkable (r : Register D) (d : D) : Prop := r.winner = some d ∨ d ∈ r.pinned

/-- The ordinary retirement gate here is only the publication part.
    RetirementA separately checks reader, segment, checkpoint and archive. -/
def publicationGate {row : Nat → R} (r : Recording row D) : Prop :=
  match r.media with
  | .landed image _ => (r.localRoots image.point.1).winner = some image.catalog
  | .staged | .stored _ => False

theorem interruptions :
    (record row catalog .beforePut).media.replay = none ∧
    (record row catalog .unknownMissing).media = .stored (prepare row catalog) ∧
    (record row catalog .unknownLanded).media = .landed (prepare row catalog) (applied row catalog) ∧
    (∀ stop ∈ [Stop.afterPut, .refused, .unknownMissing, .unknownLanded, .beforeCoverage,
              .beforeSwap, .afterSwap [.armed, .owed]],
       let r := record row catalog stop
       r.media.replay = some (3, catalog) ∧ (r.localRoots 3).protects catalog ∧
       ¬ forkable (r.localRoots 3) catalog ∧ ¬ publicationGate r) ∧
    forkable (register row catalog) catalog ∧
    publicationGate (record row catalog (.afterSwap [.current])) := by
  refine ⟨rfl, rfl, rfl, ?_, .inl (won row catalog), rfl⟩
  intro stop mem
  simp only [List.mem_cons, List.not_mem_nil, or_false] at mem
  rcases mem with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;>
    refine ⟨rfl, .inr (.inl List.mem_cons_self), ?_, ?_⟩
  all_goals
    first
    | exact show ¬ ((none : Option D) = some catalog ∨ catalog ∈ ([] : List D)) by simp
    | exact show ¬ ((none : Option D) = some catalog) by simp
    | exact id

namespace Positioned

open _root_.RTDB.Writer.RootLife (RootId project observe compact)

/-- The decoder reads a singleton section. The physical positions of the
two frames come from the retained history, never from their payloads. -/
inductive Section where
  | publish (id : RootId) (frontier : Nat)
  | cover (id : RootId) (publication : Nat)
  deriving DecidableEq

/-- Only the surviving publication can propose a catalog. On a restart
between the two controls its pending line survives the checkpoint. -/
def rebuild (row : Nat → R) (publication : Option Section) (coverage : Option Section) :
    Option (Recording row Nat) := do
  let some (.publish id 43) := publication | none
  guard (id.through = 3)
  let pending := compact (observe id {} (.publish id 11)) true
  let saved := put row id.digest
  let point := saved.image.identity
  let install := fun proposal => (⟨.landed saved.image (applied row id.digest),
    write saved.pending 2 (.hot [0, point.1] proposal none)⟩ : Recording row Nat)
  match coverage with
  | none => some (install (.withheld point))
  | some (.cover target ref) =>
    if project (observe id pending (.cover target ref 12)) then some (install (.covered point)) else none
  | some (.publish ..) => none

/-- The extension is committed before the register edit. Recovering it
does not require a remembered success reply or a cached hot winner. -/
def restore (row : Nat → R) (decode : R → Option Section) :=
  (decode (history (coverageState row) 12)).bind fun control =>
    rebuild row (decode (history (coverageState row) 11)) (some control)

theorem restore_exact (row : Nat → R) (digest : Nat) (decode : R → Option Section)
    (publishedAt : decode (row 11) = some (.publish ⟨3, digest⟩ 43))
    (coveredAt : decode (row 12) = some (.cover ⟨3, digest⟩ 11)) :
    restore row decode = some (record row digest (.afterSwap [.current])) ∧
    publicationGate (record row digest (.afterSwap [.current])) ∧
    ((record row digest (.afterSwap [.current])).book.value.roots 0).winner = some none := by
  refine ⟨?_, rfl, rfl⟩
  change ((decode (row 12)).bind fun control => rebuild row (decode (row 11)) (some control)) = _
  rw [publishedAt, coveredAt]
  let id : RootId := ⟨3, digest⟩
  have accepted := (_root_.RTDB.Writer.RootLife.coverage_exact id id 11 11 12).2
    ⟨show 3 < 11 by decide, rfl, rfl, by decide⟩
  have pending : compact (observe id {} (.publish id 11)) true = ⟨some 11, none, none⟩ := by
    simp [compact, observe, id]
  change (if project (observe id (compact (observe id {} (.publish id 11)) true) (.cover id 11 12)) then
    some (record row digest (.afterSwap [.current])) else none) = _
  rw [pending, ite_eq_left accepted]

theorem refused_or_withheld (row : Nat → R) :
    let p := some (Section.publish ⟨3, 37⟩ 43)
    let c := some (Section.cover ⟨3, 37⟩ 11)
    rebuild row none c = none ∧
    rebuild row (some (.publish ⟨4, 37⟩ 43)) c = none ∧
    rebuild row p (some (.cover ⟨3, 37⟩ 10)) = none ∧
    rebuild row p (some (.cover ⟨3, 38⟩ 11)) = none ∧
    rebuild row p (some (.cover ⟨4, 37⟩ 11)) = none ∧
    (rebuild row p none).map (fun r => (r.localRoots 3).winner) = some none ∧
    (rebuild row p c).map (fun r => (r.localRoots 3).winner) = some (some 37) :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

end Positioned

/-- A new writer has a checked image for replay. Only a matching winner
    exempts this ordinary image from withholding. A checked parked wake
    and imported birth have separate installation paths above. -/
def opened [DecidableEq D] (s : Inventory D) (p : Point D) : Proposal D :=
  if (s.roots p.1).winner = some p.2 then .covered p else .withheld p

/-- On the successful branch the very same object can cross a new writer
    epoch with its winner intact. After retirement, retaining 3 no longer
    requires holding the imported floor at zero. -/
theorem afterPromotion [DecidableEq D] :
    let point := (prepare row catalog).identity
    let publishedCut := (record row catalog (.afterSwap [.current])).book
    let next := opened publishedCut.value point
    let claimed := write publishedCut 3 (.hot [3, 11] next none)
    next = .covered point ∧
    (claimed.value.roots 3).winner = some (some catalog) ∧
    (claimed.value.roots 0).winner = none := by
  have confirmed : ((record row catalog (.afterSwap [.current])).book.value.roots
      (prepare row catalog).identity.1).winner = some (prepare row catalog).identity.2 := rfl
  have recognized : opened (record row catalog (.afterSwap [.current])).book.value
      (prepare row catalog).identity = .covered (prepare row catalog).identity := by
    exact ite_eq_left confirmed
  simp only [recognized]
  exact ⟨trivial, rfl, rfl⟩

/-! The alternate run. The two objects are distinct by position even if
    their catalogs are equal. The ledger view projects membership only.
    X-2 supplies the tagged conditional write. The trace numbers the
    changing observations separately from the installed head versions. -/

set_option maxRecDepth 16384

section Alternate

/-- The first writer's six publications were already incorporated by the
    opening. The sibling above that cut still needs its own two files. -/
structure Handover (row : Nat → R) (D : Type) where
  digest : D
  ready : Reachable link seed (Alt.ready row)
  cut : HistoryA.basis.version (Alt.firstRoot row).through = some 42
  uploads : ((alternate.drop 4).take 6).map Frame.kind =
    (files (predecessorChanges .authorization)).map (fun t => .publish t 42)
  staged : (Alt.firstRoot row).Verified link seed (Alt.ready row)
  lands : Steps link seed (Alt.ready row) (Alt.published row)
  control : alternateAt 11 = some ⟨2,11,51,.rootPublish (Alt.firstRoot row).through 42,44,120,50,120,11⟩
  original : (Alt.published row).log 2 11 = row 11
  sealStep : Steps link seed (Alt.published row) (Alt.takeover row)
  retained : (Alt.takeover row).log 2 11 = row 11
  head : (Alt.takeover row).head = .hot 3
  epoch : Nat
  installed : (Alt.takeover row).ver = epoch
  gen : (Alt.takeover row).gen 3 = some Alt.liveGen
  older : (Alt.takeover row).gen 2 = some Alt.middleGen
  predecessor : (Alt.takeover row).sealed 2 = some Alt.middleSeal
  contiguous : Alt.middleSeal.E + 1 = Alt.liveGen.base
  anchor : (Alt.takeover row).sealed 1 = some Alt.firstSeal
  exactEnd : Alt.firstSeal.E + 1 = Alt.middleGen.base
  verified : (Alt.firstRoot row).Verified link seed (Alt.takeover row)

def handover (row : Nat → R) (prior : D) : Handover row D :=
  ⟨prior, Alt.ready_reachable row, rfl, rfl, Alt.verified_ready row, Alt.append_steps row,
    rfl, rfl, Alt.takeover_steps row, rfl, rfl, 3, rfl, rfl, rfl, rfl, rfl, rfl, rfl,
    ⟨rfl, ⟨Alt.firstSeal, rfl, rfl, rfl⟩, compared _ _ _ _⟩⟩

def Handover.point {row : Nat → R} (h : Handover row D) : Point D :=
  ((Alt.firstRoot row).through, h.digest)

/-- The nonempty segment arm of walk_through_mode on this trace.
    The listed image must fall below the immediate predecessor, then
    exactly match the earlier certified fence. No other arm supplies
    this opening if the object is missing. -/
def Handover.walk {row : Nat → R} (h : Handover row D) (listedAt : Option Nat) :
    Option (Point D) := do
  let n ← listedAt
  if n < Alt.middleSeal.E ∧ n = Alt.firstSeal.E ∧ n = h.point.1
    then some h.point else none

def Handover.pending {row : Nat → R} (h : Handover row D) : Tagged (Option D) :=
  let birth := Proposal.covered (imported D)
  let original := write ⟨0, empty (Option D)⟩ 1 (.hot [0] birth none)
  let claimed := write original 2 (.hot [0, h.point.1] birth none)
  write claimed 2 (.hot [0, h.point.1] birth (some (h.point.1, some h.digest)))

/-- Verified history comes from the sealed predecessor even though the
    append reply did not reach its caller. No register promotion followed. -/
theorem Handover.selected {row : Nat → R} (h : Handover row D) :
    h.walk (some h.point.1) = some h.point ∧ h.walk none = none ∧
    h.walk (some 11) = none ∧
    chainTo link seed (history (Alt.takeover row)) h.point.1 = (Alt.firstRoot row).chain ∧
    (h.pending.value.roots h.point.1).winner = none ∧
    (h.pending.value.roots h.point.1).protects (some h.digest) := by
  have reached := h.sealStep.reachable (h.lands.reachable h.ready)
  exact ⟨rfl, rfl, rfl, ((reachable_inv NativeHistory.injective reached).verified_history h.verified).1,
    rfl, .inr (.inl List.mem_cons_self)⟩

/-- Only the successful object read with the X-8 pages still accessible.
    Removing a page is handled by the reader, independently of registration. -/
def interruptedReplay (row : Nat → R) (prior : D) : Option (Point D) :=
  let h := handover row prior
  h.walk (some h.point.1)

/-- start_writer orders the boundary before replacing the register.
    The frozen transaction at 44 is below the version of the sealed tip. -/
structure Successor (row : Nat → R) (D : Type) where
  inherited : Handover row D
  digest : D
  cut : alternateAt 12 = some ⟨3,12,52,.boundary Alt.middleSeal.E 44,44,120,51,120,12⟩
  suffix : ((alternate.drop 11).take 4).map Frame.kind =
    controls (predecessorChanges .sibling) (Alt.root row).through 44 51 false
  mapped : HistoryA.basis.version (Alt.root row).through = some 51
  prepare : Steps link seed (Alt.takeover row) (Alt.prepared row)
  checked : (Alt.root row).Verified link seed (Alt.prepared row)
  files : (Alt.prepared row).wcommit 3 = 14

def successor (row : Nat → R) (prior catalog : D) : Successor row D :=
  ⟨handover row prior, catalog, rfl, rfl, rfl, Alt.prepare_steps row, Alt.verified_prepared row, rfl⟩

def Successor.required {row : Nat → R} (_s : Successor row D) : List Nat :=
  [0, Alt.middleGen.base - 1, Alt.liveGen.base - 1]

def Successor.identity {row : Nat → R} (s : Successor row D) : Point (Option D) :=
  ((Alt.root row).through, some s.digest)

def Successor.opening {row : Nat → R} (s : Successor row D) : Proposal (Option D) := by
  letI : DecidableEq D := Classical.typeDecidableEq D
  exact match s.inherited.walk (some s.inherited.point.1) with
    | none => .absent
    | some (n, digest) => opened s.inherited.pending.value (n, some digest)

def Successor.claimed {row : Nat → R} (s : Successor row D) : Tagged (Option D) :=
  write s.inherited.pending s.inherited.epoch (.hot s.required s.opening none)

def Successor.staged {row : Nat → R} (s : Successor row D) : Tagged (Option D) :=
  write s.claimed s.inherited.epoch (.hot s.required s.opening (some s.identity))

/-- The gate for append_root. The successful object put precedes this
    transition and the tagged promotion follows it. -/
structure Landed {row : Nat → R} (s : Successor row D) : Prop where
  staged : (s.staged.value.roots s.identity.1).protects s.identity.2
  append : Steps link seed (Alt.prepared row) (Alt.applied row)
  head : (Alt.applied row).head = .hot 3
  applied : (Alt.applied row).wcommit 3 = 15
  control : alternateAt 15 = some ⟨3,15,55,.rootPublish s.identity.1 51,44,120,54,120,15⟩
  original : (Alt.applied row).log 3 15 = row 15
  verified : (Alt.root row).Verified link seed (Alt.applied row)

theorem landed (row : Nat → R) (prior catalog : D) : Landed (successor row prior catalog) :=
  ⟨.inr (.inl List.mem_cons_self), Alt.apply_steps row, rfl, rfl, rfl, rfl, Alt.verified_applied row⟩

def Successor.commitEdit {row : Nat → R} (s : Successor row D) (_ : Landed s) (jobs : List Job) :
    Edit (Option D) :=
  .hot s.required (if covered jobs then .covered s.identity else .withheld s.identity) none

def promoted (row : Nat → R) (prior catalog : D) (jobs : List Job) : Tagged (Option D) :=
  let s := successor row prior catalog
  write s.staged s.inherited.epoch (s.commitEdit (landed row prior catalog) jobs)

def localAt (book : Tagged (Option D)) (n : Nat) : Register D :=
  let slot := book.value.roots n
  ⟨slot.live.filterMap id, slot.winner.getD none, slot.pinned.filterMap id⟩

def alternateRoots (row : Nat → R) (prior catalog : D) : Nat → Register D :=
  localAt (promoted row prior catalog [.current])

def alternateRegister (row : Nat → R) (prior catalog : D) : Register D :=
  alternateRoots row prior catalog (Alt.root row).through

def alternateReplay (row : Nat → R) (prior catalog : D) : Option (Point D) :=
  let s := successor row prior catalog
  s.identity.2.map fun digest => (s.identity.1, digest)

theorem alternateWon (row : Nat → R) (prior catalog : D) :
    (alternateRegister row prior catalog).winner = some catalog := rfl

theorem takeover (row : Nat → R) (prior catalog : D) :
    let s := successor row prior catalog
    let stale := Edit.hot [0,2] (.covered (2, some prior)) none
    interruptedReplay row prior = some (2, prior) ∧
    s.opening = .withheld (2, some prior) ∧
    (s.claimed.value.roots 0).winner = some none ∧
    (s.claimed.value.roots 2).protects (some prior) ∧
    (s.claimed.value.roots 2).winner = none ∧
    cas s.claimed s.inherited.pending.tag 2 stale = (.conflict, s.claimed) ∧
    cas s.claimed s.claimed.tag 2 stale = (.fenced, s.claimed) ∧
    alternateReplay row prior catalog = some (11, catalog) ∧
    (localAt s.staged 11).protects catalog ∧
    ¬ forkable (localAt s.staged 11) catalog ∧
    (localAt (promoted row prior catalog [.ran, .owed]) 11).winner = none ∧
    (localAt (promoted row prior catalog [.ran, .armed]) 11).winner = some catalog ∧
    (alternateRoots row prior catalog 2).winner = none ∧
    (alternateRoots row prior catalog 2).protects prior := by
  refine ⟨rfl, rfl, rfl, .inr (.inl List.mem_cons_self), rfl, rfl, rfl, rfl,
    .inr (.inl List.mem_cons_self), ?_, rfl, rfl, rfl, .inr (.inl List.mem_cons_self)⟩
  exact show ¬ ((none : Option D) = some catalog ∨ catalog ∈ ([] : List D)) by simp

/-- The catalog argument to each edit comes from the authenticated section
    decoder for that stream, never from a reader choosing a register. -/
def AlternateNames (row : Nat → R) (prior catalog : D)
    (decodeRoot : R → Option (Nat × Nat × D)) : Prop :=
  decodeRoot (row 11) = some (2, 42, prior) ∧ decodeRoot (row 15) = some (11, 51, catalog)

def alternateFromRecord (row : Nat → R) (decodeRoot : R → Option (Nat × Nat × D)) :
    Option (Register D) :=
  match decodeRoot ((Alt.takeover row).log 2 11) with
  | none => none
  | some (a, v, old) =>
    match decodeRoot ((Alt.applied row).log 3 15) with
    | none => none
    | some (b, w, next) =>
      if a = 2 ∧ v = 42 ∧ b = 11 ∧ w = 51 then some (alternateRegister row old next) else none

theorem alternateBound (row : Nat → R) (prior catalog : D)
    (decodeRoot : R → Option (Nat × Nat × D)) (names : AlternateNames row prior catalog decodeRoot) :
    alternateFromRecord row decodeRoot = some (alternateRegister row prior catalog) ∧
    (alternateRegister row prior catalog).winner = some catalog := by
  refine ⟨?_, alternateWon row prior catalog⟩
  unfold alternateFromRecord
  rw [(handover row prior).retained, (landed row prior catalog).original, names.1, names.2] <;> rfl

theorem missingAlternate (row : Nat → R) (decodeRoot : R → Option (Nat × Nat × D))
    (absent : decodeRoot (row 11) = none ∨ decodeRoot (row 15) = none) :
    alternateFromRecord row decodeRoot = none := by
  have inherited : (Alt.takeover row).log 2 11 = row 11 := rfl
  have original : (Alt.applied row).log 3 15 = row 15 := rfl
  unfold alternateFromRecord
  rw [inherited, original]
  rcases absent with h | h
  · rw [h] <;> rfl
  · cases e : decodeRoot (row 11) with
    | none => rfl
    | some triple =>
      obtain ⟨a, v, d⟩ := triple
      rw [h] <;> rfl

/-- A symbolic section attached to the frame by the producer. Only the
    RootPublish arm carries a digest. X-1 supplies the faithful Rust codec. -/
def sectionRow (digest : Nat → D) (p : Nat) : Option (Frame × Option D) := do
  let f ← alternateAt p
  match f.kind with
  | .rootPublish .. => some (f, some (digest p))
  | _ => some (f, none)

def sectionRoot : Option (Frame × Option D) → Option (Nat × Nat × D)
  | some (⟨_,_,_,.rootPublish through frontier,_,_,_,_,_⟩, some d) => some (through, frontier, d)
  | _ => none

theorem actualSections (digest : Nat → D) :
    AlternateNames (sectionRow digest) (digest 11) (digest 15) sectionRoot ∧
    (alternateFromRecord (sectionRow digest) sectionRoot).bind Register.winner = some (digest 15) ∧
    sectionRoot (sectionRow digest 14) = none ∧
    sectionRoot (sectionRow digest 12) = none := by
  have names : AlternateNames (sectionRow digest) (digest 11) (digest 15) sectionRoot := ⟨rfl, rfl⟩
  obtain ⟨observed, winner⟩ := alternateBound _ _ _ _ names
  exact ⟨names, (by rw [observed] <;> exact winner), rfl, rfl⟩

/-- A live writer needs the matching applied control. A reader opened
    from that catalog has only a synthetic position at through, even if
    replay has since passed the control. Neither can borrow a rival's win. -/
def ordinary (register : Register D) (tip atPos : Nat)
    (request : Point D) (decoded : Option (Nat × Nat × D)) : Prop :=
  request.1 < atPos ∧ atPos ≤ tip ∧ register.winner = some request.2 ∧
    ∃ frontier, HistoryA.basis.version request.1 = some frontier ∧
      decoded = some (request.1, frontier, request.2)

theorem liveOnly (row : Nat → R) (prior catalog : D)
    (decodeRoot : R → Option (Nat × Nat × D)) (names : AlternateNames row prior catalog decodeRoot) :
    let s := successor row prior catalog
    let decoded := decodeRoot ((Alt.applied row).log 3 15)
    Reachable link seed (Alt.applied row) ∧
    chainTo link seed (history (Alt.applied row)) 11 = (Alt.root row).chain ∧
    ordinary (alternateRegister row prior catalog) 15 15 (11, catalog) decoded ∧
    ¬ ordinary (alternateRegister row prior catalog) 17 11 (11, catalog) decoded ∧
    ¬ ordinary (localAt s.staged 11) 15 15 (11, catalog) decoded := by
  let s := successor row prior catalog
  have ack := landed row prior catalog
  have reached := ack.append.reachable (s.prepare.reachable
    (s.inherited.sealStep.reachable (s.inherited.lands.reachable s.inherited.ready)))
  refine ⟨reached, ((reachable_inv NativeHistory.injective reached).verified_history ack.verified).1,
    ⟨(by decide : (11 : Nat) < 15), Nat.le_refl _, rfl, 51, s.mapped, ?_⟩, fun h => (Nat.lt_irrefl 11) h.1, ?_⟩
  · exact (congrArg decodeRoot ack.original).trans names.2
  · intro h
    have impossible : (none : Option D) = some catalog := h.2.2.1
    cases impossible

/-- Park is a branch of the retired live run. The seal, durable object
    and registration are distinct interruption points. -/
structure Park (row : Nat → R) (D : Type) where
  live : Successor row D
  applied : Landed live
  drop : Steps link seed (Alt.applied row) (Alt.retired row)
  sealStep : Steps link seed (Alt.retired row) (Alt.cold row)
  head : (Alt.cold row).head = .cold (Alt.coldRoot row).through (Alt.coldRoot row).root
  sealed : (Alt.coldRoot row).Verified link seed (Alt.cold row)
  mapped : HistoryA.basis.version (Alt.coldRoot row).through = some 55
  digest : D

def park (row : Nat → R) (prior catalog parked : D) : Park row D :=
  ⟨successor row prior catalog, landed row prior catalog, Alt.drop_steps row, Alt.cold_steps row,
    rfl, Alt.verified_cold row, rfl, parked⟩

def Park.identity {row : Nat → R} (p : Park row D) : Point (Option D) :=
  ((Alt.coldRoot row).through, some p.digest)

inductive ParkStop where
  | sealed | stored | registered

def Park.object {row : Nat → R} (p : Park row D) : ParkStop → Option (Point D)
  | .sealed => none
  | .stored | .registered => some ((Alt.coldRoot row).through, p.digest)

/-- Recompute staging from the observed inventory, which can still
    contain uploads by a concurrent recovery at this boundary. -/
def Park.transition {row : Nat → R} (p : Park row D) (latest : Tagged (Option D))
    (stop : ParkStop) : Tagged (Option D) :=
  let epoch := p.live.inherited.epoch
  let pending := write latest epoch (.hot [p.live.identity.1] (.covered p.live.identity) (some p.identity))
  match stop with
  | .sealed | .stored => pending
  | .registered => write pending epoch (.parked p.identity)

def Park.book {row : Nat → R} (p : Park row D) (stop : ParkStop) : Tagged (Option D) :=
  let latest := write p.live.staged p.live.inherited.epoch (p.live.commitEdit p.applied [.current])
  p.transition latest stop

/- The values of the register after each admitted write. Each write tests the
   previous tag and epoch, so evaluating the raw chain repeats all earlier
   writes at every step. The theorems below compute from these values. -/
private def stagedValue (prior catalog : D) : Tagged (Option D) :=
  let birth := Proposal.covered (imported D)
  let inherited := Proposal.withheld (2, some prior)
  ⟨5, ((((empty (Option D)).edit 1 (.hot [0] birth none)).edit 2 (.hot [0, 2] birth none)).edit 2
    (.hot [0, 2] birth (some (2, some prior)))).edit 3 (.hot [0, 2, 11] inherited none) |>.edit 3
    (.hot [0, 2, 11] inherited (some (11, some catalog)))⟩

private def pendingValue (latest : Tagged (Option D)) (catalog parked : D) : Tagged (Option D) :=
  ⟨latest.tag + 1, latest.value.edit 3
    (.hot [11] (.covered (11, some catalog)) (some (15, some parked)))⟩

private def parkedValue (latest : Tagged (Option D)) (catalog parked : D) : Tagged (Option D) :=
  ⟨latest.tag + 2, (pendingValue latest catalog parked).value.edit 3 (.parked (15, some parked))⟩

private theorem written (s : Tagged D) (epoch : Nat) (op : Edit D) (live : ¬ epoch < s.value.epoch) :
    write s epoch op = ⟨s.tag + 1, s.value.edit epoch op⟩ := by
  simp [write, cas, live]

private theorem staged_value (row : Nat → R) (prior catalog : D) :
    (successor row prior catalog).staged = stagedValue prior catalog := rfl

private theorem transition_value (row : Nat → R) (prior catalog parked : D) (latest : Tagged (Option D))
    (current : latest.value.epoch = 3) :
    let p := park row prior catalog parked
    p.transition latest .sealed = pendingValue latest catalog parked ∧
    p.transition latest .stored = pendingValue latest catalog parked ∧
    p.transition latest .registered = parkedValue latest catalog parked := by
  have pending : write latest 3 (.hot [11] (.covered (11, some catalog)) (some (15, some parked))) =
      pendingValue latest catalog parked := written _ _ _ (by rw [current]; decide)
  have parking : write (pendingValue latest catalog parked) 3 (.parked (15, some parked)) =
      parkedValue latest catalog parked := written _ _ _ (Nat.lt_irrefl 3)
  exact ⟨pending, pending, (congrArg (fun b => write b 3 (.parked (15, some parked))) pending).trans parking⟩

private def promotedValue (prior catalog : D) : Tagged (Option D) :=
  ⟨6, (stagedValue prior catalog).value.edit 3 (.hot [0, 2, 11] (.covered (11, some catalog)) none)⟩

private theorem book_value (row : Nat → R) (prior catalog parked : D) (stop : ParkStop) :
    (park row prior catalog parked).book stop =
      (park row prior catalog parked).transition (promotedValue prior catalog) stop := by
  have promoted : write (stagedValue prior catalog) 3 (.hot [0, 2, 11] (.covered (11, some catalog)) none) =
      promotedValue prior catalog := written _ _ _ (Nat.lt_irrefl 3)
  exact congrArg (fun b => (park row prior catalog parked).transition b stop) promoted

/-- Two legal CAS orders after the writer staged the image at 11.
    A delayed promoter only observes a winner at that same cut.
    The loser stays reachable through the next edit, and is omitted only
    after the new floor no longer needs it. No provider deletion follows
    from this omission. -/
theorem competing (row : Nat → R) :
    let p := park row (10 : Nat) 20 40
    let s := p.live
    let other := (11, some 30)
    let edit := s.commitEdit p.applied [.current]
    ∃ both won lost,
      recovery s.staged 3 other .stage = some both ∧
      cas both s.staged.tag 3 edit = (.conflict, both) ∧
      cas both both.tag 3 edit = (.applied, won) ∧
      (localAt won 11).winner = some 20 ∧
      (localAt won 11).protects 30 ∧
      ¬ forkable (localAt won 11) 30 ∧
      recovery both 3 other .promote = some lost ∧
      (localAt lost 11).winner = some 30 ∧
      ((lost.value.edit 3 edit).roots 11).winner = some (some 30) ∧
      ((lost.value.edit 3 edit).roots 11).protects (some 20) ∧
      ¬ ordinary (localAt lost 11) 15 15 (11, 20) (some (11, 51, 20)) ∧
      recovery won 3 other .promote = some won ∧
      let stored := p.transition won .stored
      let cold := p.transition won .registered
      (localAt stored 11).protects 30 ∧
      ¬ (localAt stored 2).protects 10 ∧
      recovery stored 3 (2, some 10) .promote = none ∧
      (localAt stored 15).winner = none ∧
      (localAt cold 15).winner = some 40 ∧
      ¬ (localAt cold 11).protects 30 ∧
      recovery cold 3 other .promote = none := by
  intro p s other edit
  have held : s.staged = stagedValue 10 20 := staged_value row 10 20
  let both : Tagged (Option Nat) := ⟨6, (stagedValue 10 20).value.edit 3 (.add other false)⟩
  let won : Tagged (Option Nat) := ⟨7, both.value.edit 3 edit⟩
  let lost : Tagged (Option Nat) := ⟨7, both.value.edit 3 (.add other true)⟩
  obtain ⟨_, stored, cold⟩ := transition_value row 10 20 40 won rfl
  rw [held]
  refine ⟨both, won, lost, rfl, rfl, rfl, rfl, .inr (.inl ?_), ?_, rfl, rfl, rfl,
    .inr (.inl List.mem_cons_self), ?_, rfl, ?_⟩
  rotate_left 3
  change (localAt (p.transition won .stored) 11).protects 30 ∧
    ¬ (localAt (p.transition won .stored) 2).protects 10 ∧
    recovery (p.transition won .stored) 3 (2, some 10) .promote = none ∧
    (localAt (p.transition won .stored) 15).winner = none ∧
    (localAt (p.transition won .registered) 15).winner = some 40 ∧
    ¬ (localAt (p.transition won .registered) 11).protects 30 ∧
    recovery (p.transition won .registered) 3 other .promote = none
  rw [stored, cold]
  refine ⟨.inr (.inl ?_), ?_, rfl, rfl, rfl, ?_, rfl⟩
  rotate_right 3
  · exact List.mem_cons_of_mem _ List.mem_cons_self
  · exact show ¬ ((some 20 : Option Nat) = some 30 ∨ 30 ∈ ([] : List Nat)) by decide
  · intro bad
    exact (by decide : (some 30 : Option Nat) ≠ some 20) bad.2.2.1
  · exact List.mem_cons_of_mem _ (List.mem_cons_of_mem _ List.mem_cons_self)
  · exact show ¬ (Register.protects (⟨[], none, []⟩ : Register Nat) 10) by
      simp [Register.protects]
  · exact show ¬ (Register.protects (⟨[], none, []⟩ : Register Nat) 30) by
      simp [Register.protects]

def parkedRoots (row : Nat → R) (prior catalog parked : D) : Nat → Register D :=
  localAt ((park row prior catalog parked).book .registered)

def parkedRegister (row : Nat → R) (prior catalog parked : D) : Register D :=
  parkedRoots row prior catalog parked (Alt.coldRoot row).through

theorem parkedWon (row : Nat → R) (prior catalog parked : D) :
    (parkedRegister row prior catalog parked).winner = some parked := by
  unfold parkedRegister parkedRoots
  rw [book_value, (transition_value row prior catalog parked _ rfl).2.2]
  rfl

theorem parkInterrupted (row : Nat → R) (prior catalog parked : D) :
    let p := park row prior catalog parked
    (Alt.cold row).head = .cold 15 (Alt.coldRoot row).root ∧
    p.object .sealed = none ∧
    (localAt (p.book .sealed) 15).winner = none ∧
    p.object .stored = some (15, parked) ∧
    (localAt (p.book .stored) 15).protects parked ∧
    (localAt (p.book .stored) 15).winner = none ∧
    (localAt (p.book .stored) 11).winner = some catalog ∧
    (parkedRegister row prior catalog parked).winner = some parked ∧
    (parkedRoots row prior catalog parked 11).live = [] ∧
    (parkedRoots row prior catalog parked 11).winner = none := by
  intro p
  obtain ⟨sealed, stored, cold⟩ := transition_value row prior catalog parked (promotedValue prior catalog) rfl
  unfold parkedRegister parkedRoots
  rw [book_value, book_value, book_value, sealed, stored, cold]
  exact ⟨(park row prior catalog parked).head, rfl, rfl, rfl, .inr (.inl List.mem_cons_self),
    rfl, rfl, rfl, rfl, rfl⟩

end Alternate

open _root_.Logkeeper.Composition

/-- Bind registration after put_cold to the object returned for the
    sealed request, including the header over the final writer cut.
    No retention or deletion rights follow from this read alone. -/
theorem parkedRequest {A : Type} (row : Nat → R) (prior catalog : NativeHistory.Digest R)
    {store : Store A (NativeHistory.Digest R)} (binding : Binding store)
    (db mask sealedMask : Nat) (image : Image A) (clear : image.material.owed = [])
    (canonical : store.validHeader (header store image 15 55 mask))
    (read : Opened store (certify store db (Alt.coldRoot row) image 55 mask sealedMask)) :
    let parked := store.digest (writePages image)
    (Alt.coldRoot row).Verified link seed (Alt.cold row) ∧
    (park row prior catalog parked).object .stored = some (15, read.fetched.bytes.catalog) ∧
    (parkedRegister row prior catalog parked).winner = some read.fetched.bytes.catalog ∧
    read.view.1.owed = [] := by
  have bytes : read.fetched.bytes = header store image 15 55 mask :=
    binding.header read.canonical canonical (RootRef.matches_exact read.exactRef).2.2.1
  refine ⟨Alt.verified_cold row, ?_, ?_, ?_⟩
  · rw [bytes] <;> rfl
  · rw [bytes] <;> rfl
  · exact (congrArg Header.owed bytes).trans clear

/-- A published catalog can be shared by two canonical headers.
    The response to this checkpoint must deliver its own obligations.
    X-1 binds both canonical headers, X-8 supplies the successful page read. -/
theorem requestObligations {A : Type} {store : Store A D} {request : RootRef Nat D}
    (binding : Binding store) (read : Opened store request)
    (won : (store.register request.db request.through).winner = some read.fetched.bytes.catalog)
    (other : Header D) (canonical : store.validHeader other)
    (same : other.catalog = read.fetched.bytes.catalog)
    (different : other.owed ≠ read.fetched.bytes.owed) :
    (store.register request.db request.through).winner = some other.catalog ∧
    store.hash other ≠ request.root ∧ read.view.1.owed ≠ other.owed := by
  refine ⟨won.trans (congrArg some same.symm), ?_, Ne.symm different⟩
  intro changed
  have digest := (RootRef.matches_exact read.exactRef).2.2.1
  have equal := binding.header canonical read.canonical (changed.trans digest.symm)
  exact different (congrArg Header.owed equal)

end
end RTDB.System.Multi.NativePublication
