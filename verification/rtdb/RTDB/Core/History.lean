import Std

namespace RTDB.Core

abbrev Pos := Nat
abbrev Time := Int
abbrev Epoch := Nat
abbrev Digest := Vector UInt8 32
abbrev Iid := Vector UInt8 16
abbrev HoldId := Nat

def tMin : Time := -(2 ^ 63)
def tMax : Time := 2 ^ 63 - 1

def Addressable (t : Time) : Prop := tMin ≤ t ∧ t < tMax

structure Incarnation where
  id : Digest
  deriving DecidableEq, Repr

structure Coord where
  t : Time
  ord : Nat
  deriving DecidableEq, Repr, Ord

def Coord.Lt (a b : Coord) : Prop := a.t < b.t ∨ (a.t = b.t ∧ a.ord < b.ord)

instance : LT Coord := ⟨Coord.Lt⟩

structure Span where
  lo : Time
  hi : Time
  deriving DecidableEq, Repr

structure TableRef where
  schema : String
  table : String
  deriving DecidableEq, Repr

inductive Src where
  | source
  deriving DecidableEq, Repr

structure Intake where
  src : Src
  coord : Coord
  deriving DecidableEq, Repr

structure RetryKey where
  principal : String
  key : String
  deriving DecidableEq, Repr

structure Cut where
  incarnation : Incarnation
  through : Pos
  deriving DecidableEq, Repr

structure ObjectName where
  incarnation : Incarnation
  seq : Nat
  deriving DecidableEq, Repr

structure KeyName where
  domain : Incarnation
  generation : Nat
  deriving DecidableEq, Repr

inductive Name where
  | obj (name : ObjectName)
  | pos (position : Pos)
  | cut (cut : Cut)
  | key (name : KeyName)
  | src (intake : Intake)
  deriving DecidableEq, Repr

inductive Owner where
  | session (incarnation : Incarnation)
  | hold (id : HoldId)
  | fork (child : Incarnation)
  | recovery (announceAt : Pos)
  | head
  deriving DecidableEq, Repr

structure EraseScope where
  table : TableRef
  iids : List Iid
  deriving DecidableEq, Repr

inductive Receipt where
  | erasure (eraseAt : Pos) (evidence : Digest)
  | disposalPlan (incarnation : Incarnation) (plan : Digest)
  deriving DecidableEq, Repr

inductive Op (V : Type) where
  | put (table : TableRef) (iid : Iid) (valid : Span) (value : V)
  | delete (table : TableRef) (iid : Iid) (valid : Span)
  | erase (scope : EraseScope) (bound : Pos)
  | floor (through : Pos)
  | dropTable (table : TableRef)
  | assert (predicate : Digest)
  | attach (name : String) (incarnation : Incarnation) (log : String)
  | detach (name : String)
  | receipt (receipt : Receipt)
  deriving DecidableEq, Repr

structure Batch (V : Type) where
  t : Time
  ops : List (Op V)
  key : Option RetryKey
  intake : Option Intake
  deriving DecidableEq, Repr

def Batch.t_c (batch : Batch V) : Time := batch.t

structure Announce where
  through : Pos
  root : Digest
  codec : Nat
  keys : List KeyName
  chain : Digest
  fold : Digest
  deriving DecidableEq, Repr

structure ObjectRef where
  name : ObjectName
  digest : Digest
  deriving DecidableEq, Repr

structure Publication where
  table : TableRef
  base : Pos
  inputs : List ObjectName
  tail : Option (Pos × Pos)
  outputs : List ObjectRef
  dropMarkersBelow : Option Pos
  absorbsErase : Option Pos
  deriving DecidableEq, Repr

inductive TenureKind where
  | writer
  | custody
  deriving DecidableEq, Repr

structure Claim where
  epoch : Epoch
  tenure : TenureKind
  deriving DecidableEq, Repr

structure Release where
  to : Option String
  retire : Bool
  deriving DecidableEq, Repr

inductive HoldTarget where
  | retention (names : List Name) (cuts : Option (Pos × Option Pos)) (fromPos : Option Pos)
  | feedCursor (principal : Digest) (clientId : HoldId) (after : Pos) (deadline : Time)
  deriving DecidableEq, Repr

structure Hold where
  id : HoldId
  target : HoldTarget
  deriving DecidableEq, Repr

structure Lineage where
  predecessor : Cut
  evidence : Digest
  deriving DecidableEq, Repr

inductive Entry (V : Type) where
  | batch (batch : Batch V)
  | announce (announce : Announce)
  | publish (publication : Publication)
  | claim (claim : Claim)
  | release (release : Release)
  | hold (hold : Hold)
  | lineage (lineage : Lineage)
  deriving DecidableEq, Repr

def Entry.isBatch : Entry V → Bool
  | .batch _ => true
  | _ => false

def Entry.isAnnounce : Entry V → Bool
  | .announce _ => true
  | _ => false

structure Header where
  prev : Digest
  replayFrom : Option Pos
  deriving DecidableEq, Repr

structure StoredEntry (V : Type) where
  entry : Entry V
  digest : Digest
  deriving DecidableEq, Repr

structure Framed (V : Type) where
  pos : Pos
  header : Header
  stored : StoredEntry V
  deriving DecidableEq, Repr

def frameEntry {V : Type} : Option (Framed V) → Option (Entry V) :=
  Option.map fun frame => frame.stored.entry

structure ChainCodec where
  seed : Incarnation → Digest
  link : Digest → Digest → Digest

def chain (codec : ChainCodec) (d : Incarnation) (h : List (StoredEntry V)) : Digest :=
  h.foldl (fun prev record => codec.link prev record.digest) (codec.seed d)

def newestAnnounce (h : List (StoredEntry V)) : Option Pos :=
  h.zipIdx.foldl (fun latest (record, i) =>
    if record.entry.isAnnounce then some (i + 1) else latest) none

def seg (codec : ChainCodec) (d : Incarnation) (h : List (StoredEntry V))
    (first last : Pos) : List (Framed V) :=
  (h.take last).zipIdx.filterMap fun (stored, i) =>
    if first ≤ i + 1 then
      some ⟨i + 1, ⟨chain codec d (h.take i), newestAnnounce (h.take i)⟩, stored⟩
    else none

def batches (h : List (Entry V)) : List (Batch V) :=
  h.filterMap fun
    | .batch b => some b
    | _ => none

def Op.wellFormed : Op V → Prop
  | .put _ _ span _ | .delete _ _ span => span.lo < span.hi
  | _ => True

def WF (h : List (Entry V)) : Prop :=
  (batches h).Pairwise (fun a b => a.t_c < b.t_c) ∧
  ∀ b ∈ batches h, Addressable b.t_c ∧ ∀ op ∈ b.ops, op.wellFormed

end RTDB.Core
