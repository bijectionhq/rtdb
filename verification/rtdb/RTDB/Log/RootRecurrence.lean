import RTDB.Log.Contract
import Logkeeper.RecurringPublication
import RTDB.Log.RootStore

set_option autoImplicit false

/-!
# Successive roots of one log

`Logkeeper.RecurringPublication` advances a log through a report, its checkpoint, a trailing report and
the retirement of the predecessor. It rests on the writer's own report and says nothing about the object
behind the root digest. This file adds the object: the next root is written under another full reference
at a completed barrier, both objects arrive at the receiver, and the register selects the new one.

Lean was not run on this file.
-/

namespace RTDB.Log.RootRecurrence

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.RecurringPublication (Reentry nextReport)
open RTDB.Log.RootStore

variable {W R X D Db V : Type} {H : ChainHash D R} {d0 : D}

/-- Only the application supplies the database, content digest and mask
coordinates. The writer report fixes the remaining checkpoint fields. -/
def checkpoint (db : Db) (root : D) (mask base S : Nat) (b : BatchSeal D) :
    RootWitness Db D :=
  ⟨⟨db, b.last, b.chain, root, mask⟩, .committed S b, base⟩

/-- The request for the root behind the successor's first checkpoint. -/
def nextRequest (H : ChainHash D R) (d0 : D) (v : Sys Nat W R X) (T E : Nat)
    (boundary data : R) (db : Db) (root : D) (mask base : Nat) : RootWitness Db D :=
  checkpoint db root mask base T (nextReport H d0 v T E boundary data)

variable [DecidableEq Db] [DecidableEq D] {policy : RootPolicy Db D}
  {hash : V → D} {noRoot : D}

/-- Hold the barrier, bytes and selected pointer fixed. Omitting the
delivery leaves no transfer, even for a decoder that would accept. -/
theorem delivery {candidate : RootWitness Db D}
    (store : RootRef Db D → Option (Object Db D V)) (bytes : V)
    (valid : candidate.Checked policy) (named : candidate.ref.root ≠ noRoot)
    (digest : hash bytes = candidate.ref.root) :
    let obj : Object Db D V := ⟨candidate, none, bytes⟩
    let durable := barrier store candidate.ref obj [] [] []
    let disk := receiver (some candidate.ref) durable [candidate.ref]
    let missed := receiver (some candidate.ref) durable []
    Transfer disk policy hash noRoot candidate obj ∧ disk.1 = missed.1 ∧
    (∀ other, ¬ Transfer missed policy hash noRoot candidate other) ∧
    ∀ (I : Type) (decode : V → Option I) (image : I),
      RootStore.Opens disk policy hash noRoot candidate decode image ↔ decode bytes = some image := by
  intro obj durable disk missed
  have sent : Transfer disk policy hash noRoot candidate obj :=
    (uploaded_transfer (obj := obj) (some candidate.ref) [candidate.ref] store [] [] []
      (by simp) valid named valid trivial digest rfl).mpr ⟨rfl, List.mem_cons_self⟩
  refine ⟨sent, rfl, ?_, fun _ _ _ => sent.read_iff⟩
  intro other received
  have absent : missed.2 candidate.ref = none := by simp [missed, receiver, receiveMany]
  have found := ((selected_iff _ _ _ _).mp received.selected).2.2
  rw [absent] at found
  contradiction

/-- The synchronized write is to a different full reference. Both objects
arrive, but only the new one is selected. -/
def nextDisk (disk : RootDisk Db D V) (prior : RootRef Db D)
    (request : RootWitness Db D) (bytes : V) : RootDisk Db D V :=
  receiver (some request.ref) (barrier disk.2 request.ref ⟨request, none, bytes⟩ [] [] [])
    [prior, request.ref]

variable {disk : RootDisk Db D V} {obj : Object Db D V}

theorem custody {prior request : RootWitness Db D} {bytes : V}
    (old : Transfer disk policy hash noRoot prior obj)
    (lt : prior.ref.through < request.ref.through) (valid : request.Checked policy)
    (named : request.ref.root ≠ noRoot) (digest : hash bytes = request.ref.root) :
    let dest := nextDisk disk prior.ref request bytes
    dest.2 prior.ref = some obj ∧
    Transfer dest policy hash noRoot request ⟨request, none, bytes⟩ := by
  intro dest
  have ne : prior.ref ≠ request.ref := fun eq => (Nat.ne_of_lt lt) (congrArg (·.through) eq)
  have held := ((selected_iff _ _ _ _).mp old.selected).2.2
  refine ⟨?_, ?_⟩
  · simp [dest, nextDisk, receiver, receiveMany, barrier, syncWrites, write, ne, held]
  · exact (uploaded_transfer (obj := ⟨request, none, bytes⟩) (some request.ref)
      [prior.ref, request.ref] disk.2 [] [] [] (by simp) valid named valid trivial digest rfl).mpr
      ⟨rfl, by simp⟩

/-- The log's own advance, with the prior root still held and the new one
selected at the receiver. The prior reference names the chain at the floor. -/
def Advanced (H : ChainHash D R) (d0 : D) (s : Sys Nat W R X)
    (S q floor E : Nat) (sent : List (BatchSeal D)) (wf : WriterFaithfulTenure s)
    (T capacity q' : Nat) (writer : W) (key : X) (boundary data tail : R)
    (disk : RootDisk Db D V) (policy : RootPolicy Db D) (hash : V → D) (noRoot : D)
    (prior : RootWitness Db D) (obj : Object Db D V) (bytes : V) (mask base : Nat) : Prop :=
  let v := _root_.Logkeeper.HotPublication.nextState s S q T E capacity writer key
  let request := nextRequest H d0 v T E boundary data prior.ref.db (hash bytes) mask base
  let dest := nextDisk disk prior.ref request bytes
  dest.2 prior.ref = some obj ∧ Transfer dest policy hash noRoot request ⟨request, none, bytes⟩ ∧
  _root_.Logkeeper.RecurringPublication.Advanced H d0 s S q floor E sent wf T capacity q'
    writer key boundary data tail prior.ref.chain

theorem advance {s : Sys Nat W R X} {S q floor E T : Nat} {sent : List (BatchSeal D)}
    {wf : WriterFaithfulTenure s} {prior : RootWitness Db D} {q' : Nat}
    (h : Reentry H d0 s S q floor E sent wf) (inj : ChainInjective H)
    (capacity : Nat) (writer : W) (key : X) (boundary data tail : R)
    (fresh : s.gen T = none) (absent : s.keys T = .absent) (draw : key ∉ s.drawn)
    (version : s.ver < _root_.Logkeeper.HeadAnnex.lastVersion) (slots : 3 ≤ capacity)
    (other : q' ≠ q) (unused : s.inv q' = none)
    (old : Transfer disk policy hash noRoot prior obj) (atFloor : prior.ref.through = floor)
    (chain : chainTo H d0 (history s) floor = prior.ref.chain)
    (bytes : V) (mask base : Nat) (named : hash bytes ≠ noRoot)
    (valid : (nextRequest H d0
      (_root_.Logkeeper.HotPublication.nextState s S q T E capacity writer key)
      T E boundary data prior.ref.db (hash bytes) mask base).Checked policy) :
    Advanced H d0 s S q floor E sent wf T capacity q' writer key boundary data tail
      disk policy hash noRoot prior obj bytes mask base := by
  have less : prior.ref.through < (nextRequest H d0
      (_root_.Logkeeper.HotPublication.nextState s S q T E capacity writer key)
      T E boundary data prior.ref.db (hash bytes) mask base).ref.through := by
    change prior.ref.through < E+2
    rw [atFloor]
    exact Nat.lt_trans h.grows (by omega)
  obtain ⟨held, received⟩ := custody (bytes := bytes) old less valid named rfl
  exact ⟨held, received, h.advance inj capacity writer key boundary data tail
    fresh absent draw version slots other unused chain⟩

end RTDB.Log.RootRecurrence
