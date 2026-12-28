import RTDB.Log.Contract
import Logkeeper.PhysicalRetirement

set_option autoImplicit false
set_option linter.unusedSectionVars false

/-!
# The store of durable roots

A log keeps one opaque digest for the root behind a cut. It never fetches the root and never says that
one exists. RTDB owns the object, the register that selects it, and the checks at its return:

| Here | In `rtdb-log` and `rtdb-fold-persisted` |
| --- | --- |
| `RootRef` | the root reference in the register, whose digest a `SealedCut` holds |
| `RootFetch`, `RootRef.Matches` | the object read back, with its position, chain, digest and basis checked |
| `RootWitness.Completed`, `Transfer` | a `ProvenRoot`: no proof, no confirmation of a checkpoint |
| `RootDisk`, `receiver`, `barrier` | the bucket and the register across a crash |

A reference contains no records. A successful lookup supplies bytes and an independently decoded basis,
and the basis is absent where the stored evidence does not check. The verifier of a candidate also
checks its own evidence. What a cut's evidence says about the log is Logkeeper's
(`Composition.Published.checkpoint_successor`), and the theorems here take it as the premise `installed`.

Successful writes are in completion order. Only the prefix at a completed barrier is promised: this is a
survivor with the pending suffix lost, not a claim that unconfirmed writes cannot survive. An object key
may also be a page address. Selection alone says nothing about its contents.

Lean was not run on this file.
-/

namespace RTDB.Log.RootStore

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published

section CheckpointReferences

structure RootRef (Db Digest : Type) where
  db : Db
  through : Nat
  chain : Digest
  root : Digest
  lastMasking : Nat
  deriving DecidableEq

structure RootFetch (Db Digest Bytes : Type) where
  db : Db
  through : Nat
  chain : Digest
  bytes : Bytes
  basis : Option (RootRef Db Digest)

variable {Db Digest Bytes Image : Type}
  {c other : RootRef Db Digest} {f : RootFetch Db Digest Bytes}
  {hash : Bytes → Digest} {noRoot : Digest}

/-- Field checks of the stored root against its own checkpoint, then the
comparison to the requested lookup key. The resolver of stored roots makes
both before it hands out a proven root. -/
def RootRef.Matches (key : RootRef Db Digest) (digest : Bytes → Digest) (sentinel : Digest)
    (got : RootFetch Db Digest Bytes) : Prop :=
  key.root ≠ sentinel ∧ ∃ stored, got.basis = some stored ∧
    stored.db = got.db ∧ stored.through = got.through ∧ stored.chain = got.chain ∧
    digest got.bytes = stored.root ∧ stored = key

theorem RootRef.matches_exact (h : c.Matches hash noRoot f) :
    c.root ≠ noRoot ∧ f.db = c.db ∧ hash f.bytes = c.root ∧
      f.through = c.through ∧ f.chain = c.chain ∧ f.basis = some c := by
  obtain ⟨named, stored, basis, db, pos, chain, digest, same⟩ := h
  subst stored
  exact ⟨named, db.symm, digest, pos.symm, chain.symm, basis⟩

theorem RootRef.matches_unique (h : c.Matches hash noRoot f)
    (h' : other.Matches hash noRoot f) : c = other :=
  Option.some.inj ((RootRef.matches_exact h).2.2.2.2.2.symm.trans (RootRef.matches_exact h').2.2.2.2.2)

/-- A decoded header and its witness. The header's masking floor is
    checked separately from the exact frontier claimed by the reference. -/
structure RootWitness (Db D : Type) where
  ref : RootRef Db D
  evidence : Evidence D
  maskingBase : Nat

/-- One verifier for both stages. Admission is the local signature or
    certificate judgment. A history consumer must additionally establish
    installation, e.g. instantiate admission with the installed relation
    scoped to that database. No signature attests the reference digest. -/
structure RootPolicy (Db D : Type) where
  admits : Db → Evidence D → Nat → D → Prop
  members : Nat
  threshold : Nat

def RootPolicy.ValidLoss (policy : RootPolicy Db Digest) : Option (List Nat) → Prop
  | none => True
  | some ks => ks.Nodup ∧ policy.threshold ≤ ks.length ∧ ks.length ≤ policy.members

variable {policy : RootPolicy Db Digest} {candidate stored : RootWitness Db Digest}
  {loss : Option (List Nat)}

def RootWitness.Checked (policy : RootPolicy Db Digest) (w : RootWitness Db Digest) : Prop :=
  w.maskingBase ≤ w.ref.lastMasking ∧ w.ref.lastMasking ≤ w.ref.through ∧
  policy.admits w.ref.db w.evidence w.ref.through w.ref.chain

/-- Request followed by completion. The stored witness comes from its
    own basis, which may wrap a durable checkpoint in loss evidence. -/
def RootWitness.Completed (policy : RootPolicy Db Digest) (hash : Bytes → Digest) (noRoot : Digest)
    (candidate stored : RootWitness Db Digest) (loss : Option (List Nat))
    (got : RootFetch Db Digest Bytes) : Prop :=
  candidate.Checked policy ∧ candidate.ref.root ≠ noRoot ∧ got.basis = some stored.ref ∧
  stored.Checked policy ∧ policy.ValidLoss loss ∧ stored.ref.db = got.db ∧
  stored.ref.through = got.through ∧ stored.ref.chain = got.chain ∧
  hash got.bytes = stored.ref.root ∧ stored.ref = candidate.ref

theorem RootWitness.Completed.matched
    (h : RootWitness.Completed policy hash noRoot candidate stored loss f) :
    candidate.ref.Matches hash noRoot f := by
  obtain ⟨_, named, basis, _, _, fields⟩ := h
  exact ⟨named, stored.ref, basis, fields⟩

theorem RootWitness.Completed.reject_swap {otherWitness otherStored : RootWitness Db Digest}
    {otherLoss : Option (List Nat)}
    (h : RootWitness.Completed policy hash noRoot candidate stored loss f)
    (changed : candidate.ref ≠ otherWitness.ref) :
    ¬ RootWitness.Completed policy hash noRoot otherWitness otherStored otherLoss f :=
  fun alternate => changed (RootRef.matches_unique h.matched alternate.matched)

/-- A different witness of the same reference needs its own check,
    but no identity of batch and quorum signatures. -/
theorem RootWitness.Completed.rewitness {next : RootWitness Db Digest}
    (h : RootWitness.Completed policy hash noRoot candidate stored loss f)
    (same : next.ref = candidate.ref) (valid : next.Checked policy) :
    RootWitness.Completed policy hash noRoot next stored loss f := by
  unfold RootWitness.Completed
  rw [same]
  exact ⟨valid, h.2⟩

theorem RootWitness.Completed.loss_quorum {ks : List Nat}
    (h : RootWitness.Completed policy hash noRoot candidate stored (some ks) f) :
    ks.Nodup ∧ policy.threshold ≤ ks.length ∧ ks.length ≤ policy.members :=
  h.2.2.2.2.1

/-- One fetched object cannot justify a competing marker, database or root,
even when both history witnesses admit exactly the same chain and end. -/
theorem RootRef.reject_substitution (h : c.Matches hash noRoot f)
    (changed : c.lastMasking ≠ other.lastMasking ∨ c.db ≠ other.db ∨ c.root ≠ other.root) :
    ¬ other.Matches hash noRoot f := by
  intro alt
  have eq := RootRef.matches_unique h alt
  subst other
  simp at changed

/-- Only the stored digest needs collision resistance here. Distinct fetches
of one verified key can have different certificates, but agree on bytes. Each
fetch hashed its bytes to check them. -/
theorem RootRef.same_bytes {hash : RunHash Bytes Digest} {g : RootFetch Db Digest Bytes}
    (binding : RunInjective hash) (one : hash.hashed f.bytes) (two : hash.hashed g.bytes)
    (left : c.Matches hash noRoot f) (right : c.Matches hash noRoot g) :
    f.bytes = g.bytes :=
  binding _ _ one two ((RootRef.matches_exact left).2.2.1.trans (RootRef.matches_exact right).2.2.1.symm)

/-- A consumer's record selects an exact reference. Dependencies, opening
keys and schema checks are inputs to its partial decoder. -/
def RootRef.Materialized (key : RootRef Db Digest) (digest : Bytes → Digest) (sentinel : Digest)
    (published : Option (RootRef Db Digest)) (lookup : RootRef Db Digest → Option (RootFetch Db Digest Bytes))
    (decode : Bytes → Option Image) (image : Image) : Prop :=
  published = some key ∧ ∃ got, lookup key = some got ∧
    key.Matches digest sentinel got ∧ decode got.bytes = some image

theorem RootRef.materialized_unique {hash : RunHash Bytes Digest}
    {published : Option (RootRef Db Digest)}
    {first second : RootRef Db Digest → Option (RootFetch Db Digest Bytes)}
    {decode : Bytes → Option Image} {a b : Image}
    (binding : RunInjective hash)
    (readFirst : ∀ got, first c = some got → hash.hashed got.bytes)
    (readSecond : ∀ got, second other = some got → hash.hashed got.bytes)
    (left : c.Materialized hash noRoot published first decode a)
    (right : other.Materialized hash noRoot published second decode b) :
    c = other ∧ a = b := by
  obtain ⟨pub, x, gotX, hx, ha⟩ := left
  obtain ⟨pub', y, gotY, hy, hb⟩ := right
  have same := Option.some.inj (pub.symm.trans pub')
  subst other
  rw [RootRef.same_bytes binding (readFirst x gotX) (readSecond y gotY) hx hy] at ha
  exact ⟨rfl, Option.some.inj (ha.symm.trans hb)⟩

theorem RootRef.unavailable {published : Option (RootRef Db Digest)}
    {lookup : RootRef Db Digest → Option (RootFetch Db Digest Bytes)}
    {decode : Bytes → Option Image} (missing : published ≠ some c ∨ lookup c = none ∨
      ∀ got, lookup c = some got → decode got.bytes = none) (a : Image) :
    ¬ c.Materialized hash noRoot published lookup decode a := by
  rintro ⟨pub, got, found, _, opened⟩
  rcases missing with absent | absent | blocked
  · exact absent pub
  · rw [absent] at found
    contradiction
  · rw [blocked got found] at opened
    contradiction

end CheckpointReferences

section Store

variable {K V : Type} [DecidableEq K]

def write (s : K → Option V) (k : K) (v : V) : K → Option V :=
  fun q => if q = k then some v else s q

/-- Only one requested object enters an otherwise empty receiver. -/
def receive (s : K → Option V) (k : K) : K → Option V :=
  fun q => if q = k then s k else none

theorem receive_written (s : K → Option V) (k : K) (v : V) :
    receive (write s k v) k k = some v := by
  simp [receive, write]

def receiveMany (s : K → Option V) (keys : List K) : K → Option V :=
  fun q => if q ∈ keys then s q else none

theorem receive_pair (s : K → Option V) (a b : K) (x y : V) (different : a ≠ b) :
    let r := receiveMany (write (write s a x) b y) [a, b]
    r a = some x ∧ r b = some y := by
  simp [receiveMany, write, different]

/-- Model the successful pointer publication separately from the write.
The caller supplies the legal publication opportunity. Presence alone
does not authorize a register update, append or retirement. -/
def publish (s : K → Option V) (k : K) : Option K × (K → Option V) :=
  ((s k).map (fun _ => k), s)

def select (disk : Option K × (K → Option V)) (k : K) : K → Option V :=
  if disk.1 = some k then receive disk.2 k else fun _ => none

theorem selected_written (s : K → Option V) (k : K) (v : V) :
    select (publish (write s k v) k) k k = some v := by
  simp [select, publish, write, receive]

theorem selected_iff (disk : Option K × (K → Option V)) (k q : K) (v : V) :
    select disk k q = some v ↔ disk.1 = some k ∧ q = k ∧ disk.2 k = some v := by
  by_cases pin : disk.1 = some k <;> by_cases key : q = k <;>
    simp [select, receive, pin, key]

def syncWrites (s : K → Option V) (writes : List (K × V)) (count : Nat) : K → Option V :=
  (writes.take count).foldl (fun acc entry => write acc entry.1 entry.2) s

theorem unchanged (k : K) (xs : List (K × V)) (avoid : ∀ e ∈ xs, e.1 ≠ k)
    (acc : K → Option V) : xs.foldl (fun a e => write a e.1 e.2) acc k = acc k := by
  induction xs generalizing acc with
  | nil => rfl
  | cons e xs ih =>
    rw [List.foldl_cons, ih (fun a mem => avoid a (List.mem_cons_of_mem _ mem))]
    simp [write, Ne.symm (avoid e (by simp))]

/-- A last write before sync suffices. Other names may change arbitrarily
and a later unsynced rewrite of this very key may be lost. -/
theorem synced_value (s : K → Option V) (k : K) (v : V)
    (earlier later pending : List (K × V)) (kept : ∀ e ∈ later, e.1 ≠ k) :
    syncWrites s ((earlier ++ [(k, v)] ++ later) ++ pending)
      (earlier ++ [(k, v)] ++ later).length k = some v := by
  unfold syncWrites
  rw [List.take_left, List.foldl_append, unchanged k later kept, List.foldl_append]
  simp [write]

/-- Two ordered barriers and publications. Replacement starts empty each
time. The old object remains in custody, but the new pointer cannot select
it. This applies also to a consumer's birth object with no checkpoint. -/
theorem two_cuts (s : K → Option V) (a b : K) (x y : V) (different : a ≠ b)
    (before between pending : List (K × V)) (retained : ∀ e ∈ between, e.1 ≠ a) :
    let first := syncWrites s ((before ++ [(a, x)]) ++ pending) (before ++ [(a, x)]).length
    let second := syncWrites first (between ++ [(b, y)]) (between ++ [(b, y)]).length
    select (publish first a) a a = some x ∧ second a = some x ∧
      select (publish second b) b b = some y ∧
      select (publish second b) a a = none ∧ select (publish second b) b a = none := by
  intro first second
  have one : first a = some x := by
    simpa only [List.append_nil] using synced_value s a x before [] pending (by simp)
  have two : second b = some y := by
    simpa only [List.append_nil] using synced_value first b y between [] [] (by simp)
  have old : second a = some x := by
    unfold second syncWrites
    rw [List.take_length, List.foldl_append, List.foldl_cons, List.foldl_nil]
    change (if a = b then some y else between.foldl (fun acc e => write acc e.1 e.2) first a) = some x
    simp only [different, ite_false]
    rw [unchanged a between retained, one]
  exact ⟨(selected_iff _ _ _ _).mpr ⟨by simp [publish, one], rfl, one⟩, old,
    (selected_iff _ _ _ _).mpr ⟨by simp [publish, two], rfl, two⟩,
    by simp [select, publish, two, Ne.symm different],
    by simp [select, publish, two, receive, different]⟩

end Store

section Custody

/-- Stored by the publisher before any replacement request. The stored
basis, including loss evidence, travels with the reference bytes. -/
structure Object (Db D Bytes : Type) where
  witness : RootWitness Db D
  loss : Option (List Nat)
  bytes : Bytes

variable {Db D Bytes Image : Type} [DecidableEq Db] [DecidableEq D]
  {policy : RootPolicy Db D} {hash : Bytes → D} {noRoot : D}
  {candidate : RootWitness Db D} {obj : Object Db D Bytes}

def Object.fetch (o : Object Db D Bytes) : RootFetch Db D Bytes :=
  ⟨o.witness.ref.db, o.witness.ref.through, o.witness.ref.chain, o.bytes, some o.witness.ref⟩

abbrev RootDisk (Db D Bytes : Type) :=
  Option (RootRef Db D) × (RootRef Db D → Option (Object Db D Bytes))

def lookup (disk : RootDisk Db D Bytes) (key : RootRef Db D) : Option (RootFetch Db D Bytes) :=
  (select disk key key).map Object.fetch

/-- The selected object supplies both the evidence checked at completion
and the bytes passed to the partial consumer. -/
def Opens (disk : RootDisk Db D Bytes) (p : RootPolicy Db D) (digest : Bytes → D)
    (sentinel : D) (request : RootWitness Db D) (decode : Bytes → Option Image)
    (image : Image) : Prop :=
  ∃ o, select disk request.ref request.ref = some o ∧
    RootWitness.Completed p digest sentinel request o.witness o.loss o.fetch ∧
    decode o.bytes = some image

theorem materialized {disk : RootDisk Db D Bytes} {decode : Bytes → Option Image} {image : Image}
    (opened : Opens disk policy hash noRoot candidate decode image) :
    candidate.ref.Materialized hash noRoot disk.1 (lookup disk) decode image := by
  obtain ⟨o, found, complete, read⟩ := opened
  exact ⟨((selected_iff _ _ _ _).mp found).1, o.fetch,
    by simp [lookup, found], complete.matched, read⟩

/-- What the resolver of stored roots has checked before any consumer decode.
The disk pointer is the consumer's selection projected to a full reference.
Db stands for the original database, including cell, domain, pool and id.
The selected object supplies its own evidence and loss wrapper. -/
structure Transfer (disk : RootDisk Db D Bytes) (policy : RootPolicy Db D)
    (hash : Bytes → D) (noRoot : D) (candidate : RootWitness Db D)
    (obj : Object Db D Bytes) : Prop where
  selected : select disk candidate.ref candidate.ref = some obj
  completed : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch

variable {disk : RootDisk Db D Bytes}

theorem Transfer.lookup_exact (h : Transfer disk policy hash noRoot candidate obj) :
    lookup disk candidate.ref = some obj.fetch ∧ obj.witness.ref = candidate.ref ∧
      hash obj.bytes = candidate.ref.root := by
  obtain ⟨_, _, digest, _, _, basis⟩ := RootRef.matches_exact h.completed.matched
  exact ⟨by simp [lookup, h.selected], Option.some.inj basis, digest⟩

theorem Transfer.opened (h : Transfer disk policy hash noRoot candidate obj)
    {decode : Bytes → Option Image} {image : Image} (read : decode obj.bytes = some image) :
    Opens disk policy hash noRoot candidate decode image :=
  ⟨obj, h.selected, h.completed, read⟩

/-- On one receiver snapshot, changing the reader cannot change the
selected object. No digest injectivity or equality of witnesses across
different snapshots is needed. -/
theorem Transfer.read_iff (h : Transfer disk policy hash noRoot candidate obj)
    {decode : Bytes → Option Image} {image : Image} :
    Opens disk policy hash noRoot candidate decode image ↔ decode obj.bytes = some image := by
  constructor
  · rintro ⟨other, found, _, read⟩
    have same : other = obj := Option.some.inj (found.symm.trans h.selected)
    subst other
    exact read
  · exact h.opened

/-- A durable write and publication do not require a successful decoder.
The caller supplies the legal publication opportunity and storage barrier. -/
theorem synced_transfer (s : RootRef Db D → Option (Object Db D Bytes))
    (earlier later pending : List (RootRef Db D × Object Db D Bytes))
    (kept : ∀ e ∈ later, e.1 ≠ obj.witness.ref)
    (request : candidate.Checked policy) (named : candidate.ref.root ≠ noRoot)
    (stored : obj.witness.Checked policy) (loss : policy.ValidLoss obj.loss)
    (digest : hash obj.bytes = obj.witness.ref.root) (same : obj.witness.ref = candidate.ref) :
    let writes := earlier ++ [(obj.witness.ref, obj)] ++ later
    let disk := publish (syncWrites s (writes ++ pending) writes.length) obj.witness.ref
    Transfer disk policy hash noRoot candidate obj := by
  intro writes disk
  have found : select disk candidate.ref candidate.ref = some obj := by
    rw [← same]
    have held := synced_value s obj.witness.ref obj earlier later pending kept
    apply (selected_iff _ _ _ _).mpr
    refine ⟨?_, rfl, held⟩
    change (syncWrites s (writes ++ pending) writes.length obj.witness.ref).map
      (fun _ => obj.witness.ref) = some obj.witness.ref
    unfold writes
    rw [held] <;> rfl
  exact ⟨found, request, named, rfl, stored, loss, rfl, rfl, rfl, digest, same⟩

/-- No lookup or equality of the two signatures is supplied. The consumer
still owns decoding the actual written bytes, including any dependencies.
The last durable write binds the receiver even if a pending write to the
same key was lost. For immutable storage the writer must have authority to
create this key or repeat the same content. -/
theorem synced_open (s : RootRef Db D → Option (Object Db D Bytes))
    (earlier later pending : List (RootRef Db D × Object Db D Bytes))
    (kept : ∀ e ∈ later, e.1 ≠ obj.witness.ref)
    (request : candidate.Checked policy) (named : candidate.ref.root ≠ noRoot)
    (stored : obj.witness.Checked policy) (loss : policy.ValidLoss obj.loss)
    (digest : hash obj.bytes = obj.witness.ref.root) (same : obj.witness.ref = candidate.ref)
    {decode : Bytes → Option Image} {image : Image} (read : decode obj.bytes = some image) :
    let writes := earlier ++ [(obj.witness.ref, obj)] ++ later
    let disk := publish (syncWrites s (writes ++ pending) writes.length) obj.witness.ref
    select disk candidate.ref candidate.ref = some obj ∧
      Opens disk policy hash noRoot candidate decode image := by
  have h := synced_transfer s earlier later pending kept request named stored loss digest same
  exact ⟨h.selected, h.opened read⟩

/-- Even a well-formed pointer is insufficient after loss of its object.
A mismatched stored frontier or different digest stops before opening.
These are failures of this selection, not evidence of an absent record. -/
theorem stopped (disk : RootDisk Db D Bytes) (decode : Bytes → Option Image) (image : Image)
    (bad : disk.1 ≠ some candidate.ref ∨ disk.2 candidate.ref = none ∨
      ∀ o, disk.2 candidate.ref = some o →
        o.witness.ref ≠ candidate.ref ∨ hash o.bytes ≠ candidate.ref.root ∨ decode o.bytes = none) :
    ¬ Opens disk policy hash noRoot candidate decode image := by
  rintro ⟨o, found, complete, read⟩
  obtain ⟨published, _, held⟩ := (selected_iff _ _ _ _).mp found
  obtain ⟨_, _, digest, _, _, basis⟩ := RootRef.matches_exact complete.matched
  rcases bad with stale | missing | wrong
  · exact stale published
  · rw [missing] at held
    contradiction
  · rcases wrong o held with key | bytes | blocked
    · exact key (Option.some.inj basis)
    · exact bytes digest
    · rw [blocked] at read
      contradiction

/-- Compare the successful opening with three replacements. The first
keeps all objects before pointer publication. The second keeps the pointer
but loses its object. The third returns an object for another reference
under the selected key, even if the two payloads happen to coincide. -/
theorem replacement_controls {disk : RootDisk Db D Bytes}
    {decode : Bytes → Option Image} {image : Image}
    (opened : Opens disk policy hash noRoot candidate decode image)
    (other : Object Db D Bytes) (different : other.witness.ref ≠ candidate.ref) :
    disk.1 = some candidate.ref ∧
    ∀ result, ¬ Opens (none, disk.2) policy hash noRoot candidate decode result ∧
      ¬ Opens (disk.1, fun _ => none) policy hash noRoot candidate decode result ∧
      ¬ Opens (disk.1, write disk.2 candidate.ref other) policy hash noRoot candidate decode result := by
  refine ⟨(materialized opened).1, ?_⟩
  intro result
  refine ⟨stopped _ _ _ (Or.inl (by simp)), stopped _ _ _ (Or.inr (Or.inl rfl)),
    stopped _ _ _ (Or.inr (Or.inr ?_))⟩
  intro returned held
  have eq : other = returned := by simpa [write] using held
  subst returned
  exact Or.inl different

/-- Agreement uses the installed evidence of this request, and the same
selected object as the materialization. No previous writer state is
consulted by Opens. -/
theorem installed_open {K W R X : Type} [DecidableEq K] {H : ChainHash D R} {d0 : D}
    {s t : Sys K W R X} {disk : RootDisk Db D Bytes} {decode : Bytes → Option Image} {image : Image}
    (opened : Opens disk policy hash noRoot candidate decode image)
    (hinj : ChainInjective H) (reach : Reachable H d0 s)
    (installed : candidate.evidence.Installed H d0 s candidate.ref.through candidate.ref.chain)
    (run : Steps H d0 s t) :
    candidate.ref.Materialized hash noRoot disk.1 (lookup disk) decode image ∧
      CheckpointCovers H d0 t candidate.ref.through ∧
      ∀ q, q ≤ candidate.ref.through → candidate.evidence.Retained t q →
        Agree (history t) (history s) q :=
  ⟨materialized opened, (checkpoint_successor hinj reach installed run).2⟩

section Certificate

variable {K W R X : Type} [DecidableEq K] {H : ChainHash D R} {d0 : D}
  {s t : Sys K W R X} {S : Nat} {g : Genesis K W}

/-- Reconnect the receiver to the cut before the suffix. Coverage survives
loss, while present-day agreement requires retention at the requested cut.
The transfer names the cut. The evidence alone proves it. -/
theorem Transfer.checkpoint (_h : Transfer disk policy hash noRoot candidate obj)
    (hinj : ChainInjective H) (reach : Reachable H d0 s)
    (installed : candidate.evidence.Installed H d0 s candidate.ref.through candidate.ref.chain)
    (run : Steps H d0 s t) :
    (Checkpoint.mk candidate.ref.through candidate.ref.chain (history s)
      candidate.evidence).Verified H d0 s ∧
    CheckpointCovers H d0 t candidate.ref.through ∧
    ∀ q, q ≤ candidate.ref.through → candidate.evidence.Retained t q →
      Agree (history t) (history s) q :=
  installed_checkpoint hinj reach installed run

/-- A currently selected transfer supplies the checkpoint for one ideal
member trim after the control suffix. The caller still owns current
registration, retention and authorization. No other member moves. -/
theorem Transfer.trim (h : Transfer disk policy hash noRoot candidate obj)
    (hinj : ChainInjective H) (reach : Reachable H d0 s)
    (installed : candidate.evidence.Installed H d0 s candidate.ref.through candidate.ref.chain)
    (run : Steps H d0 s t) (keep : candidate.evidence.Retained t candidate.ref.through)
    {k : K} {q : Nat} (gen : t.gen S = some g) (member : k ∈ g.members)
    (present : t.Present k S) (covered : q ≤ candidate.ref.through)
    (accepted : q ≤ t.acc k S) (forward : t.trimBase k S ≤ q + 1) :
    lookup disk candidate.ref = some obj.fetch ∧
    (Checkpoint.mk candidate.ref.through candidate.ref.chain (history s)
      candidate.evidence).Verified H d0 t ∧
    Step H d0 t { t with
      trimBase := fun j T => if j = k ∧ T = S then q + 1 else t.trimBase j T,
      now := t.now + 1 } :=
  ⟨h.lookup_exact.1,
    installed_trim hinj reach installed run keep gen member present covered accepted forward⟩

/-- The seal and the checkpoint need not be from the same segment. The
selected root stays available after its segment's keys are gone. -/
theorem Transfer.retire (h : Transfer disk policy hash noRoot candidate obj)
    (inj : ChainInjective H) (reach : Reachable H d0 s)
    (installed : candidate.evidence.Installed H d0 s candidate.ref.through candidate.ref.chain)
    (run : Steps H d0 s t) (keep : candidate.evidence.Retained t candidate.ref.through)
    {S : Nat} {sr : SealRec K} (hseal : t.sealed S = some sr)
    (cover : sr.E ≤ candidate.ref.through) :
    Step H d0 t (eraseSegment t S) ∧
    Step H d0 (eraseSegment t S) (removeSegment t S) ∧
    Steps H d0 t (removeSegment t S) ∧
    (∀ p, ¬ SegmentOpenable (eraseSegment t S) S p) ∧
    lookup disk candidate.ref = some obj.fetch ∧
    CheckpointCovers H d0 (removeSegment t S) candidate.ref.through ∧
    Agree (history (removeSegment t S)) (history s) candidate.ref.through := by
  obtain ⟨erase, drop, steps, closed, covers, agree⟩ :=
    retire_installed inj reach installed run keep hseal cover
  exact ⟨erase, drop, steps, closed, h.lookup_exact.1, covers, agree⟩

end Certificate

/-- At another register generation, recheck both the selected reference
and custody. The generation indexes an external observation, never a field
of the wire reference. A new basis for the same key needs its own checks. -/
theorem Transfer.recheck (h : Transfer disk policy hash noRoot candidate obj)
    (atGeneration : Nat → RootDisk Db D Bytes) (generation : Nat)
    {next : RootWitness Db D} (same : next.ref = candidate.ref) (valid : next.Checked policy) :
    Transfer (atGeneration generation) policy hash noRoot next obj ↔
      (atGeneration generation).1 = some candidate.ref ∧
      (atGeneration generation).2 candidate.ref = some obj := by
  constructor
  · intro current
    obtain ⟨pointer, _, held⟩ := (selected_iff _ _ _ _).mp current.selected
    rw [same] at pointer held
    exact ⟨pointer, held⟩
  · rintro ⟨pointer, held⟩
    refine ⟨?_, h.completed.rewitness same valid⟩
    rw [same]
    exact (selected_iff _ _ _ _).mpr ⟨pointer, rfl, held⟩

/-- A bare end can have an installed fence. It cannot satisfy a transfer,
even with a populated store. A stale selection fails independently. -/
theorem no_transfer (bad : candidate.ref.root = noRoot ∨ disk.1 ≠ some candidate.ref) :
    ¬ Transfer disk policy hash noRoot candidate obj := by
  intro h
  rcases bad with bare | stale
  · exact h.completed.2.1 bare
  · exact stale ((selected_iff _ _ _ _).mp h.selected).1

/-- Keeping the returned bytes and replacing only the request's original
pool (or any other field of the database reference), marker, position, chain or digest fails. -/
theorem Transfer.reject_scope (h : Transfer disk policy hash noRoot candidate obj)
    {other : RootWitness Db D} (changed : other.ref.db ≠ candidate.ref.db ∨
      other.ref.lastMasking ≠ candidate.ref.lastMasking ∨ other.ref.through ≠ candidate.ref.through ∨
      other.ref.chain ≠ candidate.ref.chain ∨ other.ref.root ≠ candidate.ref.root) :
    ¬ RootWitness.Completed policy hash noRoot other obj.witness obj.loss obj.fetch := by
  apply h.completed.reject_swap
  intro same
  rw [same] at changed
  simp at changed

/-- Two observations can select independently checked bases, even with
different loss wrappers. Only binding on these two reference encodings is
needed. Equal encodings do not determine the availability of dependencies. -/
theorem Transfer.replacement (h : Transfer disk policy hash noRoot candidate obj)
    {later : RootDisk Db D Bytes} {next : RootWitness Db D} {other : Object Db D Bytes}
    (fresh : Transfer later policy hash noRoot next other)
    (same : next.ref = candidate.ref)
    (binding : hash other.bytes = hash obj.bytes → other.bytes = obj.bytes) :
    other.witness.ref = obj.witness.ref ∧ other.bytes = obj.bytes ∧
      RootWitness.Completed policy hash noRoot candidate other.witness other.loss other.fetch := by
  obtain ⟨_, first, left⟩ := h.lookup_exact
  obtain ⟨_, second, right⟩ := fresh.lookup_exact
  rw [same] at second right
  exact ⟨second.trans first.symm, binding (right.trans left.symm),
    fresh.completed.rewitness same.symm h.completed.1⟩

/-- Identical custody and a still valid completion, but the latest
register projection selects another reference. Even a prior successful
decode cannot make this object selectable under its old key. -/
theorem Transfer.superseded (h : Transfer disk policy hash noRoot candidate obj)
    (winner : RootRef Db D) (changed : winner ≠ candidate.ref) :
    disk.2 candidate.ref = some obj ∧
    RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch ∧
    lookup (some winner, disk.2) candidate.ref = none ∧
    ∀ (decode : Bytes → Option Image) (image : Image),
      ¬ Opens (some winner, disk.2) policy hash noRoot candidate decode image := by
  have stale : (some winner, disk.2).1 ≠ some candidate.ref :=
    fun eq => changed (Option.some.inj eq)
  exact ⟨((selected_iff _ _ _ _).mp h.selected).2.2, h.completed,
    by simp [lookup, select, changed], fun decode image => stopped _ decode image (.inl stale)⟩

end Custody

section Barrier

variable {K V : Type} [DecidableEq K]

def barrier (s : K → Option V) (k : K) (v : V)
    (before after pending : List (K × V)) : K → Option V :=
  let landed := before ++ [(k, v)] ++ after
  syncWrites s (landed ++ pending) landed.length

theorem delivered_barrier (s : K → Option V) (k : K) (v : V)
    (before after pending : List (K × V)) (kept : ∀ e ∈ after, e.1 ≠ k)
    (keys : List K) :
    receiveMany (barrier s k v before after pending) keys k =
      if k ∈ keys then some v else none := by
  unfold receiveMany
  rw [show barrier s k v before after pending k = some v from
    synced_value s k v before after pending kept]

/-- Successive durable cuts, with a crash discarding the first pending tail.
A second upload may change the witness even at the same name. The old
entry is guaranteed to remain only off the second write footprint. -/
theorem successive (s : K → Option V) (a b : K) (x y : V)
    (before between after pending₁ pending₂ : List (K × V))
    (kept : ∀ e ∈ after, e.1 ≠ b) :
    let first := barrier s a x before [] pending₁
    let second := barrier first b y between after pending₂
    first a = some x ∧ second b = some y ∧
      (a ≠ b → (∀ e ∈ between ++ after, e.1 ≠ a) → second a = some x) := by
  intro first second
  have one : first a = some x := synced_value s a x before [] pending₁ (by simp)
  refine ⟨one, synced_value first b y between after pending₂ kept, ?_⟩
  intro distinct retained
  have avoid : ∀ e ∈ between ++ [(b, y)] ++ after, e.1 ≠ a := by
    intro e mem
    simp only [List.mem_append, List.mem_singleton] at mem
    rcases mem with (early | rfl) | late
    · exact retained e (List.mem_append.mpr (.inl early))
    · exact Ne.symm distinct
    · exact retained e (List.mem_append.mpr (.inr late))
  unfold second barrier
  unfold syncWrites
  rw [List.take_left, unchanged a _ avoid, one]

end Barrier

section Delivered

variable {Db D V : Type} [DecidableEq Db] [DecidableEq D]
  {policy : RootPolicy Db D} {hash : V → D} {noRoot : D}
  {candidate : RootWitness Db D} {obj : Object Db D V}

/-- Fix the completed object checks and the last durable write. On a
fresh receiver the two remaining requirements are independent: the
current register must select this reference and the transfer must
include it. No result from the interrupted publisher is consumed. -/
theorem delivered_iff (winner : Option (RootRef Db D)) (keys : List (RootRef Db D))
    (durable : RootRef Db D → Option (Object Db D V))
    (held : durable candidate.ref = some obj)
    (completed : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch) :
    Transfer (winner, receiveMany durable keys) policy hash noRoot candidate obj ↔
      winner = some candidate.ref ∧ candidate.ref ∈ keys := by
  constructor
  · intro transfer
    obtain ⟨selected, _, received⟩ := (selected_iff _ _ _ _).mp transfer.selected
    refine ⟨selected, ?_⟩
    apply Classical.byContradiction
    intro absent
    simp [receiveMany, absent] at received
  · rintro ⟨winnerEq, delivered⟩
    exact ⟨(selected_iff _ _ _ _).mpr
      ⟨winnerEq, rfl, by simp [receiveMany, delivered, held]⟩, completed⟩

def receiver (winner : Option (RootRef Db D))
    (durable : RootRef Db D → Option (Object Db D V))
    (keys : List (RootRef Db D)) : RootDisk Db D V :=
  (winner, receiveMany durable keys)

/-- Selection is supplied by the independent register observation.
Neither a disk lookup nor a completed request is a premise. -/
theorem uploaded_transfer (winner : Option (RootRef Db D)) (keys : List (RootRef Db D))
    (s : RootRef Db D → Option (Object Db D V))
    (before after pending : List (RootRef Db D × Object Db D V))
    (kept : ∀ e ∈ after, e.1 ≠ obj.witness.ref)
    (request : candidate.Checked policy) (named : candidate.ref.root ≠ noRoot)
    (stored : obj.witness.Checked policy) (loss : policy.ValidLoss obj.loss)
    (digest : hash obj.bytes = obj.witness.ref.root) (same : obj.witness.ref = candidate.ref) :
    Transfer (receiver winner (barrier s obj.witness.ref obj before after pending) keys)
        policy hash noRoot candidate obj ↔
      winner = some candidate.ref ∧ candidate.ref ∈ keys := by
  have held : barrier s obj.witness.ref obj before after pending candidate.ref = some obj := by
    rw [← same]
    exact synced_value s obj.witness.ref obj before after pending kept
  exact delivered_iff winner keys _ held
    ⟨request, named, rfl, stored, loss, rfl, rfl, rfl, digest, same⟩

/-- Absence at the durable name defeats even a complete copy attempt.
This applies to a lost name with an unchanged pointer and to a write
which was still pending at the crash. -/
theorem missing_name (winner : Option (RootRef Db D)) (keys : List (RootRef Db D))
    (s : RootRef Db D → Option (Object Db D V)) (missing : s candidate.ref = none) :
    lookup (receiver winner s keys) candidate.ref = none ∧
      ∀ o, ¬ Transfer (receiver winner s keys) policy hash noRoot candidate o := by
  have empty : lookup (receiver winner s keys) candidate.ref = none := by
    by_cases win : winner = some candidate.ref <;>
      simp [lookup, receiver, select, receive, receiveMany, win, missing]
  refine ⟨empty, ?_⟩
  intro o h
  have found := h.lookup_exact.1
  rw [empty] at found
  contradiction

theorem pending_only (s : RootRef Db D → Option (Object Db D V))
    (missing : s candidate.ref = none) (pending : List (RootRef Db D × Object Db D V)) :
    let durable := syncWrites s ((candidate.ref, obj) :: pending) 0
    ∀ o, ¬ Transfer (receiver (some candidate.ref) durable [candidate.ref])
      policy hash noRoot candidate o :=
  (missing_name (candidate := candidate) (policy := policy) (hash := hash) (noRoot := noRoot) (some candidate.ref) [candidate.ref] s missing).2

end Delivered

end RTDB.Log.RootStore
