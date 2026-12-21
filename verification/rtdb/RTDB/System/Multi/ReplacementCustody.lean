import Logkeeper.HistoryReclamation
import Logkeeper.PublishedCustody
import RTDB.System.Multi.RootPublication
import RTDB.System.Multi.HistoryReclamation

/-!
See spec/reclamation.allium and dev/architecture/reclamation.md.

Custody of a replacement checkpoint through the sealed end of its
predecessor, derived from the actual RTDB publication.

The publication is `RootPublication.Publication`: one plan whose tables,
publish and cover positions were written by the writer, whose evidence is
installed at the keeper state that reached the plan, and whose register
slot was observed to elect the written catalog. Nothing below asks the
caller for a checkpoint, a winner, an installed relation or a page pin.

The keeper side is the receiver of `Logkeeper.Composition.Published`. Its
pointer is the independent register observation and its keys are the
completed deliveries. A `Custody` is the conjunction of a selected,
completed transfer of the publication's own reference and the keeper's
retention of the publication's own evidence at the state the retirement
runs on. `Custody.retire` feeds it to `HistoryReclamation.Again.custody`,
the only route that retires a sealed predecessor whose positions the
reader census has not released.

Separators. An upload whose reference the register does not select, a
selected reference whose durable name is missing, and a stale citation
whose cut stops below the sealed end each fail. The stale citation fails
twice: it cannot cover the end, and the end-guarded retirement would erase
a position the census still needs.

Key destruction, complete erasure and third copies stay distinct:
key deletion leaves every member's bytes, segment removal then drops the
slot, and members other than the two trimmed ones keep their copies.
Custody of the replacement itself ends only when the register selects
another reference, never because of a keeper deletion.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.ReplacementCustody

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open _root_.Logkeeper.Composition.Published
open RecoveredImage RootPublication

noncomputable section

variable {W B D X V A : Type} {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {src : Source B V A} {store : Store A D} {i : Nat} {p : Plan} {image : Image A}
  {ref : RootRef Nat D}

/-! ## Installed evidence -/

/-- A verified checkpoint is installed at its own cut and chain. The
writer case keeps its loss bound, the fence case its seal. -/
theorem installedOf {s : Sys Nat W B X} {c : _root_.Logkeeper.Ideal.Checkpoint D B}
    (verified : c.Verified H d0 s) :
    c.evidence.Installed H d0 s c.through c.chain := by
  have evidence := verified.2
  cases kind : c.evidence with
  | committed S batch =>
    rw [kind] at evidence
    obtain ⟨len, bound, digest, signed, retained⟩ := evidence
    rw [← len, ← digest]
    exact .writer S batch signed (len.symm ▸ bound) (len.symm ▸ retained)
  | sealed S =>
    rw [kind] at evidence
    obtain ⟨sr, present, len, digest⟩ := evidence
    rw [← digest, ← len]
    exact .fence S sr present

/-- An installed fence of `P` names exactly the end of `P`'s seal. -/
theorem fenceEnd {s : Sys Nat W B X} {e : Evidence D} {n P : Nat} {chain : D}
    {sr : SealRec Nat} (installed : e.Installed H d0 s n chain) (kind : e = .sealed P)
    (hs : s.sealed P = some sr) : sr.E = n := by
  cases installed with
  | writer S batch _ _ _ => cases kind
  | fence S other present =>
    cases kind
    rw [hs] at present
    cases present
    rfl

/-! ## The keeper request of the publication -/

/-- The publication's own reference with the evidence it installed. The
masking base is the keeper's checked request field. -/
def candidate (x : Publication line src store i p image ref) (m : Nat) : RootWitness Nat D :=
  ⟨ref, x.evidence, m⟩

theorem through_eq (x : Publication line src store i p image ref) : ref.through = p.id.through :=
  congrArg RootRef.through x.emitted

theorem installed (x : Publication line src store i p image ref) (m : Nat) :
    (candidate x m).evidence.Installed H d0 (states i) (candidate x m).ref.through
      (candidate x m).ref.chain := by
  show x.evidence.Installed H d0 (states i) ref.through ref.chain
  rw [through_eq x]
  exact x.installed

/-- When the publication's evidence is the fence of the predecessor, its
cut is the sealed end. No coverage premise remains. -/
theorem coverFence (x : Publication line src store i p image ref) {P : Nat} {sr : SealRec Nat}
    (kind : x.evidence = .sealed P) (hs : (states i).sealed P = some sr) :
    sr.E = p.id.through :=
  fenceEnd x.installed kind hs

/-- A fence is retained at every later state. -/
theorem retainedFence {e : Evidence D} {P : Nat} (kind : e = .sealed P) (t : Sys Nat W B X)
    (q : Nat) : e.Retained t q := by
  subst kind
  exact True.intro

/-- A writer batch is retained while its segment declares no loss. -/
theorem retainedUnlost {e : Evidence D} {S : Nat} {batch : BatchSeal D}
    (kind : e = .committed S batch) {t : Sys Nat W B X} (intact : t.lost S = none) (q : Nat) :
    e.Retained t q := by
  subst kind
  show ∀ L, t.lost S = some L → q ≤ L.through
  intro L lost
  rw [intact] at lost
  cases lost

/-! ## Custody -/

variable [DecidableEq D]

/-- Installed and retained custody of the publication at keeper state `t`.
The transfer is the keeper's receiver judgment, the retention is the
keeper's own loss history, and the serving facts come from the RTDB
publication itself. -/
structure Custody (x : Publication line src store i p image ref)
    (disk : RootDisk Nat D (Header D)) (obj : Object Nat D (Header D)) (m : Nat)
    (t : Sys Nat W B X) : Prop where
  transfer : Transfer disk store.policy store.hash store.noRoot (candidate x m) obj
  retained : x.evidence.Retained t ref.through

/-- Build custody from the receiver: the register observation selects the
publication's reference, the delivery completed, and the durable name
holds an object whose completion the keeper checked. -/
theorem custody (x : Publication line src store i p image ref) (m : Nat)
    (durable : RootRef Nat D → Option (Object Nat D (Header D))) (keys : List (RootRef Nat D))
    (obj : Object Nat D (Header D)) (held : durable ref = some obj)
    (completed : RootWitness.Completed store.policy store.hash store.noRoot (candidate x m)
      obj.witness obj.loss obj.fetch)
    (delivered : ref ∈ keys) {t : Sys Nat W B X} (retained : x.evidence.Retained t ref.through) :
    Custody x (receiver (some ref) durable keys) obj m t :=
  ⟨(_root_.Logkeeper.InterruptedRecovery.transfer_iff (candidate := candidate x m)
      (some ref) keys durable held completed).mpr ⟨rfl, delivered⟩, retained⟩

variable {disk : RootDisk Nat D (Header D)}
  {obj : Object Nat D (Header D)} {m : Nat}

/-- Pin and basis correspondence. The object the keeper holds is the
RTDB header of the publication, and its catalog is the register winner. -/
theorem Custody.basis {x : Publication line src store i p image ref} {t : Sys Nat W B X}
    (c : Custody x disk obj m t) (binding : Binding store) (valid : store.validHeader obj.bytes) :
    obj.witness.ref = ref ∧
    obj.bytes = RecoveredImage.header store image p.id.through x.frontier ref.lastMasking ∧
    (store.register src.db p.id.through).winner = some obj.bytes.catalog := by
  obtain ⟨_, same, digest⟩ := c.transfer.lookup_exact
  have root : ref.root =
      store.hash (RecoveredImage.header store image p.id.through x.frontier ref.lastMasking) :=
    congrArg RootRef.root x.emitted
  have bytes := binding.header valid x.canonical (digest.trans root)
  refine ⟨same, bytes, ?_⟩
  rw [bytes]
  exact (published x).won

section

omit [DecidableEq D]

/-- Every live RTDB reader of the reference sees the elected material and
receipts, independently of the keeper's state. -/
theorem served (x : Publication line src store i p image ref) (binding : Binding store)
    (read : Opened store ref) : read.view = (image.material, directory image.receipts) :=
  (published x).opened binding read

/-- The winning catalog is protected by the register's elected winner,
the projection of the published root set (`RootSet.published`, read by
`rank_root_objects` as `is_published`), so no partial RTDB sweep at any
cut removes its pages. No native pin is used: production ranks roots with
an empty `pinned_roots`. -/
theorem winnerProtected (x : Publication line src store i p image ref) (cut : Nat)
    (visited : D → Prop) :
    (HistoryReclamation.during store src.db cut visited).pages (store.digest (writePages image)) =
      store.pages (store.digest (writePages image)) :=
  HistoryReclamation.shared (Or.inl (published x).won) visited

/-- Live readers through the RTDB sweep at the replacement's own cut,
interrupted after any set of visited pages, still see the elected
material and receipts. The reader opens on the swept store itself. -/
theorem servedDuring (x : Publication line src store i p image ref) (binding : Binding store)
    (visited : D → Prop)
    (read : Opened (HistoryReclamation.during store src.db p.id.through visited) ref) :
    read.view = (image.material, directory image.receipts) :=
  HistoryReclamation.viewDuring (published x) binding visited read

/-- An earlier catalog, such as an image below the replacement's cut, is
kept by every sweep, complete or interrupted, while any register protects
it. It therefore stays a third copy of the material it carries. -/
theorem protectedKept {d : D} {owner n : Nat} (held : (store.register owner n).protects d)
    (db cut : Nat) (visited : D → Prop) :
    (HistoryReclamation.during store db cut visited).pages d = store.pages d :=
  HistoryReclamation.shared held visited

/-- Model simplification of the page sweep, not of production root
retirement. In this model, once no register protects an earlier catalog
and every surviving lookup citing it is a reference of this database below
the replacement's cut, the sweep at that cut removes its pages; the
replacement's own catalog never meets this condition. Production
`rank_root_objects` (`kernel_step::root_may_retire`) additionally keeps
such a root while any fork, birth, pin or claim holds it, and otherwise
until either a checked replacement selected as newest supersedes it or it
has left the failover window under a covering restore floor. Removal here
is therefore not evidence that the production sweep removed it. -/
theorem supersededCollected (x : Publication line src store i p image ref) {d : D}
    {page : Pages A} (before : store.pages d = some page)
    (old : ∀ r reply, store.lookup r = some reply → reply.fetched.bytes.catalog = d →
      r.db = src.db ∧ r.through < p.id.through)
    (free : ∀ owner n, ¬ (store.register owner n).protects d) :
    (HistoryReclamation.trimmed store src.db p.id.through).pages d = none ∧
    d ≠ store.digest (writePages image) := by
  refine ⟨(HistoryReclamation.old_only before old free).2, fun same => ?_⟩
  apply free src.db p.id.through
  subst same
  exact Or.inl (published x).won

end

/-- What a retirement at a later continuation of the trimmed keeper
consumes (Logkeeper `Again.whole`), all at the publication's own keeper
state: the selected transfer, the installed and retained evidence of the
publication's reference, and that reference's cut. Custody is taken at
the state that reached the plan, never at an earlier trim state. -/
theorem Custody.atPublication {x : Publication line src store i p image ref}
    (c : Custody x disk obj m (states i)) :
    Transfer disk store.policy store.hash store.noRoot (candidate x m) obj ∧
    (candidate x m).evidence.Installed H d0 (states i) (candidate x m).ref.through
      (candidate x m).ref.chain ∧
    (candidate x m).evidence.Retained (states i) (candidate x m).ref.through ∧
    (candidate x m).ref.through = p.id.through :=
  ⟨c.transfer, installed x m, c.retained, through_eq x⟩

/-- Custody at the trims' own end state. When custody first exists at a
later state, as for a settlement published after the trims, use
`Custody.atPublication` with `Again.whole` instead.

Positive construction. Whatever the census floor, and in particular
below the sealed end where the end-guarded retirement is refused, the
predecessor is retired through the installed replacement: key deletion
and segment removal are steps, the replacement is still found by lookup
and covers and agrees with the history through its cut. Key deletion keeps every member's bytes, and
members other than the two trimmed ones keep their copies. -/
theorem Custody.retire (inj : ChainInjective H) {x : Publication line src store i p image ref}
    {T P q floor a b : Nat} {sr : SealRec Nat} {mid last : Sys Nat W B X}
    (c : Custody x disk obj m last)
    (again : _root_.Logkeeper.HistoryReclamation.Again H d0 (states i) T P q floor sr a b mid last)
    (hs : (states i).sealed P = some sr) (cover : sr.E ≤ p.id.through) :
    Step H d0 last (eraseSegment last P) ∧
    Step H d0 (eraseSegment last P) (removeSegment last P) ∧
    lookup disk ref = some obj.fetch ∧
    CheckpointCovers H d0 (removeSegment last P) p.id.through ∧
    Agree (history (removeSegment last P)) (history (states i)) p.id.through ∧
    (∀ j pos, MemberHolds (eraseSegment last P) j P pos ↔ MemberHolds last j P pos) ∧
    (∀ j, j ≠ a → j ≠ b → ∀ pos,
      MemberHolds last j P pos ↔ MemberHolds (states i) j P pos) := by
  have reach := (line.prefixAt i).rooted.syncTrace.reachable
  have through := through_eq x
  have reaches : sr.E ≤ (candidate x m).ref.through := by
    show sr.E ≤ ref.through
    rw [through]
    exact cover
  obtain ⟨erase, drop, found, covers, agree⟩ :=
    again.custody hs c.transfer inj reach (installed x m) c.retained reaches
  have covers' : CheckpointCovers H d0 (removeSegment last P) ref.through := covers
  have agree' : Agree (history (removeSegment last P)) (history (states i)) ref.through := agree
  rw [through] at covers' agree'
  exact ⟨erase, drop, found, covers', agree', fun _ _ => Iff.rfl, again.copies⟩

/-- With the fence of the predecessor as evidence the coverage premise is
derived and retention holds at every state. -/
theorem retireFence (inj : ChainInjective H) {x : Publication line src store i p image ref}
    {T P q floor a b : Nat} {sr : SealRec Nat} {mid last : Sys Nat W B X}
    (transfer : Transfer disk store.policy store.hash store.noRoot (candidate x m) obj)
    (kind : x.evidence = .sealed P)
    (again : _root_.Logkeeper.HistoryReclamation.Again H d0 (states i) T P q floor sr a b mid last)
    (hs : (states i).sealed P = some sr) :
    Step H d0 last (eraseSegment last P) ∧
    Step H d0 (eraseSegment last P) (removeSegment last P) ∧
    lookup disk ref = some obj.fetch ∧
    CheckpointCovers H d0 (removeSegment last P) p.id.through ∧
    Agree (history (removeSegment last P)) (history (states i)) p.id.through ∧
    (∀ j pos, MemberHolds (eraseSegment last P) j P pos ↔ MemberHolds last j P pos) ∧
    (∀ j, j ≠ a → j ≠ b → ∀ pos,
      MemberHolds last j P pos ↔ MemberHolds (states i) j P pos) :=
  Custody.retire (x := x) inj ⟨transfer, retainedFence kind last ref.through⟩ again hs
    (Nat.le_of_eq (coverFence x kind hs))

/-- Lifetime. The keeper's deletion of the predecessor does not touch the
receiver, so custody persists until the register selects another
reference. From then on the old reference is neither found nor opened,
although its durable object and completion remain. -/
theorem Custody.lifetime {x : Publication line src store i p image ref} {t : Sys Nat W B X}
    (c : Custody x disk obj m t) (winner : RootRef Nat D) (changed : winner ≠ ref) :
    disk.2 ref = some obj ∧ lookup (some winner, disk.2) ref = none ∧
    ∀ (Img : Type) (decode : Header D → Option Img) (out : Img),
      ¬ _root_.Logkeeper.Composition.Published.Opens (some winner, disk.2) store.policy
        store.hash store.noRoot (candidate x m) decode out :=
  ⟨(c.transfer.superseded (Image := Unit) winner changed).1,
    (c.transfer.superseded (Image := Unit) winner changed).2.2.1,
    fun Img decode out => (c.transfer.superseded (Image := Img) winner changed).2.2.2 decode out⟩

/-! ## Separators -/

/-- Upload alone. Every completed delivery and durable object is present,
yet a register that selects any other reference admits no transfer. -/
theorem uploadAlone (x : Publication line src store i p image ref) (m : Nat)
    (durable : RootRef Nat D → Option (Object Nat D (Header D))) (keys : List (RootRef Nat D))
    (winner : Option (RootRef Nat D)) (other : winner ≠ some ref) (o : Object Nat D (Header D)) :
    ¬ Transfer (receiver winner durable keys) store.policy store.hash store.noRoot
      (candidate x m) o :=
  _root_.Logkeeper.Composition.Published.no_transfer (.inr other)

/-- Selection alone. The register selects the reference and the request
was delivered, but the durable name is missing. -/
theorem missingName (x : Publication line src store i p image ref) (m : Nat)
    (durable : RootRef Nat D → Option (Object Nat D (Header D))) (keys : List (RootRef Nat D))
    (missing : durable ref = none) (o : Object Nat D (Header D)) :
    ¬ Transfer (receiver (some ref) durable keys) store.policy store.hash store.noRoot
      (candidate x m) o :=
  (_root_.Logkeeper.Composition.Published.missing_name (candidate := candidate x m)
    (policy := store.policy) (hash := store.hash) (noRoot := store.noRoot)
    (some ref) keys durable missing).2 o

/-- Stale citation. An earlier transfer whose cut stops below the sealed
end cannot supply the coverage of `Again.custody`. While the census floor
is below a position the predecessor still serves, the end-guarded
retirement is refused and its key deletion would lose that position. Once
the register selects the replacement, the stale reference is not found. -/
theorem staleCitation {old : RootWitness Nat D} {oldObj : Object Nat D (Header D)}
    (prior : Transfer disk store.policy store.hash store.noRoot old oldObj)
    {T P q floor a b : Nat} {sr : SealRec Nat} {mid last : Sys Nat W B X}
    (again : _root_.Logkeeper.HistoryReclamation.Again H d0 (states i) T P q floor sr a b mid last)
    (hs : (states i).sealed P = some sr) (short : old.ref.through < sr.E)
    {pos : Nat} (above : floor < pos) (within : pos ≤ sr.E)
    (live : SegmentOpenable (states i) P pos) (replacement : ref ≠ old.ref) :
    ¬ sr.E ≤ old.ref.through ∧ ¬ sr.E ≤ q ∧ SegmentOpenable last P pos ∧
    Step H d0 last (eraseSegment last P) ∧ ¬ SegmentOpenable (eraseSegment last P) P pos ∧
    lookup (some ref, disk.2) old.ref = none := by
  obtain ⟨refused, kept, erase, lost⟩ := again.premature hs above within live
  obtain ⟨_, _, gone, _⟩ := prior.superseded (Image := Unit) ref replacement
  exact ⟨Nat.not_le_of_lt short, refused, kept, erase, lost, gone⟩

end
end RTDB.System.Multi.ReplacementCustody
