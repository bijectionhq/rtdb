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
completed deliveries. A `Custody` at timeline state `k` is the
conjunction of a selected, completed transfer of the publication's own
reference, the keeper's retention of the publication's own evidence at
`k`, and `x.j ≤ k`: custody starts only once the publication's cover is
committed. The cover acknowledgement at `k` (`Custody.ack`) and the
keeper run from the installed state `i` to `k` (`Custody.run`) are
derived along the timeline, never supplied.

`Custody.retire` retires a sealed predecessor whose positions the reader
census has not released, at the acknowledged state `k` after its trims,
and returns a `Survival`: Logkeeper's `Again.Whole` at `k`, the lookup of
the publication's reference, agreement with the installed history, and
the cover acknowledgement on the live segment. `Custody.retireOn` derives
the keeper run and the distinction of the live segment from the
predecessor when the trims end on the timeline before the acknowledgement.
`Survival.later` carries unreadability, key destruction, the seal and the
acknowledgement across every later keeper step, crashes and restarts
included; `Survival.readable` keeps every live RTDB reader of the
replacement, during interrupted sweeps too.

Separators. Custody before the cover acknowledgement, an upload whose
reference the register does not select, an object whose catalog is not
the register winner, a selected reference whose durable name is missing,
and a stale citation whose cut stops below the sealed end each fail. The
stale citation fails twice: it cannot cover the end, and the end-guarded
retirement would erase a position the census still needs.

Three retirements stay distinct. Key retirement destroys the key of the
predecessor and leaves the replacement registered, found and protected
(`Survival.keyOnly`); it also leaves every member's bytes, and members
other than the two trimmed ones keep their copies, so it is not complete
erasure. Registration retirement happens only when the register selects
another reference, never because of a keeper deletion; the old object and
its completion stay durable (`Custody.lifetime`, `oldReleased`). Object
retirement of an earlier catalog by a page sweep is conditional on no
register protecting it (`protectedKept`, `supersededCollected`), and
unlists pages without claiming byte absence. A hold vetoes it through any
number of sweeps (`holdVetoes`): only a register change releases it.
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

/-! ## Custody after the cover acknowledgement -/

variable [DecidableEq D]

/-- Installed and retained custody of the publication at timeline state
`k`. Custody exists only from the state at which the cover of the
publication is committed (`acked`): no transfer, lookup or retirement is
taken from the publication before its cover is acknowledged. The
transfer is the keeper's receiver judgment, the retention is the keeper's
own loss history at `k`, and the serving facts come from the RTDB
publication itself. -/
structure Custody (x : Publication line src store i p image ref)
    (disk : RootDisk Nat D (Header D)) (obj : Object Nat D (Header D)) (m k : Nat) : Prop where
  transfer : Transfer disk store.policy store.hash store.noRoot (candidate x m) obj
  acked : x.j ≤ k
  retained : x.evidence.Retained (states k) ref.through

/-- Build custody from the receiver at a state no earlier than the cover
acknowledgement: the register observation selects the publication's
reference, the delivery completed, and the durable name holds an object
whose completion the keeper checked. -/
theorem custody (x : Publication line src store i p image ref) (m : Nat)
    (durable : RootRef Nat D → Option (Object Nat D (Header D))) (keys : List (RootRef Nat D))
    (obj : Object Nat D (Header D)) (held : durable ref = some obj)
    (completed : RootWitness.Completed store.policy store.hash store.noRoot (candidate x m)
      obj.witness obj.loss obj.fetch)
    (delivered : ref ∈ keys) {k : Nat} (acked : x.j ≤ k)
    (retained : x.evidence.Retained (states k) ref.through) :
    Custody x (receiver (some ref) durable keys) obj m k :=
  ⟨(_root_.Logkeeper.InterruptedRecovery.transfer_iff (candidate := candidate x m)
      (some ref) keys durable held completed).mpr ⟨rfl, delivered⟩, acked, retained⟩

variable {disk : RootDisk Nat D (Header D)}
  {obj : Object Nat D (Header D)} {m k : Nat}

/-- The keeper run from the state that installed the publication's
evidence to the custody state, along the timeline. -/
theorem Custody.run {x : Publication line src store i p image ref}
    (c : Custody x disk obj m k) : Steps H d0 (states i) (states k) :=
  (line.interval (Nat.le_trans x.later c.acked)).steps

/-- The cover acknowledgement holds at the custody state. It is the
publication's own commit of `p.endAt` at `x.j`, carried by the keeper's
steps; no separate acknowledgement is supplied. -/
theorem Custody.ack (inj : ChainInjective H) {x : Publication line src store i p image ref}
    (c : Custody x disk obj m k) : Committed (states k) x.segment p.endAt :=
  (line.interval c.acked).steps.keeps_commit inj (line.prefixAt x.j).rooted.syncTrace.reachable
    x.committed

/-- Before the cover acknowledgement there is no custody of the
publication at any timeline state. -/
theorem Custody.early {x : Publication line src store i p image ref} (before : k < x.j) :
    ¬ Custody x disk obj m k :=
  fun c => Nat.not_le_of_lt before c.acked

/-- The object retention of custody. The register selects the
publication's reference and the durable name holds the checked object.
With the predecessor's fence as evidence, `retained` is true in every
state and says nothing about the object; this is the fact that does. -/
theorem Custody.kept {x : Publication line src store i p image ref}
    (c : Custody x disk obj m k) : disk.1 = some ref ∧ disk.2 ref = some obj :=
  let selected :=
    (_root_.Logkeeper.Composition.Published.selected_iff _ _ _ _).mp c.transfer.selected
  ⟨selected.1, selected.2.2⟩

/-- Pin and basis correspondence. The object the keeper holds is the
RTDB header of the publication, and its catalog is the register winner. -/
theorem Custody.basis {x : Publication line src store i p image ref}
    (c : Custody x disk obj m k) (binding : Binding store) (valid : store.validHeader obj.bytes) :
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

/-- Wrong winner. An object whose catalog the register does not elect at
the publication's cut is never in custody, whatever was uploaded or
delivered. -/
theorem wrongWinner (x : Publication line src store i p image ref) (binding : Binding store)
    (valid : store.validHeader obj.bytes)
    (other : (store.register src.db p.id.through).winner ≠ some obj.bytes.catalog) :
    ¬ Custody x disk obj m k :=
  fun c => other (c.basis binding valid).2.2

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

/-- Any finite sequence of RTDB sweeps, each at its own database, cut and
visited set, complete or interrupted. -/
def sweeps (st : Store A D) : List (Nat × Nat × (D → Prop)) → Store A D
  | [] => st
  | (db, cut, visited) :: rest => sweeps (HistoryReclamation.during st db cut visited) rest

/-- A hold vetoes object retirement indefinitely. Sweeps keep the
register, so a catalog a register protects keeps its pages through every
finite sequence of sweeps. Nothing expires by silence: release is a
change of the register, never the passage of sweeps. -/
theorem holdVetoes {d : D} {owner n : Nat} (st : Store A D)
    (held : (st.register owner n).protects d) (plan : List (Nat × Nat × (D → Prop))) :
    (sweeps st plan).pages d = st.pages d := by
  induction plan generalizing st with
  | nil => rfl
  | cons step rest ih =>
    obtain ⟨db, cut, visited⟩ := step
    exact (ih (HistoryReclamation.during st db cut visited) held).trans
      (HistoryReclamation.shared held visited)

/-- Model simplification of the page sweep, not of production root
retirement. In this model, once no register protects an earlier catalog
and every surviving lookup citing it is a reference of this database below
the replacement's cut, the sweep at that cut unlists its pages from the
model's page map; the replacement's own catalog never meets this
condition. Unlisting is unreachability, not byte absence: nothing here
says the backing object's bytes are gone. Production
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

/-- What a retirement after custody consumes, all at the acknowledged
custody state `k`: the selected transfer, the evidence installed at the
publication's state `i` with the keeper run from `i` to `k`, its retention
at `k`, the cover acknowledgement at `k`, and the reference's cut. -/
theorem Custody.atAck (inj : ChainInjective H) {x : Publication line src store i p image ref}
    (c : Custody x disk obj m k) :
    Transfer disk store.policy store.hash store.noRoot (candidate x m) obj ∧
    (candidate x m).evidence.Installed H d0 (states i) (candidate x m).ref.through
      (candidate x m).ref.chain ∧
    Steps H d0 (states i) (states k) ∧
    (candidate x m).evidence.Retained (states k) (candidate x m).ref.through ∧
    Committed (states k) x.segment p.endAt ∧
    (candidate x m).ref.through = p.id.through :=
  ⟨c.transfer, installed x m, c.run, c.retained, c.ack inj, through_eq x⟩

/-! ## Retirement at the acknowledged state, and what survives it -/

/-- Whole retirement of the sealed predecessor `P` at the custody state
`k`, with what it keeps. `whole` is Logkeeper's `Again.Whole` at `k`
(erase and drop steps, unreadable, key destroyed, slot dropped, member
bytes kept, irreversible, frozen at the seal, covered and agreeing through
the replacement's cut, every other segment untouched). `found` is the
lookup of the publication's own reference, `agreeInstalled` the agreement
with the history at the publication's installed state, and `ack` the
cover acknowledgement at `k` on the live segment, which is not `P`, and
`reaches` the replacement's cut at or beyond the sealed end. -/
structure Survival (x : Publication line src store i p image ref)
    (disk : RootDisk Nat D (Header D)) (obj : Object Nat D (Header D)) (k P : Nat)
    (sr : SealRec Nat) : Prop where
  whole : _root_.Logkeeper.HistoryReclamation.Again.Whole H d0 (states k) P sr p.id.through
  found : lookup disk ref = some obj.fetch
  agreeInstalled : Agree (history (removeSegment (states k) P)) (history (states i)) p.id.through
  ack : Committed (states k) x.segment p.endAt
  distinct : x.segment ≠ P
  reaches : sr.E ≤ p.id.through

/-- Positive construction. After the trims of `P` (`again`, ending at
`last`) and any keeper run from `last` to the custody state `k`, the
predecessor is retired at `k` through the acknowledged replacement,
whatever the census floor. The seal is carried from the trims to `k`,
the evidence stays installed at `i` and retained at `k`, and nothing is
installed or retained at an earlier trim state. -/
theorem Custody.retire (inj : ChainInjective H) {x : Publication line src store i p image ref}
    {s : Sys Nat W B X} {T P q floor a b : Nat} {sr : SealRec Nat} {mid last : Sys Nat W B X}
    (c : Custody x disk obj m k)
    (again : _root_.Logkeeper.HistoryReclamation.Again H d0 s T P q floor sr a b mid last)
    (hs : s.sealed P = some sr) (later : Steps H d0 last (states k))
    (distinct : x.segment ≠ P) (cover : sr.E ≤ p.id.through) :
    Survival x disk obj k P sr := by
  have reach := (line.prefixAt i).rooted.syncTrace.reachable
  have through := through_eq x
  have reaches : sr.E ≤ (candidate x m).ref.through := by
    show sr.E ≤ ref.through
    rw [through]
    exact cover
  have sealedLast : last.sealed P = some sr := (congrFun again.frame.2.2.2 P).trans hs
  have sealedK : (states k).sealed P = some sr :=
    _root_.Logkeeper.Ideal.Export.steps_keeps_seal inj again.reached later sealedLast
  obtain ⟨erase, drop, steps, _, found, covers, agree⟩ :=
    c.transfer.retire inj reach (installed x m) c.run c.retained sealedK reaches
  have covers' : CheckpointCovers H d0 (removeSegment (states k) P) ref.through := covers
  have agree' : Agree (history (removeSegment (states k) P)) (history (states i)) ref.through :=
    agree
  rw [through] at covers' agree'
  have destroyed : (removeSegment (states k) P).keys P = .deleted := by
    show _root_.Logkeeper.Ideal.upd (states k).keys P .deleted P = .deleted
    exact _root_.Logkeeper.Ideal.upd_same _ _ _
  have slot : (removeSegment (states k) P).dropped P = true := by
    show _root_.Logkeeper.Ideal.upd (states k).dropped P true P = true
    exact _root_.Logkeeper.Ideal.upd_same _ _ _
  exact
    { whole :=
        { sealed := sealedK
          erase := erase
          drop := drop
          steps := steps
          unreadable := fun _ => key_deleted_not_openable destroyed
          destroyed := destroyed
          slot := slot
          bytes := fun _ _ => Iff.rfl
          forever := fun _ run => _root_.Logkeeper.HistoryReclamation.never_openable run destroyed
          frozen := fun v n run held => again.frozen v n ((later.trans steps).trans run) held
          covers := covers'
          agree := fun _ _ _ => rfl
          fixed := rfl
          tail := fun _ other =>
            _root_.Logkeeper.HistoryReclamation.removeSegment_tail (states k) other }
      found := found
      agreeInstalled := agree'
      ack := c.ack inj
      distinct := distinct
      reaches := cover }

/-- The trims end on the timeline at `l`, no later than the cover
acknowledgement. Then the keeper run to `k` and the distinction of the
live segment from `P` are derived: at `x.j` the live segment is hot and
therefore unsealed, while `P` is sealed from the trims on. -/
theorem Custody.retireOn (inj : ChainInjective H) {x : Publication line src store i p image ref}
    {s : Sys Nat W B X} {T P q floor a b l : Nat} {sr : SealRec Nat} {mid : Sys Nat W B X}
    (c : Custody x disk obj m k)
    (again : _root_.Logkeeper.HistoryReclamation.Again H d0 s T P q floor sr a b mid (states l))
    (hs : s.sealed P = some sr) (trimmed : l ≤ x.j) (cover : sr.E ≤ p.id.through) :
    Survival x disk obj k P sr := by
  have toJ : Steps H d0 (states l) (states x.j) := (line.interval trimmed).steps
  have sealedJ : (states x.j).sealed P = some sr :=
    _root_.Logkeeper.Ideal.Export.steps_keeps_seal inj again.reached toJ
      ((congrFun again.frame.2.2.2 P).trans hs)
  have distinct : x.segment ≠ P := by
    intro same
    have ok := (reachable_inv inj (line.prefixAt x.j).rooted.syncTrace.reachable).head_ok
    unfold HeadOk at ok
    rw [x.hot] at ok
    obtain ⟨_, unsealed, _⟩ := ok
    rw [same, sealedJ] at unsealed
    cases unsealed
  exact c.retire inj again hs (line.interval (Nat.le_trans trimmed c.acked)).steps distinct cover

/-- With the fence of the predecessor as evidence, retention holds at
every state and the coverage premise is derived from the installed seal. -/
theorem retireFence (inj : ChainInjective H) {x : Publication line src store i p image ref}
    {s : Sys Nat W B X} {T P q floor a b l : Nat} {sr : SealRec Nat} {mid : Sys Nat W B X}
    (transfer : Transfer disk store.policy store.hash store.noRoot (candidate x m) obj)
    (acked : x.j ≤ k) (kind : x.evidence = .sealed P)
    (again : _root_.Logkeeper.HistoryReclamation.Again H d0 s T P q floor sr a b mid (states l))
    (hs : s.sealed P = some sr) (trimmed : l ≤ i) :
    Survival x disk obj k P sr := by
  have sealedI : (states i).sealed P = some sr :=
    _root_.Logkeeper.Ideal.Export.steps_keeps_seal inj again.reached (line.interval trimmed).steps
      ((congrFun again.frame.2.2.2 P).trans hs)
  exact Custody.retireOn (x := x) inj ⟨transfer, acked, retainedFence kind (states k) ref.through⟩
    again hs (Nat.le_trans trimmed x.later) (Nat.le_of_eq (coverFence x kind sealedI))

/-- The cover acknowledgement survives the retirement: the live segment
keeps its commit of `p.endAt` after `P` is removed. -/
theorem Survival.ackAfter {x : Publication line src store i p image ref} {P : Nat}
    {sr : SealRec Nat} (v : Survival x disk obj k P sr) :
    Committed (removeSegment (states k) P) x.segment p.endAt :=
  ((v.whole.tail x.segment v.distinct).2.1 p.endAt).mpr v.ack

/-- Survival across every later keeper step, including crashes and
restarts: `P` never opens again, its key stays destroyed, its seal stays,
and the cover acknowledgement stays committed. -/
theorem Survival.later (inj : ChainInjective H) {x : Publication line src store i p image ref}
    {P : Nat} {sr : SealRec Nat} (v : Survival x disk obj k P sr) {u : Sys Nat W B X}
    (run : Steps H d0 (removeSegment (states k) P) u) :
    _root_.Logkeeper.HistoryReclamation.Unreadable u P ∧
    _root_.Logkeeper.HistoryReclamation.KeyDestroyed u P ∧
    u.sealed P = some sr ∧ Committed u x.segment p.endAt := by
  have reach := v.whole.steps.reachable (line.prefixAt k).rooted.syncTrace.reachable
  have sealedRemoved : (removeSegment (states k) P).sealed P = some sr := v.whole.sealed
  exact ⟨v.whole.forever u run,
    _root_.Logkeeper.HistoryReclamation.deleted_steps run v.whole.destroyed,
    _root_.Logkeeper.Ideal.Export.steps_keeps_seal inj reach run sealedRemoved,
    run.keeps_commit inj reach v.ackAfter⟩

/-- The replacement stays readable after the retirement: the keeper still
finds the publication's reference, and every live RTDB reader, including
one that opens during a sweep at the replacement's cut interrupted after
any set of visited pages, sees the elected material and receipts, while
`P` opens nowhere. -/
theorem Survival.readable {x : Publication line src store i p image ref} {P : Nat}
    {sr : SealRec Nat} (v : Survival x disk obj k P sr) (binding : Binding store) :
    lookup disk ref = some obj.fetch ∧
    _root_.Logkeeper.HistoryReclamation.Unreadable (removeSegment (states k) P) P ∧
    (∀ read : Opened store ref, read.view = (image.material, directory image.receipts)) ∧
    (∀ (visited : D → Prop)
      (read : Opened (HistoryReclamation.during store src.db p.id.through visited) ref),
        read.view = (image.material, directory image.receipts)) :=
  ⟨v.found, v.whole.unreadable, served x binding, servedDuring x binding⟩

/-! ## Three retirements

Key retirement, registration retirement and object retirement are
distinct. Key retirement (the keeper destroys the key of `P`) leaves the
replacement registered and found. Registration retirement (the register
selects another reference) leaves the replacement's durable object and
its completion, but it is no longer found or opened. Object retirement
(an RTDB page sweep, which unlists pages and claims no byte absence)
never reaches the replacement's catalog while the register elects it. -/

/-- Key retirement does not retire registration or the object. -/
theorem Survival.keyOnly {x : Publication line src store i p image ref} {P : Nat}
    {sr : SealRec Nat} (v : Survival x disk obj k P sr) (cut : Nat) (visited : D → Prop) :
    _root_.Logkeeper.HistoryReclamation.KeyDestroyed (removeSegment (states k) P) P ∧
    lookup disk ref = some obj.fetch ∧
    (HistoryReclamation.during store src.db cut visited).pages (store.digest (writePages image)) =
      store.pages (store.digest (writePages image)) :=
  ⟨v.whole.destroyed, v.found, winnerProtected x cut visited⟩

/-- Registration retirement. The keeper's deletion of the predecessor
does not touch the receiver, so custody persists until the register
selects another reference. From then on the old reference is neither
found nor opened, although its durable object and completion remain. -/
theorem Custody.lifetime {x : Publication line src store i p image ref}
    (c : Custody x disk obj m k) (winner : RootRef Nat D) (changed : winner ≠ ref) :
    disk.2 ref = some obj ∧ lookup (some winner, disk.2) ref = none ∧
    ∀ (Img : Type) (decode : Header D → Option Img) (out : Img),
      ¬ _root_.Logkeeper.Composition.Published.Opens (some winner, disk.2) store.policy
        store.hash store.noRoot (candidate x m) decode out :=
  ⟨(c.transfer.superseded (Image := Unit) winner changed).1,
    (c.transfer.superseded (Image := Unit) winner changed).2.2.1,
    fun Img decode out => (c.transfer.superseded (Image := Img) winner changed).2.2.2 decode out⟩

/-- When an old reference may cease protection. Once the replacement is
in custody after its cover acknowledgement, reaches the sealed end and is
selected, an older reference of a shorter cut is no longer found, yet its
durable object remains: what replaces its coverage is the replacement
(`Survival.whole.covers`), never the old citation. -/
theorem oldReleased {x : Publication line src store i p image ref} {P : Nat}
    {sr : SealRec Nat} (v : Survival x disk obj k P sr) {old : RootWitness Nat D}
    {oldObj : Object Nat D (Header D)}
    (prior : Transfer disk store.policy store.hash store.noRoot old oldObj)
    (replaced : ref ≠ old.ref) :
    lookup (some ref, disk.2) old.ref = none ∧ disk.2 old.ref = some oldObj ∧
    CheckpointCovers H d0 (removeSegment (states k) P) p.id.through ∧ sr.E ≤ p.id.through := by
  obtain ⟨durable, _, gone, _⟩ := prior.superseded (Image := Unit) ref replaced
  exact ⟨gone, durable, v.whole.covers, v.reaches⟩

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
