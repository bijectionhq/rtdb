import RTDB.Cell.FixedAudience
import RTDB.Core.DecidedOnce
import RTDB.Core.History.Time
import RTDB.Erase.ClosedUnits
import RTDB.Erase.HeldCopy
import RTDB.Erase.Physical
import RTDB.Read.Answer
import RTDB.Read.FeedPage
import RTDB.Cell.ReadNode
import RTDB.Reclaim.HoldAdmission
import RTDB.Recovery.Image
import RTDB.System.ErasedStays
import RTDB.System.SuccessorCut

set_option autoImplicit false

/-!
# RTDB.Contract

What RTDB promises to a program that uses it, for a proof outside this repository. Such a proof imports this module
alone and names only `RTDB.Contract`.

* `Database`: a published database keeps the audience and the statement of its birth, and an ended one never returns.
* `Read`: an answer is that of one cut of one log, and holds what was acknowledged before the read of the head.
* `Submit`: one log decides a principal's key once, and remembers the decision until the key's horizon.
* `Archive`: a pinned history is not collected.
* `Erasure`: a copy under a legal hold stands until its release or an erase that wins, and no later step brings it back.
* `RetireScope`: from the decision that retires a unit on, no read returns a row under it and no submit writes one.
* `Failover`: a takeover keeps every decision, and a withdrawn writer acknowledges nothing more.
* `Watch`: a page gives every commit after its cursor, in order, or the reader is told that the cursor expired or was
  undone by a restore.
* `Time`: the times of the commits rise, and a deadline that was witnessed as passed has passed and stays so.
* `Attest`: what a verified statement of an end, an erasure or a recovery point is worth.

**What is hidden.** No statement here names the composed system, the multi-node model or the log service below RTDB.
The state of a model is a private field, and its constructor is private too, so another module holds a
`Submit.Decisions` only from the functions here or as a premise. A change of the model that keeps these statements
breaks no proof over them.

**What is not hidden.** Lean's imports are transitive: this module makes every module below it visible, those of the
log service included, and nothing stops a proof from naming them. A few plain types are other names of the model's own
(`abbrev`), and a definition here can be unfolded. The boundary is a rule for the reader and not one that Lean
enforces.

**What is not said.** These are laws of models. That the shipped program is an instance of them is the matter of the
Verus areas and links that `TRACE.md` names, so a consumer takes it as a premise. The laws of one run of the whole
deployment, a declared loss of acknowledged commits, the catalog, the journal and the publication register of an
archive, and the liveness of any operation have no statement here. `Watch` has no erase: an erase masks changes that a
later page would have shown, and what its reader is told instead is not stated. `Time` does not compare a witnessed time
with the time of a commit. `Attest` takes it as a premise that nobody forges a signature.
-/

namespace RTDB.Contract

/-! ## Database -/

namespace Database

/-- Whom a database admits. A prepared fork is hidden until it is published. -/
abbrev Access := RTDB.Cell.FixedAudience.Access

/-- What a birth records: the access, the statement and the digest of the access that it signs. -/
abbrev Birth := RTDB.Cell.FixedAudience.Born

/-- The databases of one Cell after some run of its operations. `digest` is what a birth signs of an access. -/
structure Registry (digest : Access → Nat) where
  private mk ::
  private world : RTDB.Cell.FixedAudience.World
  private steps : RTDB.Cell.FixedAudience.Steps digest RTDB.Cell.FixedAudience.World.empty world

/-- A Cell before its first birth. -/
def Registry.empty (digest : Access → Nat) : Registry digest :=
  ⟨RTDB.Cell.FixedAudience.World.empty, .refl _⟩

/-- The birth that the Cell records for a database. A destroyed database has none. -/
def Registry.birth {digest : Access → Nat} (registry : Registry digest) (db : Nat) : Option Birth :=
  registry.world.record db

/-- Some run of operations leads from one registry to the other. -/
def Registry.Follows {digest : Access → Nat} (earlier later : Registry digest) : Prop :=
  RTDB.Cell.FixedAudience.Steps digest earlier.world later.world

/-- **Fixed audience.** No operation after its publication shows a database with another audience or statement. -/
theorem a_published_birth_never_changes {digest : Access → Nat} {earlier later : Registry digest}
    (follows : earlier.Follows later) {db : Nat} {birth shown : Birth} (held : earlier.birth db = some birth)
    (published : birth.access ≠ .hidden) (seen : later.birth db = some shown) :
    shown.access = birth.access ∧ shown.statement = birth.statement :=
  RTDB.Cell.FixedAudience.never_changes follows held published seen

/-- **The birth signs the audience.** The access of a published database has the digest that its birth signed. -/
theorem a_birth_signs_its_audience {digest : Access → Nat} (registry : Registry digest) {db : Nat} {birth : Birth}
    (held : registry.birth db = some birth) (published : birth.access ≠ .hidden) :
    birth.signed = digest birth.access :=
  RTDB.Cell.FixedAudience.signed_audience registry.steps held published

/-- The database was destroyed. -/
def Registry.Ended {digest : Access → Nat} (registry : Registry digest) (db : Nat) : Prop := registry.world.spent db

/-- **An end is final.** No later operation gives a destroyed database a birth again. -/
theorem an_ended_database_never_returns {digest : Access → Nat} {earlier later : Registry digest}
    (follows : earlier.Follows later) {db : Nat} (ended : earlier.Ended db) :
    later.birth db = none ∧ later.Ended db := by
  have gone : later.world.spent db := RTDB.Cell.FixedAudience.spent_forever follows ended
  exact ⟨gone.1, gone⟩

end Database

/-! ## Read -/

namespace Read

/-- One stored version of a row, with the times at which it is valid and its rank among the versions of its row. -/
abbrev Event := RTDB.Read.FileReach.Event

/-- SQL's three-valued truth. `none` is unknown. -/
abbrev Truth := RTDB.Query.Relational.Truth

/-- The answer that a read owes: the versions that the table shows at a valid time and a cut and whose predicate is
true. -/
def Owed (table : List Event) (predicate : Event → Truth) (valid cut : Int) (event : Event) : Prop :=
  RTDB.Read.FileReach.Current table event valid cut ∧ RTDB.Query.Relational.admits (predicate event) = true

/- `RTDB.Read.Answer` proves of each physical read that it gives this answer, over the rows of the live files. -/
example (files : List RTDB.Read.FileReach.File) (predicate : Event → Truth) (valid cut : Int) (event : Event) :
    RTDB.Read.Answer.Owed files predicate valid cut event ↔
      Owed (RTDB.Read.FileReach.rowsOf files) predicate valid cut event := Iff.rfl

/-- **A transaction reads its own writes.** It is owed the rows that it wrote, and the committed rows that it did not
touch. -/
theorem a_transaction_reads_its_own_writes {committed own : List Event} {valid cut : Int} (predicate : Event → Truth)
    (later : ∀ b ∈ committed, ∀ o ∈ own, o.iid = b.iid → b.order < o.order) (event : Event) :
    Owed (committed ++ own) predicate valid cut event ↔
      Owed own predicate valid cut event ∨
        (Owed committed predicate valid cut event ∧ ∀ o ∈ own, o.iid = event.iid → ¬ o.Covers valid cut) := by
  unfold Owed
  rw [RTDB.Read.Answer.own_writes_show later event]
  constructor
  · rintro ⟨mine | ⟨held, untouched⟩, kept⟩
    · exact Or.inl ⟨mine, kept⟩
    · exact Or.inr ⟨⟨held, kept⟩, untouched⟩
  · rintro (⟨mine, kept⟩ | ⟨⟨held, kept⟩, untouched⟩)
    · exact ⟨Or.inl mine, kept⟩
    · exact ⟨Or.inr ⟨held, untouched⟩, kept⟩

/-- What a read asks of its cut: at least a position, or exactly one. -/
abbrev Bound := RTDB.Read.ReadNode.Bound

/-- A node that answers reads of `log`, the writer's own or a replica. It may be behind the end of the log. -/
structure Reader {Entry : Type} (log : List Entry) where
  private mk ::
  private node : RTDB.Read.ReadNode.Node Entry
  private follows : RTDB.Read.ReadNode.Follows log node

/-- A reader that has the whole log and shows it through `shown`. -/
def Reader.whole {Entry : Type} (log : List Entry) (shown : Nat) (within : shown ≤ log.length) : Reader log :=
  ⟨⟨log, shown, true, false, false⟩, ⟨⟨[], List.append_nil log⟩, within⟩⟩

/-- What the reader answers, or nothing. `floor` is the first cut that is kept, and `read` is the answer over the
records up to a cut. -/
def Reader.answer {Entry Answer : Type} {log : List Entry} (reader : Reader log) (floor : Nat)
    (read : List Entry → Answer) (bound : Bound) : Option Answer :=
  reader.node.serve floor read bound

variable {Entry Answer : Type} {log : List Entry} {floor : Nat} {read : List Entry → Answer} {answer : Answer}

/-- **One cut.** Every answer is the one over the log up to a kept cut, at or above the cut that the read asks for. -/
theorem an_answer_is_of_one_cut (reader : Reader log) {bound : Bound}
    (served : reader.answer floor read bound = some answer) :
    ∃ cut, bound.required ≤ cut ∧ floor ≤ cut ∧ cut ≤ log.length ∧ answer = read (log.take cut) := by
  obtain ⟨cut, _, enough, kept, within, same⟩ :=
    RTDB.Read.ReadNode.a_read_answers_as_the_writer reader.follows served
  exact ⟨cut, enough, kept, within, same⟩

/-- **An exact read** is answered at the cut that it names. -/
theorem an_exact_read_is_of_its_cut (reader : Reader log) {cut : Nat}
    (served : reader.answer floor read (.exact cut) = some answer) :
    floor ≤ cut ∧ cut ≤ log.length ∧ answer = read (log.take cut) := by
  obtain ⟨found, named, _, kept, within, same⟩ :=
    RTDB.Read.ReadNode.a_read_answers_as_the_writer reader.follows served
  have named : found = cut := named
  subst named
  exact ⟨kept, within, same⟩

/-- **A read of the head sees every commit acknowledged before it was admitted.** The premise `covers` is about the log:
the head that a round returned is at or above each position acknowledged before the round was sent. -/
theorem a_head_read_sees_every_earlier_acknowledgement (reader : Reader log) {acknowledged : Nat → Nat → Prop}
    {admitted sent head : Nat} {bound : Bound} (ordered : admitted ≤ sent)
    (covers : ∀ time position, time < sent → acknowledged time position → position ≤ head)
    (round : bound.required = head) (served : reader.answer floor read bound = some answer) :
    ∃ cut, answer = read (log.take cut) ∧
      ∀ time position, time < admitted → acknowledged time position → position ≤ cut :=
  RTDB.Read.ReadNode.a_head_read_sees_every_earlier_acknowledgement (ackAt := acknowledged) (view := ⟨sent, head⟩)
    ordered covers round reader.follows served

/-- A read that asks for a cut above the end of the log is not answered. -/
theorem a_cut_above_the_log_is_not_answered (reader : Reader log) {bound : Bound}
    (above : log.length < bound.required) : reader.answer floor read bound = none :=
  RTDB.Read.ReadNode.a_token_above_the_log_is_never_answered reader.follows above

end Read

/-! ## Submit -/

namespace Submit

/-- Whether a retry bound has reached a horizon: `Reached horizon bound`. A key without a horizon is never reached. -/
abbrev Reached := RTDB.Core.DecidedOnce.Reached

/-- Whether one retry bound refuses every key that another refuses: `Covers next held`. -/
abbrev Covers := RTDB.Core.DecidedOnce.Covers

/-- The decisions of one branch of a log, at the head its writer holds. `K` is a principal with its key, and `horizon`
says when a key may be forgotten. A key without a horizon is kept. -/
structure Decisions (K : Type) (horizon : K → Option Int) where
  private mk ::
  private state : RTDB.Core.DecidedOnce.State K
  private run : RTDB.Core.DecidedOnce.Run horizon state

variable {K : Type} {horizon : K → Option Int}

/-- The key decided at a position, or nothing for a position that decides none. -/
def Decisions.decided (log : Decisions K horizon) (position : Nat) : Option K := log.state.decided position

/-- The position of the next record. -/
def Decisions.next (log : Decisions K horizon) : Nat := log.state.next

/-- Whether the head still shows the receipt of the decision at a position. -/
def Decisions.Shows (log : Decisions K horizon) (position : Nat) : Prop := log.state.present position

/-- The retry bound that the head has folded. A key whose horizon it has reached is refused. -/
def Decisions.bound (log : Decisions K horizon) : Option Int := log.state.floor

/-- The bound has reached the key's horizon, so a request under it is refused. -/
def Decisions.Expired (log : Decisions K horizon) (key : K) : Prop :=
  Reached (horizon key) log.bound

/-- The log of a new database. It decided nothing itself. -/
def Decisions.born (first : Nat) (bound : Option Int) : Decisions K horizon :=
  ⟨_, RTDB.Core.DecidedOnce.Run.birth first bound⟩

/-- A decision, which the writer takes only for a key without a receipt and before its horizon. -/
def Decisions.submit (log : Decisions K horizon) (key : K)
    (absent : ∀ position, log.Shows position → log.decided position ≠ some key) (live : ¬ log.Expired key) :
    Decisions K horizon :=
  ⟨_, RTDB.Core.DecidedOnce.Run.step log.run (RTDB.Core.DecidedOnce.Step.decide key absent live)⟩

/-- A new head at the same position: a compaction, a restore in place, or the takeover of another writer. It never
lowers the bound, and forgets a receipt only past the horizon of its key. -/
def Decisions.replace (log : Decisions K horizon) (kept : Nat → Prop) (bound : Option Int)
    (covers : Covers bound log.bound)
    (dropped : ∀ position key, log.decided position = some key → log.Shows position → ¬ kept position →
      ∃ planned, Reached (horizon key) planned ∧ Covers log.bound planned) : Decisions K horizon :=
  ⟨_, RTDB.Core.DecidedOnce.Run.step log.run (RTDB.Core.DecidedOnce.Step.install kept bound covers dropped)⟩

/-- **One decision for each key.** However often a request is sent again, one position of the log decides it. -/
theorem one_decision (log : Decisions K horizon) {i j : Nat} {key : K} (first : log.decided i = some key)
    (second : log.decided j = some key) : i = j :=
  log.run.sound.once i j key first second

/-- **A decision is remembered.** Its receipt is shown, or its key is refused from its horizon on. -/
theorem a_decision_is_remembered (log : Decisions K horizon) {position : Nat} {key : K}
    (found : log.decided position = some key) : log.Shows position ∨ log.Expired key :=
  log.run.sound.kept position key found

/-- The same law over the records of a log. `records` reads the decision that a slot carries, and `asked` is the key
that it answered. -/
theorem one_record {V R : Type} (log : Decisions K horizon) (records : V → Option R) (asked : R → K) (slot : Nat → V)
    (length : Nat) (reads : ∀ i, 0 < i → i ≤ length → log.decided i = (records (slot i)).map asked)
    {i j : Nat} {a b : R} (iFirst : 0 < i) (iLast : i ≤ length) (jFirst : 0 < j) (jLast : j ≤ length)
    (atI : records (slot i) = some a) (atJ : records (slot j) = some b) (same : asked a = asked b) : i = j :=
  log.run.one_in records asked slot length reads i j a b iFirst iLast jFirst jLast atI atJ same

/-- A submit decides its key at the next position. -/
theorem a_submit_decides_its_key (log : Decisions K horizon) (key : K)
    (absent : ∀ position, log.Shows position → log.decided position ≠ some key) (live : ¬ log.Expired key) :
    (log.submit key absent live).decided log.next = some key := by
  show (if log.state.next = log.state.next then some key else log.state.decided log.state.next) = some key
  exact ite_eq_left rfl

end Submit

/-! ## Archive -/

namespace Archive

/-- The history that one database keeps, with the pins of those who still read it: a replica, a fork, a backup or an
archive. -/
structure History (Holder : Type) [DecidableEq Holder] where
  private mk ::
  private state : RTDB.Reclaim.HoldAdmission.State Holder
  private reach : RTDB.Reclaim.HoldAdmission.Reachable state

variable {Holder : Type} [DecidableEq Holder]

/-- A history with no pin, of which nothing was collected. -/
def History.empty : History Holder :=
  ⟨RTDB.Reclaim.HoldAdmission.initial, RTDB.Reclaim.HoldAdmission.Reachable.start⟩

/-- The first version that a holder's pin keeps. -/
def History.pinned (history : History Holder) (holder : Holder) : Option Nat := history.state.held holder

/-- Collection deleted this version. -/
def History.Collected (history : History Holder) (version : Nat) : Prop := history.state.deleted version

/-- **A pinned history stands.** No version that a pin covers is collected, whenever the pin was admitted. -/
theorem a_pinned_history_stands (history : History Holder) {holder : Holder} {first version : Nat}
    (pin : history.pinned holder = some first) (covered : first ≤ version) : ¬ history.Collected version :=
  RTDB.Reclaim.HoldAdmission.held_history_stands history.reach holder first version pin covered

end Archive

/-! ## Erasure -/

namespace Erasure

/-- The legal holds of one database, the sources that were erased under them and the copies that they keep. -/
structure Holds where
  private mk ::
  private state : RTDB.Erase.HeldCopy.State
  private born : RTDB.Erase.HeldCopy.Born state
  private kept : RTDB.Erase.HeldCopy.Kept state

/-- A database without a hold. -/
def Holds.none : Holds :=
  ⟨⟨0, [], [], [], [], [], []⟩, by simp [RTDB.Erase.HeldCopy.Born], by simp [RTDB.Erase.HeldCopy.Kept]⟩

/-- Some run of commits, erases, restores and rewrites leads from one state to the other. -/
def Holds.Follows (earlier later : Holds) : Prop := RTDB.Erase.HeldCopy.Run true earlier.state later.state

/-- An erase masked this source, of these people, while the hold was on it. -/
def Holds.ErasedUnder (holds : Holds) (source hold : Nat) (people : List Nat) : Prop :=
  (source, hold, people) ∈ holds.state.erased

/-- The hold was released. -/
def Holds.Released (holds : Holds) (hold : Nat) : Prop := hold ∈ holds.state.released

/-- An erase that wins over holds named this person. -/
def Holds.Overridden (holds : Holds) (person : Nat) : Prop := person ∈ holds.state.won

/-- A copy of this source, of these people, can be read under the hold. -/
def Holds.Readable (holds : Holds) (source hold : Nat) (people : List Nat) : Prop :=
  ∃ copy : RTDB.Erase.HeldCopy.Copy, copy.source = source ∧ copy.hold = hold ∧ copy.people = people ∧
    RTDB.Erase.HeldCopy.Readable true holds.state copy

/-- **No held source is erased without its copy.** -/
theorem an_erased_source_keeps_its_copy (holds : Holds) {source hold : Nat} {people : List Nat}
    (erased : holds.ErasedUnder source hold people) (standing : ¬ holds.Released hold)
    (free : ∀ person ∈ people, ¬ holds.Overridden person) : holds.Readable source hold people :=
  holds.kept source hold people erased ⟨standing, free⟩

/-- **A held copy stands** through every later step, a restore included, until its release or an erase that wins. -/
theorem a_held_copy_stands {earlier later : Holds} (follows : earlier.Follows later) {source hold : Nat}
    {people : List Nat} (reads : earlier.Readable source hold people) (standing : ¬ later.Released hold)
    (free : ∀ person ∈ people, ¬ later.Overridden person) : later.Readable source hold people := by
  obtain ⟨copy, ofSource, underHold, ofPeople, there⟩ := reads
  have still : RTDB.Erase.HeldCopy.Open later.state copy.hold copy.people := by
    rw [underHold, ofPeople]
    exact ⟨standing, free⟩
  obtain ⟨next, same, found⟩ :=
    RTDB.Erase.HeldCopy.a_held_copy_is_readable_until_its_release earlier.born follows there still
  exact ⟨next, same.1.symm.trans ofSource, same.2.1.symm.trans underHold, same.2.2.2.symm.trans ofPeople, found⟩

/-- **A release is final.** No later step makes a copy under the hold readable. -/
theorem a_release_is_final {earlier later : Holds} (follows : earlier.Follows later) {source hold : Nat}
    {people : List Nat} (gone : earlier.Released hold) : ¬ later.Readable source hold people := by
  rintro ⟨copy, _, underHold, _, reads⟩
  exact RTDB.Erase.HeldCopy.a_released_copy_does_not_return follows gone copy underHold reads

/-- **An erase that wins is final.** No later step makes a copy of a source of the person readable. -/
theorem an_erase_that_wins_is_final {earlier later : Holds} (follows : earlier.Follows later) {source hold : Nat}
    {people : List Nat} {person : Nat} (gone : earlier.Overridden person) (among : person ∈ people) :
    ¬ later.Readable source hold people := by
  rintro ⟨copy, _, _, ofPeople, reads⟩
  have within : person ∈ copy.people := by
    rw [ofPeople]
    exact among
  exact RTDB.Erase.HeldCopy.an_erase_that_wins_leaves_no_copy follows gone copy within reads

/-- What is stored: the contents on some medium, those that stand in the clear and the keys that open the others. -/
abbrev Inventory := RTDB.Erase.Physical.Inventory

/-- **An erased content cannot be recovered** once every key that opens it is destroyed and no clear copy is left. Both
are premises here. -/
theorem an_erased_content_is_unrecoverable {Content Key : Type} {inventory : Inventory Content Key} {live : Key → Prop}
    {tainted : Content → Prop} (destroyed : ∀ content key, tainted content → inventory.wraps content key → ¬ live key)
    (drained : ∀ content, tainted content → ¬ inventory.plaintext content) {content : Content}
    (erased : tainted content) : ¬ inventory.recoverable live content :=
  RTDB.Erase.Physical.erasure_complete_unrecoverable destroyed drained erased

end Erasure

/-! ## RetireScope -/

namespace RetireScope

/-- A row with the units that it was written under. -/
structure Row (U V : Type) where
  units : List U
  value : V

/-- One write of a decision: a row or its removal at a key, over a valid time. -/
abbrev Write (K U V : Type) := RTDB.Read.KeyLog.Write K (Row U V)

variable {K U V : Type}

/-- What a decision that retires `scope` takes from every reader: each version that carries one of its units. -/
private def takes [DecidableEq U] (scope : List U) (_ : K) (version : RTDB.Read.VisibleWindow.Version (Row U V)) :
    Bool :=
  version.value.units.any fun unit => decide (unit ∈ scope)

/-- The log with one more record. -/
private def put {R : Type} (log : Nat → R) (length : Nat) (record : R) (position : Nat) : R :=
  if position = length + 1 then record else log position

private theorem put_here {R : Type} (log : Nat → R) (length : Nat) (record : R) :
    put log length record (length + 1) = record := ite_eq_left rfl

/-- What the log erased stays erased under one more record. -/
private theorem still_erased {log : Nat → RTDB.System.RecordEffect.Record K (Row U V)} {length : Nat}
    (record : RTDB.System.RecordEffect.Record K (Row U V)) {key : K}
    {version : RTDB.Read.VisibleWindow.Version (Row U V)}
    (before : RTDB.System.CommittedRead.erased RTDB.System.RecordEffect.Record.takes log key length version = true) :
    RTDB.System.CommittedRead.erased RTDB.System.RecordEffect.Record.takes (put log length record) key (length + 1)
      version = true := by
  have same :
      RTDB.System.CommittedRead.erased RTDB.System.RecordEffect.Record.takes (put log length record) key length =
      RTDB.System.CommittedRead.erased RTDB.System.RecordEffect.Record.takes log key length :=
    RTDB.System.CommittedRead.erased_agrees fun position _ within => by
      have other : ¬ position = length + 1 := by omega
      exact ite_eq_right other
  exact RTDB.System.CommittedRead.erased_mono (Nat.le_succ length) version ((congrFun same version).trans before)

/-- The history of one database, with the units that it retired. -/
structure Scopes (K U V : Type) where
  private mk ::
  private log : Nat → RTDB.System.RecordEffect.Record K (Row U V)
  private length : Nat
  private retired : List U
  private hides : ∀ unit, unit ∈ retired → ∀ (key : K) (version : RTDB.Read.VisibleWindow.Version (Row U V)),
    unit ∈ version.value.units →
      RTDB.System.CommittedRead.erased RTDB.System.RecordEffect.Record.takes log key length version = true

/-- A database that decided nothing. -/
def Scopes.empty : Scopes K U V :=
  ⟨fun _ => .restore 0, 0, [], fun _ member => absurd member List.not_mem_nil⟩

/-- The unit was retired. -/
def Scopes.Retired (scopes : Scopes K U V) (unit : U) : Prop := unit ∈ scopes.retired

/-- The version of the last decision or restore. -/
def Scopes.head (scopes : Scopes K U V) : Nat := scopes.length

private def Scopes.decided [DecidableEq U] (scopes : Scopes K U V) (rows : List (Write K U V)) (scope : List U) :
    Scopes K U V :=
  ⟨put scopes.log scopes.length (.commit rows (takes scope)), scopes.length + 1, scope ++ scopes.retired, by
    intro unit member key version carries
    rcases List.mem_append.mp member with own | older
    · refine RTDB.System.CommittedRead.erased_through (at_ := scopes.length + 1) (Nat.succ_pos _) (Nat.le_refl _) ?_
      rw [put_here]
      exact List.any_eq_true.mpr ⟨unit, carries, decide_eq_true own⟩
    · exact still_erased _ (scopes.hides unit older key version carries)⟩

/-- One decision, which writes `rows` and retires `scope`. Each may be empty. It is refused as a whole if a row carries
a unit that was retired before or that it retires itself. -/
def Scopes.submit [DecidableEq U] (scopes : Scopes K U V) (rows : List (Write K U V)) (scope : List U) :
    Option (Scopes K U V) :=
  if RTDB.Erase.ClosedUnits.admitted (fun unit => decide (unit ∈ scopes.retired))
      ⟨scope, rows.flatMap fun row => row.value.units⟩ = true then
    some (scopes.decided rows scope)
  else none

/-- A restore in place to the version `cap`. -/
def Scopes.restore (scopes : Scopes K U V) (cap : Nat) : Scopes K U V :=
  ⟨put scopes.log scopes.length (.restore cap), scopes.length + 1, scopes.retired,
    fun unit member key version carries => still_erased _ (scopes.hides unit member key version carries)⟩

/-- What a read at a cut returns for a key at an instant of valid time. -/
def Scopes.read [DecidableEq K] (scopes : Scopes K U V) (key : K) (cut : Nat) (valid : Int) : Option (Row U V) :=
  (RTDB.System.RecordEffect.answer (fun _ => false) scopes.log key scopes.length cut valid).map fun version =>
    version.value

/-- Some run of decisions and restores leads from one history to the other. -/
inductive Scopes.Follows [DecidableEq U] : Scopes K U V → Scopes K U V → Prop
  | refl (scopes : Scopes K U V) : Scopes.Follows scopes scopes
  | submit {earlier middle later : Scopes K U V} {rows : List (Write K U V)} {scope : List U}
      (before : Scopes.Follows earlier middle) (step : middle.submit rows scope = some later) :
      Scopes.Follows earlier later
  | restore {earlier middle : Scopes K U V} {cap : Nat} (before : Scopes.Follows earlier middle) :
      Scopes.Follows earlier (middle.restore cap)

/-- **No read returns a row under a retired unit**, at any cut: neither at an earlier one nor after a restore. -/
theorem no_read_returns_a_retired_row [DecidableEq K] (scopes : Scopes K U V) {unit : U} (gone : scopes.Retired unit)
    {key : K} {cut : Nat} {valid : Int} {row : Row U V} (found : scopes.read key cut valid = some row) :
    unit ∉ row.units := by
  intro carries
  unfold Scopes.read at found
  obtain ⟨version, shown, same⟩ := Option.map_eq_some_iff.mp found
  have same : version.value = row := same
  have under : unit ∈ version.value.units := by
    rw [same]
    exact carries
  have visible := (RTDB.System.ErasedStays.shown_is_not_hidden shown).2
  have taken : RTDB.System.CommittedRead.hidden (fun _ => false) RTDB.System.RecordEffect.Record.takes scopes.log key
      scopes.length version = true := Bool.or_eq_true_iff.mpr (Or.inr (scopes.hides unit gone key version under))
  exact absurd (visible.symm.trans taken) Bool.false_ne_true

/-- **No submit writes a row under a retired unit.** The whole decision is refused. -/
theorem no_submit_writes_a_retired_unit [DecidableEq U] (scopes : Scopes K U V) {unit : U}
    (gone : scopes.Retired unit) {rows : List (Write K U V)} {row : Write K U V} (member : row ∈ rows)
    (carries : unit ∈ row.value.units) (scope : List U) : scopes.submit rows scope = none := by
  unfold Scopes.submit
  refine ite_eq_right fun admitted => ?_
  have opened : decide (unit ∈ scopes.retired) = false :=
    (RTDB.Erase.ClosedUnits.admitted_open admitted (List.mem_flatMap.mpr ⟨row, member, carries⟩)).2
  exact of_decide_eq_false opened gone

/-- **A retirement is atomic.** The decision that retires a scope retires each of its units, and writes no row under
one. -/
theorem a_decision_retires_its_whole_scope [DecidableEq U] {scopes later : Scopes K U V} {rows : List (Write K U V)}
    {scope : List U} (step : scopes.submit rows scope = some later) {unit : U} (inside : unit ∈ scope) :
    later.Retired unit ∧ ∀ row, row ∈ rows → unit ∉ row.value.units := by
  unfold Scopes.submit at step
  split at step
  · rename_i admitted
    have same : scopes.decided rows scope = later := Option.some.inj step
    subst same
    refine ⟨List.mem_append.mpr (Or.inl inside), fun row member carries => ?_⟩
    exact (RTDB.Erase.ClosedUnits.admitted_open admitted (List.mem_flatMap.mpr ⟨row, member, carries⟩)).1 inside
  · cases step

/-- **A retirement is final.** No later decision and no restore opens the unit again. -/
theorem a_retirement_is_final [DecidableEq U] {earlier later : Scopes K U V} (follows : earlier.Follows later)
    {unit : U} (gone : earlier.Retired unit) : later.Retired unit := by
  induction follows with
  | refl => exact gone
  | submit _ step held =>
    unfold Scopes.submit at step
    split at step
    · have same := Option.some.inj step
      subst same
      exact List.mem_append.mpr (Or.inr held)
    · cases step
  | restore _ held => exact held

end RetireScope

/-! ## Failover -/

namespace Failover

open RTDB.Contract.Submit

/-- **A takeover keeps every decision**, so a request that the lost writer decided is not decided again. -/
theorem a_takeover_decides_nothing_twice {K : Type} {horizon : K → Option Int} (log : Decisions K horizon)
    {kept : Nat → Prop} {bound : Option Int} (covers : Covers bound log.bound)
    (dropped : ∀ position key, log.decided position = some key → log.Shows position → ¬ kept position →
      ∃ planned, Reached (horizon key) planned ∧ Covers log.bound planned)
    {i j : Nat} {key : K} (before : log.decided i = some key)
    (after : (log.replace kept bound covers dropped).decided j = some key) : i = j :=
  one_decision log before after

/-- What happens at the seat of a database's writer on one node. -/
abbrev SeatEvent := RTDB.System.SuccessorCut.SeatEvent

/-- The epoch of the writer that serves after a run of events. -/
def serving (events : List SeatEvent) : Option Nat := (RTDB.System.SuccessorCut.Seat.fresh.run events).serving

/-- The end of the log that the writer of `epoch` acknowledged in a run, from `start` on. -/
def acknowledged (start epoch : Nat) (events : List SeatEvent) : Nat :=
  RTDB.System.SuccessorCut.ackedEnd start epoch (RTDB.System.SuccessorCut.Seat.fresh.trace events)

/-- **A withdrawn writer acknowledges nothing more.** So a successor that takes over at or above the end it had
acknowledged loses no acknowledged commit of it. -/
theorem a_withdrawn_writer_acknowledges_nothing_more (start epoch : Nat) (before after : List SeatEvent)
    (served : serving before = some epoch) :
    acknowledged start epoch (before ++ .withdraw :: after) ≤ acknowledged start epoch before := by
  have final := RTDB.System.SuccessorCut.final_acknowledgement start epoch before after
    (RTDB.System.SuccessorCut.Seat.fresh.trace (before ++ .withdraw :: after)).length served
  rw [List.take_length] at final
  exact final

end Failover

/-! ## Watch -/

namespace Watch

/-- What follows a cursor. -/
inductive Answer (Change : Type) where
  /-- The changes of each version after the cursor through `stop`, without the versions that have none. -/
  | page (stop : Nat) (commits : List (Nat × List Change))
  /-- A restore undid the versions between `cap` and `marker`, and the cursor lies there. The reader drops what came
  after `cap` and goes on from `marker`. -/
  | restored (cap marker : Nat)
  /-- The history after the cursor is not kept. The reader reads again what it follows. -/
  | expired
  /-- The cursor lies past the last version, or the end that was asked for lies before the cursor. -/
  | refused

private def Answer.ofPage {Change : Type} :
    Except RTDB.Read.Changes.Refusal (RTDB.Read.Changes.Basis × List (Nat × List Change)) → Answer Change
  | .ok found => .page found.1.cut found.2
  | .error .cursorExpired => .expired
  | .error _ => .refused

/-- The changes of a page in one list, each with its version. -/
def delivered {Change : Type} (commits : List (Nat × List Change)) : List (Nat × Change) :=
  RTDB.Read.FeedPage.flat commits

/-- Whether a restore undid what follows the cursor. A cursor at the cap itself is told as well. -/
private def covers (after : Nat) (span : Nat × Nat) : Bool := decide (span.1 ≤ after) && decide (after < span.2)

/-- Where a page from `after` ends: at `through`, or at the first cap before it. -/
private def reach (after : Nat) : List (Nat × Nat) → Nat → Nat
  | [], through => through
  | span :: rest, through => if after < span.1 then min span.1 (reach after rest through) else reach after rest through

private theorem reach_within (after through : Nat) : ∀ spans : List (Nat × Nat), reach after spans through ≤ through
  | [] => Nat.le_refl through
  | span :: rest => by
    have later := reach_within after through rest
    simp only [reach]
    split <;> omega

private theorem reach_after {after through : Nat} (ordered : after ≤ through) :
    ∀ spans : List (Nat × Nat), after ≤ reach after spans through
  | [] => ordered
  | span :: rest => by
    have later := reach_after ordered rest
    simp only [reach]
    split <;> omega

private theorem reach_clear {after through : Nat} {span : Nat × Nat} (early : after < span.1) :
    ∀ spans : List (Nat × Nat), span ∈ spans → reach after spans through ≤ span.1
  | [], member => absurd member List.not_mem_nil
  | first :: rest, member => by
    rcases List.mem_cons.mp member with same | tail
    · subst same
      simp only [reach]
      split <;> omega
    · have later := reach_clear (through := through) early rest tail
      simp only [reach]
      split <;> omega

private theorem reach_told (after through : Nat) : ∀ spans : List (Nat × Nat),
    reach after spans through = through ∨ ∃ span, span ∈ spans ∧ span.1 = reach after spans through
  | [] => Or.inl rfl
  | first :: rest => by
    have later : reach after rest through = through ∨
        ∃ span, span ∈ first :: rest ∧ span.1 = reach after rest through := by
      rcases reach_told after through rest with whole | ⟨span, member, same⟩
      · exact Or.inl whole
      · exact Or.inr ⟨span, List.mem_cons_of_mem _ member, same⟩
    by_cases early : after < first.1
    · have turn : reach after (first :: rest) through = min first.1 (reach after rest through) := ite_eq_left early
      rw [turn]
      rcases Nat.le_total first.1 (reach after rest through) with low | high
      · rw [Nat.min_eq_left low]
        exact Or.inr ⟨first, List.mem_cons_self, rfl⟩
      · rw [Nat.min_eq_right high]
        exact later
    · have turn : reach after (first :: rest) through = reach after rest through := ite_eq_right early
      rw [turn]
      exact later

/-- The commits of one database, with the restores that undid some and the floor below which history is not kept. -/
structure Feed (Change : Type) where
  private mk ::
  private changes : List (Nat × Change)
  private sorted : changes.Pairwise fun a b => a.1 ≤ b.1
  private restores : List (Nat × Nat)
  private floor : Nat
  private head : Nat
  private below : ∀ change, change ∈ changes → change.1 ≤ head

variable {Change : Type}

/-- A database without a commit. -/
def Feed.empty : Feed Change :=
  ⟨[], List.Pairwise.nil, [], 0, 0, fun _ member => absurd member List.not_mem_nil⟩

private theorem level (version : Nat) : ∀ changes : List Change,
    (changes.map fun change => (version, change)).Pairwise fun a b => a.1 ≤ b.1
  | [] => List.Pairwise.nil
  | _ :: rest => List.Pairwise.cons
      (fun _ member => by
        obtain ⟨_, _, rfl⟩ := List.mem_map.mp member
        exact Nat.le_refl version)
      (level version rest)

/-- A commit takes the next version. -/
def Feed.commit (feed : Feed Change) (changes : List Change) : Feed Change :=
  ⟨feed.changes ++ changes.map fun change => (feed.head + 1, change),
    List.pairwise_append.mpr ⟨feed.sorted, level (feed.head + 1) changes, fun a old b new => by
      obtain ⟨_, _, rfl⟩ := List.mem_map.mp new
      exact Nat.le_succ_of_le (feed.below a old)⟩,
    feed.restores, feed.floor, feed.head + 1, fun change member => by
      rcases List.mem_append.mp member with old | new
      · exact Nat.le_succ_of_le (feed.below change old)
      · obtain ⟨_, _, rfl⟩ := List.mem_map.mp new
        exact Nat.le_refl (feed.head + 1)⟩

/-- A restore to the version `cap` takes the next version as its marker and undoes what lies between the two. -/
def Feed.restore (feed : Feed Change) (cap : Nat) : Feed Change :=
  ⟨feed.changes, feed.sorted, (cap, feed.head + 1) :: feed.restores, feed.floor, feed.head + 1,
    fun change member => Nat.le_succ_of_le (feed.below change member)⟩

/-- The database gives up the history below `floor`. The floor only rises. -/
def Feed.raise (feed : Feed Change) (floor : Nat) : Feed Change :=
  ⟨feed.changes, feed.sorted, feed.restores, max feed.floor floor, feed.head, feed.below⟩

/-- Every change that was committed, in the order of the commits, each with its version. -/
def Feed.log (feed : Feed Change) : List (Nat × Change) := feed.changes

/-- The first version from which a cursor can be followed. -/
def Feed.keptFrom (feed : Feed Change) : Nat := feed.floor

/-- The version of the last commit or restore. -/
def Feed.last (feed : Feed Change) : Nat := feed.head

/-- A restore to `cap` has the version `marker`. -/
def Feed.Restored (feed : Feed Change) (cap marker : Nat) : Prop := (cap, marker) ∈ feed.restores

/-- A restore undid this version. -/
def Feed.Undone (feed : Feed Change) (version : Nat) : Prop :=
  ∃ cap marker, feed.Restored cap marker ∧ cap < version ∧ version < marker

private def Feed.undoing (feed : Feed Change) (after : Nat) : Option (Nat × Nat) :=
  if after < feed.floor then none else feed.restores.find? (covers after)

private def Feed.read (feed : Feed Change) (selected : Change → Bool) (after stop : Nat) :
    Except RTDB.Read.Changes.Refusal (RTDB.Read.Changes.Basis × List (Nat × List Change)) :=
  RTDB.Read.Changes.changes (RTDB.Read.FeedPage.slots feed.changes feed.floor (feed.head - feed.floor)) feed.floor 0
    after stop feed.head fun _ change => ⟨selected change, false, none⟩

/-- What a reader of the `selected` changes is told that has everything through `after` and asks for no more than the
versions through `through`. -/
def Feed.follow (feed : Feed Change) (selected : Change → Bool) (after through : Nat) : Answer Change :=
  match feed.undoing after with
  | some span => .restored span.1 span.2
  | none => Answer.ofPage (feed.read selected after (reach after feed.restores (min through feed.head)))

private theorem undoing_some {feed : Feed Change} {after : Nat} {span : Nat × Nat}
    (found : feed.undoing after = some span) :
    feed.floor ≤ after ∧ span ∈ feed.restores ∧ span.1 ≤ after ∧ after < span.2 := by
  unfold Feed.undoing at found
  split at found
  · cases found
  · rename_i kept
    have inside : covers after span = true := List.find?_some (p := covers after) found
    have both : decide (span.1 ≤ after) = true ∧ decide (after < span.2) = true := Bool.and_eq_true_iff.mp inside
    exact ⟨Nat.le_of_not_lt kept, List.mem_of_find?_eq_some found, of_decide_eq_true both.1, of_decide_eq_true both.2⟩

private theorem undoing_none {feed : Feed Change} {after : Nat} (found : feed.undoing after = none)
    (kept : feed.floor ≤ after) {span : Nat × Nat} (member : span ∈ feed.restores) :
    ¬ (span.1 ≤ after ∧ after < span.2) := by
  intro inside
  unfold Feed.undoing at found
  rw [ite_eq_right (Nat.not_lt.mpr kept)] at found
  have held : covers after span = true :=
    Bool.and_eq_true_iff.mpr ⟨decide_eq_true inside.1, decide_eq_true inside.2⟩
  exact List.find?_eq_none.mp found span member held

private theorem follow_restored {feed : Feed Change} {after : Nat} {span : Nat × Nat}
    (found : feed.undoing after = some span) (selected : Change → Bool) (through : Nat) :
    feed.follow selected after through = .restored span.1 span.2 := by
  simp [Feed.follow, found]

private theorem follow_open {feed : Feed Change} {after : Nat} (found : feed.undoing after = none)
    (selected : Change → Bool) (through : Nat) :
    feed.follow selected after through =
      Answer.ofPage (feed.read selected after (reach after feed.restores (min through feed.head))) := by
  simp [Feed.follow, found]

private theorem read_expired (feed : Feed Change) (selected : Change → Bool) {after : Nat} (low : after < feed.floor)
    (stop : Nat) : feed.read selected after stop = .error .cursorExpired :=
  RTDB.Read.Changes.cursor_expired_definite _ _ (Nat.lt_of_lt_of_le low (Nat.le_max_left _ _))

private theorem beyond_refused {G : Type} (entries : List (Option (List G)))
    (classify : RTDB.Read.Changes.Basis → G → RTDB.Read.Changes.GroupAdmission) {trimmed floor after through seen : Nat}
    (retained : max trimmed floor ≤ after) (beyond : through < after ∨ seen < through) :
    RTDB.Read.Changes.changes entries trimmed floor after through seen classify = .error .regressed := by
  have window : RTDB.Read.Changes.admitWindow trimmed floor entries.length after through seen = .error .regressed := by
    unfold RTDB.Read.Changes.admitWindow
    rw [ite_eq_right (Nat.not_lt_of_ge retained), ite_eq_left beyond]
  simp only [RTDB.Read.Changes.changes, window]

private theorem read_page (feed : Feed Change) (selected : Change → Bool) {after stop : Nat} (kept : feed.floor ≤ after)
    (ordered : after ≤ stop) (within : stop ≤ feed.head) :
    feed.read selected after stop = .ok (⟨stop, feed.head⟩,
      RTDB.Read.FeedPage.batches feed.changes (fun _ change => selected change) after (stop - after)) := by
  unfold Feed.read
  refine RTDB.Read.FeedPage.a_served_page_is_changes (shows := fun _ change => selected change) feed.changes ?_
    (Nat.max_le.mpr ⟨kept, Nat.zero_le after⟩) ordered within
  intro position change
  show RTDB.Read.Changes.groupVisible _ position ⟨selected change, false, none⟩ = .ok (selected change)
  cases selected change <;> rfl

/-- What a page is made of. -/
private theorem paged {feed : Feed Change} {selected : Change → Bool} {after through stop : Nat}
    {commits : List (Nat × List Change)} (told : feed.follow selected after through = .page stop commits) :
    feed.undoing after = none ∧ feed.floor ≤ after ∧ after ≤ stop ∧
      stop = reach after feed.restores (min through feed.head) ∧
      commits = RTDB.Read.FeedPage.batches feed.changes (fun _ change => selected change) after (stop - after) := by
  have free : feed.undoing after = none := by
    rcases Option.eq_none_or_eq_some (feed.undoing after) with none_ | ⟨span, found⟩
    · exact none_
    · rw [follow_restored found] at told
      cases told
  rw [follow_open free] at told
  have within := Nat.le_trans (reach_within after (min through feed.head) feed.restores) (Nat.min_le_right _ _)
  by_cases low : after < feed.floor
  · rw [read_expired feed selected low] at told
    have told : Answer.expired = Answer.page stop commits := told
    cases told
  · have kept := Nat.le_of_not_lt low
    by_cases ordered : after ≤ reach after feed.restores (min through feed.head)
    · rw [read_page feed selected kept ordered within] at told
      have same : Answer.page (reach after feed.restores (min through feed.head))
          (RTDB.Read.FeedPage.batches feed.changes (fun _ change => selected change) after
            (reach after feed.restores (min through feed.head) - after)) = Answer.page stop commits := told
      injection same with ends rows
      subst ends
      exact ⟨free, kept, ordered, rfl, rows.symm⟩
    · have refused : feed.read selected after (reach after feed.restores (min through feed.head)) = .error .regressed :=
        beyond_refused _ _ (Nat.max_le.mpr ⟨kept, Nat.zero_le after⟩) (Or.inl (Nat.lt_of_not_le ordered))
      rw [refused] at told
      have told : Answer.refused = Answer.page stop commits := told
      cases told

/-- **A page gives every commit that it passes.** It holds the selected changes after the cursor through its own end,
each once and in the order of the commits, and nothing else. The next page follows from that end, so nothing falls
between two pages. -/
theorem a_page_gives_every_commit {feed : Feed Change} {selected : Change → Bool} {after through stop : Nat}
    {commits : List (Nat × List Change)} (told : feed.follow selected after through = .page stop commits) :
    delivered commits = (feed.log.filter fun change => selected change.2).filter fun change =>
      decide (after < change.1) && decide (change.1 ≤ stop) := by
  obtain ⟨_, _, ordered, _, rows⟩ := paged told
  have ends : after + (stop - after) = stop := by omega
  unfold delivered
  rw [rows, RTDB.Read.FeedPage.flat_batches feed.sorted (fun _ change => selected change), ends]
  refine List.filter_congr fun change _ => ?_
  show (!decide (change.1 ≤ after) && decide (change.1 ≤ stop)) =
    (decide (after < change.1) && decide (change.1 ≤ stop))
  have turn : (!decide (change.1 ≤ after)) = decide (after < change.1) := by
    by_cases low : change.1 ≤ after
    · exact (congrArg (fun b => !b) (decide_eq_true low)).trans (decide_eq_false (Nat.not_lt.mpr low)).symm
    · exact (congrArg (fun b => !b) (decide_eq_false low)).trans (decide_eq_true (Nat.lt_of_not_le low)).symm
  exact congrArg (fun b => b && decide (change.1 ≤ stop)) turn

/-- **A page says how far it reaches.** It ends where the reader asked or at the last version, unless it ends sooner at
the version to which the database was restored. -/
theorem a_page_ends_early_only_at_a_restore {feed : Feed Change} {selected : Change → Bool} {after through stop : Nat}
    {commits : List (Nat × List Change)} (told : feed.follow selected after through = .page stop commits) :
    after ≤ stop ∧ stop ≤ through ∧ stop ≤ feed.last ∧
      (stop = min through feed.last ∨ ∃ marker, feed.Restored stop marker) := by
  obtain ⟨_, _, ordered, ends, _⟩ := paged told
  have within : stop ≤ min through feed.head := by
    rw [ends]
    exact reach_within after _ feed.restores
  refine ⟨ordered, Nat.le_trans within (Nat.min_le_left _ _), Nat.le_trans within (Nat.min_le_right _ _), ?_⟩
  rcases reach_told after (min through feed.head) feed.restores with whole | ⟨span, member, same⟩
  · exact Or.inl (ends.trans whole)
  · have cap : span.1 = stop := same.trans ends.symm
    refine Or.inr ⟨span.2, ?_⟩
    rw [← cap]
    exact member

/-- **No page holds what a restore undid.** -/
theorem a_page_holds_nothing_undone {feed : Feed Change} {selected : Change → Bool} {after through stop : Nat}
    {commits : List (Nat × List Change)} (told : feed.follow selected after through = .page stop commits)
    {version : Nat} {change : Change} (given : (version, change) ∈ delivered commits) : ¬ feed.Undone version := by
  rintro ⟨cap, marker, restored, later, before⟩
  obtain ⟨free, kept, _, ends, _⟩ := paged told
  rw [a_page_gives_every_commit told] at given
  have bounds : decide (after < version) = true ∧ decide (version ≤ stop) = true :=
    Bool.and_eq_true_iff.mp (List.mem_filter.mp given).2
  have clear : RTDB.Read.FeedPage.clear after stop cap marker := by
    refine ⟨undoing_none (span := (cap, marker)) free kept restored, fun early => ?_⟩
    rw [ends]
    exact reach_clear (span := (cap, marker)) early feed.restores restored
  exact RTDB.Read.FeedPage.an_undone_version_is_on_no_page clear (of_decide_eq_true bounds.1)
    (of_decide_eq_true bounds.2) ⟨later, before⟩

/-- **An expired cursor is told.** -/
theorem an_expired_cursor_is_told (feed : Feed Change) (selected : Change → Bool) {after : Nat} (through : Nat)
    (low : after < feed.keptFrom) : feed.follow selected after through = .expired := by
  have low : after < feed.floor := low
  have free : feed.undoing after = none := ite_eq_left low
  have told := follow_open free selected through
  rw [read_expired feed selected low] at told
  exact told

/-- **A restore is told** to every reader whose cursor it undid, and to one that stands at its cap. -/
theorem an_undone_cursor_is_told (feed : Feed Change) (selected : Change → Bool) {after : Nat} (through : Nat)
    (kept : feed.keptFrom ≤ after) {cap marker : Nat} (restored : feed.Restored cap marker) (above : cap ≤ after)
    (before : after < marker) :
    ∃ cap marker, feed.follow selected after through = .restored cap marker ∧ feed.Restored cap marker ∧
      cap ≤ after ∧ after < marker := by
  rcases Option.eq_none_or_eq_some (feed.undoing after) with free | ⟨span, found⟩
  · exact absurd ⟨above, before⟩ (undoing_none (span := (cap, marker)) free kept restored)
  · obtain ⟨_, member, low, high⟩ := undoing_some found
    exact ⟨span.1, span.2, follow_restored found selected through, member, low, high⟩

/-- **No cursor is passed over in silence.** A cursor of this database gets a page, or is told of the restore that undid
it, or is told that it expired, and each of the last two only if it is so. -/
theorem every_cursor_is_answered (feed : Feed Change) (selected : Change → Bool) {after through : Nat}
    (ordered : after ≤ through) (within : after ≤ feed.last) :
    (∃ stop commits, feed.follow selected after through = .page stop commits) ∨
      (∃ cap marker, feed.follow selected after through = .restored cap marker ∧ feed.Restored cap marker ∧
        cap ≤ after ∧ after < marker) ∨
      (feed.follow selected after through = .expired ∧ after < feed.keptFrom) := by
  by_cases low : after < feed.floor
  · exact Or.inr (Or.inr ⟨an_expired_cursor_is_told feed selected through low, low⟩)
  · have kept := Nat.le_of_not_lt low
    rcases Option.eq_none_or_eq_some (feed.undoing after) with free | ⟨span, found⟩
    · have room : after ≤ min through feed.head := Nat.le_min.mpr ⟨ordered, within⟩
      have told := follow_open free selected through
      rw [read_page feed selected kept (reach_after room feed.restores)
        (Nat.le_trans (reach_within after _ feed.restores) (Nat.min_le_right _ _))] at told
      exact Or.inl ⟨_, _, told⟩
    · obtain ⟨_, member, above, before⟩ := undoing_some found
      exact Or.inr (Or.inl ⟨span.1, span.2, follow_restored found selected through, member, above, before⟩)

end Watch

/-! ## Time -/

namespace Time

/-- What a commit asks of its time: the clock that was observed, a hint, or an exact time. -/
abbrev Request := RTDB.Core.History.Time.TimeReq

/-- The commits of one log and the times that they were given. `lead` bounds how far a requested time may run ahead of
the clock. -/
structure Line where
  private mk ::
  private lead : Option Nat
  private requests : List Request

/-- A log without a commit. -/
def Line.born (lead : Option Nat) : Line := ⟨lead, []⟩

/-- The log goes on with more commits. A commit whose exact time is refused is recorded as aborted, at a time of its
own. When no time is left the log takes no further commit. -/
def Line.extend (line : Line) (more : List Request) : Line := ⟨line.lead, line.requests ++ more⟩

/-- The times of the commits, the first one first. -/
def Line.times (line : Line) : List Int := RTDB.Core.History.Time.trace line.lead none line.requests

/-- The time of a commit, counted from zero. A cut has the time of its last commit. -/
def Line.time (line : Line) (commit : Nat) : Option Int := line.times[commit]?

private theorem trace_prefix (lead : Option Nat) : ∀ (requests more : List Request) (previous : Option Int),
    RTDB.Core.History.Time.trace lead previous requests <+:
      RTDB.Core.History.Time.trace lead previous (requests ++ more)
  | [], _, _ => List.nil_prefix
  | request :: rest, more, previous => by
    cases chosen : RTDB.Core.History.Time.select lead previous request with
    | error _ => simp [RTDB.Core.History.Time.trace, chosen]
    | ok pair =>
      obtain ⟨time, outcome⟩ := pair
      simpa [RTDB.Core.History.Time.trace, chosen] using trace_prefix lead rest more (some time)

/-- **Time never goes back.** A later commit has a later time, whatever clock its writer read. -/
theorem time_never_goes_back (line : Line) {i j : Nat} {earlier later : Int} (before : i < j)
    (first : line.time i = some earlier) (second : line.time j = some later) : earlier < later := by
  have first : line.times[i]? = some earlier := first
  have second : line.times[j]? = some later := second
  have rises : line.times.Pairwise (· < ·) := RTDB.Core.History.Time.fresh_trace_strict line.lead line.requests
  obtain ⟨hi, atI⟩ := List.getElem?_eq_some_iff.mp first
  obtain ⟨hj, atJ⟩ := List.getElem?_eq_some_iff.mp second
  have order : line.times[i] < line.times[j] := List.pairwise_iff_getElem.mp rises i j hi hj before
  rw [atI, atJ] at order
  exact order

/-- **The time of a cut bounds the commits at or below it, and no others.** -/
theorem a_cut_is_a_time (line : Line) {commit cut : Nat} {time bound : Int} (held : line.time commit = some time)
    (last : line.time cut = some bound) : commit ≤ cut ↔ time ≤ bound := by
  constructor
  · intro within
    rcases Nat.lt_or_eq_of_le within with before | same
    · exact Int.le_of_lt (time_never_goes_back line before held last)
    · subst same
      exact Int.le_of_eq (Option.some.inj (held.symm.trans last))
  · intro order
    rcases Nat.lt_or_ge cut commit with after | within
    · exact absurd (time_never_goes_back line after last held) (Int.not_lt.mpr order)
    · exact within

/-- **A commit keeps its time**, whatever is committed after it. -/
theorem a_commit_keeps_its_time (line : Line) (more : List Request) {commit : Nat} {time : Int}
    (held : line.time commit = some time) : (line.extend more).time commit = some time := by
  have held : line.times[commit]? = some time := held
  obtain ⟨rest, same⟩ := trace_prefix line.lead line.requests more none
  have longer : (line.extend more).times = line.times ++ rest := same.symm
  show (line.extend more).times[commit]? = some time
  rw [longer, List.getElem?_append_left (List.getElem?_eq_some_iff.mp held).1]
  exact held

/-- What a caller has heard of the time until the instant `now`: the latest time that was witnessed as passed. -/
structure Witness (now : Int) where
  private mk ::
  private told : Option Int
  private sound : ∀ time, told = some time → time ≤ now

/-- A caller that has heard nothing. -/
def Witness.unheard (now : Int) : Witness now := ⟨none, fun _ found => nomatch found⟩

/-- An answer that arrives at `next`. The premise `passed` is about the witness: the time that it names had passed. The
caller keeps the later of this one and what it had heard. -/
def Witness.hear {now next : Int} (witness : Witness now) (onward : now ≤ next) (time : Int) (passed : time ≤ next) :
    Witness next :=
  ⟨RTDB.Core.History.Time.later witness.told (some time), by
    intro found same
    cases told : witness.told with
    | none =>
      rw [told] at same
      have same : some time = some found := same
      have equal := Option.some.inj same
      omega
    | some held =>
      rw [told] at same
      have same : (if time ≤ held then some held else some time) = some found := same
      have bound := witness.sound held told
      split at same
      · have equal := Option.some.inj same
        omega
      · have equal := Option.some.inj same
        omega⟩

/-- The caller has heard that this deadline passed. -/
def Witness.Passed {now : Int} (witness : Witness now) (deadline : Int) : Prop :=
  RTDB.Core.History.Time.covers witness.told (some deadline)

/-- **What was witnessed as passed has passed.** The converse does not hold: a witness never shows that a lease still
stands. -/
theorem a_witnessed_deadline_has_passed {now : Int} (witness : Witness now) {deadline : Int}
    (reached : witness.Passed deadline) : deadline ≤ now := by
  unfold Witness.Passed at reached
  cases told : witness.told with
  | none =>
    rw [told] at reached
    exact False.elim reached
  | some held =>
    rw [told] at reached
    have reached : deadline ≤ held := reached
    exact Int.le_trans reached (witness.sound held told)

/-- **A witnessed time never goes back.** Whatever a caller hears next, a deadline that passed for it stays passed. -/
theorem a_passed_deadline_stays_passed {now next : Int} (witness : Witness now) (onward : now ≤ next) (time : Int)
    (passed : time ≤ next) {deadline : Int} (reached : witness.Passed deadline) :
    (witness.hear onward time passed).Passed deadline :=
  RTDB.Core.History.Time.covers_trans (RTDB.Core.History.Time.later_covers witness.told (some time)).1 reached

/-- What the caller just heard has passed for it. -/
theorem an_answer_is_heard {now next : Int} (witness : Witness now) (onward : now ≤ next) (time : Int)
    (passed : time ≤ next) : (witness.hear onward time passed).Passed time :=
  (RTDB.Core.History.Time.later_covers witness.told (some time)).2

end Time

/-! ## Attest -/

namespace Attest

/-- A cell that signs statements, with those that it signed. It signs a statement only if the statement holds. -/
structure Signer (Statement Signature : Type) (holds : Statement → Prop) where
  private mk ::
  private verify : Statement → Signature → Prop
  private signed : Statement → Prop
  private honest : ∀ statement, signed statement → holds statement

variable {Statement Signature : Type} {holds : Statement → Prop}

/-- A cell that signed nothing. `verify` says which signature a verifier accepts for a statement. -/
def Signer.silent (verify : Statement → Signature → Prop) : Signer Statement Signature holds :=
  ⟨verify, fun _ => False, fun _ never => never.elim⟩

/-- The cell signs one more statement. -/
def Signer.sign (signer : Signer Statement Signature holds) (statement : Statement) (fact : holds statement) :
    Signer Statement Signature holds :=
  ⟨signer.verify, fun other => other = statement ∨ signer.signed other, fun other found => by
    rcases found with same | before
    · rw [same]
      exact fact
    · exact signer.honest other before⟩

/-- A verifier accepts the signature for the statement. -/
def Signer.Verifies (signer : Signer Statement Signature holds) (statement : Statement) (signature : Signature) :
    Prop :=
  signer.verify statement signature

/-- The cell signed the statement. -/
def Signer.Signed (signer : Signer Statement Signature holds) (statement : Statement) : Prop := signer.signed statement

/-- No signature is accepted for a statement that the cell did not sign. -/
def Signer.Unforged (signer : Signer Statement Signature holds) : Prop :=
  ∀ statement signature, signer.Verifies statement signature → signer.Signed statement

/-- **A verified statement is true**, if nobody forges a signature. -/
theorem a_verified_statement_is_true (signer : Signer Statement Signature holds) (unforged : signer.Unforged)
    {statement : Statement} {signature : Signature} (verified : signer.Verifies statement signature) :
    holds statement :=
  signer.honest statement (unforged statement signature verified)

/-- **A signed end is final.** The cell stated that the database had ended. No later operation gives it a birth
again. -/
theorem a_signed_end_is_final {digest : Database.Access → Nat} {earlier later : Database.Registry digest}
    (signer : Signer Nat Signature earlier.Ended) (unforged : signer.Unforged) {db : Nat} {signature : Signature}
    (verified : signer.Verifies db signature) (follows : earlier.Follows later) : later.birth db = none := by
  have ended : earlier.Ended db := a_verified_statement_is_true signer unforged verified
  exact (Database.an_ended_database_never_returns follows ended).1

/-- A statement that contents were erased. It names the keys that were destroyed for it. -/
structure Erased (Key : Type) where
  private mk ::
  private receipt : RTDB.Erase.Receipts.ErasureReceipt Key

/-- The statement over these keys, for the erase that was decided at a version. -/
def Erased.over {Key : Type} (version : Nat) (keys : List Key) : Erased Key :=
  ⟨⟨version, version, 0, keys, [], 0, false⟩⟩

/-- The keys that the statement names. -/
def Erased.keys {Key : Type} (erased : Erased Key) : List Key := erased.receipt.destroyed

/-- The statement is due: each key that it names is destroyed for certain. -/
def Erased.Holds {Key : Type} (destroyed : Key → Bool) (erased : Erased Key) : Prop :=
  RTDB.Erase.Receipts.issue_receipt erased.receipt destroyed = some erased.receipt

/-- The statement is due exactly if every key that it names is destroyed. -/
theorem an_erasure_holds_iff_its_keys_are_destroyed {Key : Type} (destroyed : Key → Bool) (erased : Erased Key) :
    erased.Holds destroyed ↔ ∀ key, key ∈ erased.keys → destroyed key = true := by
  constructor
  · intro due
    exact ((RTDB.Erase.Receipts.receipt_exact erased.receipt destroyed erased.receipt).mp due).2
  · intro all
    exact (RTDB.Erase.Receipts.receipt_exact erased.receipt destroyed erased.receipt).mpr ⟨rfl, all⟩

/-- **A signed erasure is final.** No content of it can be recovered with the keys that are live at any later time. The
premises are about the store: the statement names every key that opens an erased content, a destroyed key does not come
back, and no clear copy is left. -/
theorem a_signed_erasure_is_final {Content Key : Type} {destroyed : Key → Bool}
    (signer : Signer (Erased Key) Signature (Erased.Holds destroyed)) (unforged : signer.Unforged) {erased : Erased Key}
    {signature : Signature} (verified : signer.Verifies erased signature)
    {inventory : Erasure.Inventory Content Key} {live : Key → Prop} {tainted : Content → Prop}
    (complete : ∀ content key, tainted content → inventory.wraps content key → key ∈ erased.keys)
    (irreversible : ∀ key, destroyed key = true → ¬ live key)
    (drained : ∀ content, tainted content → ¬ inventory.plaintext content) {content : Content}
    (among : tainted content) : ¬ inventory.recoverable live content := by
  have due : Erased.Holds destroyed erased := a_verified_statement_is_true signer unforged verified
  have receipt : RTDB.Erase.Receipts.issue_receipt erased.receipt destroyed = some erased.receipt := due
  exact RTDB.Erase.Physical.confirmed_receipt_blocks_recovery receipt complete irreversible drained among

/-- How a state is written into an image and read back. `root` names an image by its content. -/
abbrev Format := RTDB.Recovery.Image.Codec

/-- A statement that a cut can be recovered. It names the image of the state there. -/
structure Recoverable (Root : Type) where
  cut : Nat
  root : Root

/-- The root is that of the image of the database's state at the cut. -/
def Recoverable.Holds {State Image Root : Type} (format : Format State Image Root) (states : Nat → State)
    (point : Recoverable Root) : Prop :=
  point.root = format.root (format.checkpoint format.current (states point.cut))

/-- **A signed recovery point restores its cut.** An image with the root that the statement names gives back exactly the
state at its cut. `binds` is about the root: two images that were hashed have one root only if they are one image. That
the image is still there is not said. A pin keeps it (`Archive`). -/
theorem a_signed_recovery_point_restores_its_cut {State Image Root : Type} {format : Format State Image Root}
    {states : Nat → State} (signer : Signer (Recoverable Root) Signature (Recoverable.Holds format states))
    (unforged : signer.Unforged) {point : Recoverable Root} {signature : Signature}
    (verified : signer.Verifies point signature) {hashed : Image → Prop}
    (binds : ∀ left right, hashed left → hashed right → format.root left = format.root right → left = right)
    (built : hashed (format.checkpoint format.current (states point.cut))) {image : Image} (read : hashed image)
    (named : format.root image = point.root) : format.restore image = .ok (states point.cut) := by
  have due : Recoverable.Holds format states point := a_verified_statement_is_true signer unforged verified
  have same : point.root = format.root (format.checkpoint format.current (states point.cut)) := due
  exact RTDB.Recovery.Image.certified_restore format format.current (states point.cut) image
    (decide_eq_true (Or.inl rfl)) (named.trans same) binds read built

end Attest

end RTDB.Contract
