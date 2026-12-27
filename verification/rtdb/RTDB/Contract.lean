import RTDB.Cell.FixedAudience
import RTDB.Core.DecidedOnce
import RTDB.Erase.HeldCopy
import RTDB.Erase.Physical
import RTDB.Read.Answer
import RTDB.Read.ReadNode
import RTDB.Reclaim.HoldAdmission
import RTDB.System.SuccessorCut

set_option autoImplicit false

/-!
# RTDB.Contract

What RTDB promises to a program that uses it, for a proof outside this repository. Such a proof imports this module
alone and names only `RTDB.Contract`.

* `Database`: a published database keeps the audience and the statement of its birth.
* `Read`: an answer is that of one cut of one log, and holds what was acknowledged before the read of the head.
* `Submit`: one log decides a principal's key once, and remembers the decision until the key's horizon.
* `Archive`: a pinned history is not collected.
* `Erasure`: a copy under a legal hold stands until its release or an erase that wins, and no later step brings it back.
* `Failover`: a takeover keeps every decision, and a withdrawn writer acknowledges nothing more.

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
archive, and the liveness of any operation have no statement here.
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

end RTDB.Contract
