import RTDB.Cell.Membership
import RTDB.Read.CutView
import RTDB.Read.Fresh
import RTDB.Read.ReplicaPublication

set_option autoImplicit false

/-!
# RTDB.Read.ReadNode

What a caller gets from a node that does not write the database.

* A read at a cut answers as the writer answers at that cut: `a_read_answers_as_the_writer`.
* A read of the head sees every commit acknowledged before it began: `a_head_read_sees_every_earlier_acknowledgement`.
* It shows nothing a declared loss revoked: `a_read_answers_nothing_a_loss_revoked`.
* A process whose member record is another's, or states that the process ended, serves nothing after the first heartbeat
  that reads it: `a_process_serves_nothing_once_it_could_notice`.

`answers` is `rtdb_database::replica::answer` (area `replica_publication`), `CutView.select` is
`rtdb_domain::cut_selection` (area `cut_view`), `ReplicaPublication` is `rtdb_database::replica::publication`, and
`Membership.renew` and `Membership.holdsRecord` are `rtdb_cell_membership::membership::renew_step` (area
`membership_step`).

Premises, and who discharges them:
* `Follows.fed`: what the replica folded is a prefix of the log. `Node.feed` keeps it when each batch is the log's next
  records, which the follower's verified segment chain gives; `feed_follows` and `Follows.grows` are the induction.
* `Follows.shown_folded`: the shown position was folded. `publication` shows only what `AppliedHead::of` captured.
* `Fresh.CoversAcks`: a round of the log answers a head at or above every commit acknowledged before the round was sent.
  Logkeeper's read index discharges it, for the writer's certificate and for the replica's own progress round alike.
* The answer is a function of the records up to the cut and of the masks in force. Both sides read the masks of the
  current family at admission, so `read` stands for the answer under those masks.
-/

namespace RTDB.Read.ReadNode

open RTDB.Read
open RTDB.Cell.Membership (Presence Outcome Cas Readback renew classify casApplies)

inductive TimeSource where
  | applied
  | confirmed
  | ahead

def headAtTime (last : Option Int) (asked : Int) (seat : Bool) (now : Int) : TimeSource :=
  let unsettled := if seat = true ∧ asked ≤ now then TimeSource.confirmed else TimeSource.ahead
  match last with
  | none => unsettled
  | some time => if asked ≤ time then .applied else unsettled

theorem an_applied_head_settles_the_requested_time (last : Option Int) (asked : Int) (seat : Bool) (now : Int) :
    headAtTime last asked seat now = .applied ↔ ∃ time, last = some time ∧ asked ≤ time := by
  cases last with
  | none => by_cases timely : asked ≤ now <;> cases seat <;> simp [headAtTime, timely]
  | some time =>
    by_cases settled : asked ≤ time <;> by_cases timely : asked ≤ now <;> cases seat <;>
      simp [headAtTime, settled, timely]

theorem a_follower_never_confirms_an_instant (last : Option Int) (asked now : Int) :
    headAtTime last asked false now ≠ .confirmed := by
  cases last with
  | none => simp [headAtTime]
  | some time => by_cases settled : asked ≤ time <;> simp [headAtTime, settled]

def sameMasks (current sealed : List UInt8) : Prop := current = sealed

theorem a_changed_mask_refuses_the_offset (current sealed : List UInt8) (atByte : Nat)
    (changed : current[atByte]? ≠ sealed[atByte]?) : ¬ sameMasks current sealed := by
  intro same
  exact changed (congrArg (fun bytes : List UInt8 => bytes[atByte]?) same)

/-- The published head may answer a read that must see `required`. -/
def answers (loaded faulted lapsed : Bool) (applied required : Nat) : Bool :=
  loaded && !faulted && !lapsed && decide (required ≤ applied)

/-- `ReplicaCut`: what bounds a read a replica may serve. -/
inductive Bound where
  | atLeast (cut : Nat)
  | exact (cut : Nat)
  | certified (cut : Nat)
  deriving DecidableEq

/-- `ReplicaRead::applied_through`. -/
def Bound.required : Bound → Nat
  | .atLeast cut => cut
  | .exact cut => cut
  | .certified cut => cut

/-- The cut the read is answered at, on a replica that shows `shown`. -/
def Bound.answeredAt (shown : Nat) : Bound → Nat
  | .atLeast _ => shown
  | .exact cut => cut
  | .certified cut => cut

structure Node (Entry : Type) where
  /-- The records the replica folded, oldest first. -/
  folded : List Entry
  /-- The position of the head it published. -/
  shown : Nat
  loaded : Bool
  faulted : Bool
  lapsed : Bool

section Answers

variable {Entry Answer : Type}

/-- What the node answers. `read` is the answer over the records up to a cut, as the writer computes it too. -/
def Node.serve (node : Node Entry) (floor : Nat) (read : List Entry → Answer) (bound : Bound) : Option Answer :=
  if answers node.loaded node.faulted node.lapsed node.shown bound.required = true ∧
      CutView.select floor node.shown (bound.answeredAt node.shown) = .admitted then
    some (read (node.folded.take (bound.answeredAt node.shown)))
  else none

structure Follows (log : List Entry) (node : Node Entry) : Prop where
  fed : node.folded <+: log
  shown_folded : node.shown ≤ node.folded.length

/-- The follower folds the next records of the log. The shown head moves by `ReplicaPublication` alone. -/
def Node.feed (node : Node Entry) (batch : List Entry) : Node Entry := { node with folded := node.folded ++ batch }

theorem feed_follows {log batch : List Entry} {node : Node Entry} (follows : Follows log node)
    (next : node.folded ++ batch <+: log) : Follows log (node.feed batch) where
  fed := next
  shown_folded := by
    simp only [Node.feed, List.length_append]
    exact Nat.le_trans follows.shown_folded (Nat.le_add_right _ _)

theorem Follows.grows {log later : List Entry} {node : Node Entry} (follows : Follows log node)
    (growth : log <+: later) : Follows later node where
  fed := by
    obtain ⟨rest, split⟩ := follows.fed
    obtain ⟨more, longer⟩ := growth
    exact ⟨rest ++ more, by rw [← List.append_assoc, split, longer]⟩
  shown_folded := follows.shown_folded

theorem served_at {node : Node Entry} {floor : Nat} {read : List Entry → Answer} {bound : Bound} {answer : Answer}
    (served : node.serve floor read bound = some answer) :
    bound.required ≤ node.shown ∧ floor ≤ bound.answeredAt node.shown ∧ bound.answeredAt node.shown ≤ node.shown ∧
      read (node.folded.take (bound.answeredAt node.shown)) = answer := by
  unfold Node.serve at served
  split at served
  next admitted =>
    have bounds := (CutView.select_admitted_iff floor node.shown (bound.answeredAt node.shown)).mp admitted.2
    have enough : bound.required ≤ node.shown := of_decide_eq_true (Bool.and_eq_true_iff.mp admitted.1).2
    exact ⟨enough, bounds.1, bounds.2, Option.some.inj served⟩
  next => cases served

theorem required_le_answeredAt (bound : Bound) (shown : Nat) (enough : bound.required ≤ shown) :
    bound.required ≤ bound.answeredAt shown := by
  cases bound with
  | atLeast cut => exact enough
  | exact cut => exact Nat.le_refl cut
  | certified cut => exact Nat.le_refl cut

/-- Whatever a node answers is what the writer answers at one retained cut of the same log, at or above the cut the read
must see, and exactly at that cut for an exact or a certified read. -/
theorem a_read_answers_as_the_writer {log : List Entry} {node : Node Entry} {floor : Nat} {read : List Entry → Answer}
    {bound : Bound} {answer : Answer} (follows : Follows log node) (served : node.serve floor read bound = some answer) :
    ∃ cut, cut = bound.answeredAt node.shown ∧ bound.required ≤ cut ∧ floor ≤ cut ∧ cut ≤ log.length ∧
      answer = read (log.take cut) := by
  obtain ⟨enough, retained, within, same⟩ := served_at served
  obtain ⟨rest, split⟩ := follows.fed
  have folded : bound.answeredAt node.shown ≤ node.folded.length := Nat.le_trans within follows.shown_folded
  refine ⟨bound.answeredAt node.shown, rfl, required_le_answeredAt bound node.shown enough, retained, ?_, ?_⟩
  · rw [← split, List.length_append]
    exact Nat.le_trans folded (Nat.le_add_right _ _)
  · rw [← same, ← split, List.take_append_of_le_length folded]

/-- A token above the end of the log is refused on every node, whatever the node has folded. This is what production does
where `Recovery.Readiness.readiness` answers `regressed`. A token names its database too: a declared loss
ends that identity, so a new log that grew past the version is another database's. -/
theorem a_token_above_the_log_is_never_answered {log : List Entry} {node : Node Entry} {floor : Nat}
    {read : List Entry → Answer} {bound : Bound} (follows : Follows log node) (above : log.length < bound.required) :
    node.serve floor read bound = none := by
  cases served : node.serve floor read bound with
  | none => rfl
  | some answer =>
    obtain ⟨cut, _, enough, _, within, _⟩ := a_read_answers_as_the_writer follows served
    exact absurd (Nat.le_trans enough within) (Nat.not_le_of_lt above)

/-- The writer's own check (`MinCut::admits`, link `link_cut_ahead_spec`) refuses exactly the tokens above its head.
Versions may stand for positions on both sides, since an offset keeps their order. -/
theorem the_writer_refuses_a_token_above_its_head (offset head token : Nat) :
    CutView.ahead (head + offset) (token + offset) = true ↔ head < token := by
  unfold CutView.ahead
  rw [decide_eq_true_iff]
  exact Nat.add_lt_add_iff_right

/-- A head read takes its cut from a round of the log sent once the read was admitted: the writer's certificate, or the
replica's own progress round. The answer then holds every commit acknowledged before the read was admitted. -/
theorem a_head_read_sees_every_earlier_acknowledgement {ackAt : Nat → Nat → Prop} {view : Fresh.HeadObservation}
    {admittedAt : Nat} {log : List Entry} {node : Node Entry} {floor : Nat} {read : List Entry → Answer} {bound : Bound}
    {answer : Answer} (ordered : admittedAt ≤ view.invoked) (covers : Fresh.CoversAcks ackAt view)
    (round : bound.required = view.head) (follows : Follows log node)
    (served : node.serve floor read bound = some answer) :
    ∃ cut, answer = read (log.take cut) ∧
      ∀ ackTime position, ackTime < admittedAt → ackAt ackTime position → position ≤ cut := by
  obtain ⟨cut, _, enough, _, _, same⟩ := a_read_answers_as_the_writer follows served
  refine ⟨cut, same, fun ackTime position before acknowledged => ?_⟩
  have seen := covers ackTime position (Nat.lt_of_lt_of_le before ordered) acknowledged
  rw [round] at enough
  exact Nat.le_trans seen enough

/-- A declared loss that kept the log up to `keptThrough` makes every later claim above it refused. A replica spawned
at or below it then answers nothing above it, whatever it folded and whether or not it met the fence. -/
theorem a_read_answers_nothing_a_loss_revoked {node : Node Entry} {floor : Nat} {read : List Entry → Answer}
    {bound : Bound} {answer : Answer} (position keptThrough : Nat) (turns : List ReplicaPublication.Turn)
    (shown : node.shown = ((ReplicaPublication.spawned position).run turns).shown) (spawnedKept : position ≤ keptThrough)
    (refused : ∀ t ∈ turns, keptThrough < t.folded → t.kept = false)
    (served : node.serve floor read bound = some answer) : bound.answeredAt node.shown ≤ keptThrough := by
  obtain ⟨_, _, within, _⟩ := served_at served
  refine Nat.le_trans within ?_
  rw [shown]
  cases ReplicaPublication.readers_see_only_kept_positions position turns with
  | inl first => rw [first]; exact spawnedKept
  | inr later =>
    obtain ⟨t, member, kept, at_⟩ := later
    rw [← at_]
    cases Nat.lt_or_ge keptThrough t.folded with
    | inl above =>
      have no := refused t member above
      rw [kept] at no
      exact Bool.noConfusion no
    | inr below => exact below

/-- Without the comparison with the cut of the round, a replica at 3 answers a head read whose round returned 5. -/
theorem an_unchecked_head_read_is_stale :
    answers true false false 3 0 = true ∧ answers true false false 3 5 = false := by decide

end Answers

/-! A process that lost its member record. -/

section Process

variable {Tag : Type}

/-- One conditional write of the member key. `fails`: the store answered an error. -/
def write [DecidableEq Tag] (held expected : Option Tag) (fresh : Tag) (fails : Bool) : Cas Tag :=
  if fails then .error else if casApplies held expected then .applied fresh else .conflict

/-- One heartbeat over a key that holds another's record, or this process's own once an operator settled it as ended:
`other` is its tag. `writeFails` and `readFails` are store errors. The second write and the second read do not happen
after such a readback, whatever they would have answered. -/
def beat [DecidableEq Tag] (ttl now : Int) (prior : Presence Tag) (other fresh : Tag) (writeFails readFails : Bool)
    (second : Cas Tag) (reread : Readback Tag) : Presence Tag :=
  renew ttl now prior
    (classify (write (some other) prior.observed fresh writeFails) (if readFails then .error else .foreign) second reread)

/-- A heartbeat the store answered notices the loss. The process never holds the tag of a record it did not write, so its
write loses, and what it reads back is not its own. -/
theorem an_answered_heartbeat_notices_the_loss [DecidableEq Tag] (ttl now : Int) (prior : Presence Tag)
    (other fresh : Tag) (second : Cas Tag) (reread : Readback Tag) (foreign : prior.observed ≠ some other) :
    beat ttl now prior other fresh false false second reread = .displaced := by
  have loses : casApplies (some other) prior.observed = false := by
    simp only [casApplies, decide_eq_false_iff_not]
    exact fun same => foreign same.symm
  unfold beat write
  rw [loses]
  exact RTDB.Cell.Membership.a_present_foreign_record_displaces ttl now prior

/-- What a process meets: a heartbeat with its classified outcome, or a request. -/
inductive Event (Tag : Type) where
  | heartbeat (now : Int) (outcome : Outcome Tag)
  | request

/-- Whether each request is served. `MembershipAgent::run` returns on `Displaced`, and its process ends with it. -/
def serves (ttl : Int) : Presence Tag → List (Event Tag) → List Bool
  | _, [] => []
  | presence, .heartbeat now outcome :: rest => serves ttl (renew ttl now presence outcome) rest
  | .displaced, .request :: rest => false :: serves ttl .displaced rest
  | .starting, .request :: rest => true :: serves ttl .starting rest
  | .active tag expiresAt, .request :: rest => true :: serves ttl (.active tag expiresAt) rest
  | .lapsed since lastTag, .request :: rest => true :: serves ttl (.lapsed since lastTag) rest

theorem a_displaced_process_serves_nothing (ttl : Int) (events : List (Event Tag)) :
    ∀ served ∈ serves ttl .displaced events, served = false := by
  induction events with
  | nil => intro served member; simp [serves] at member
  | cons event rest ih =>
    cases event with
    | heartbeat now outcome => simpa only [serves, renew] using ih
    | request =>
      intro served member
      simp only [serves, List.mem_cons] at member
      cases member with
      | inl first => exact first
      | inr later => exact ih served later

/-- After the first heartbeat the store answered once the record was another's, the process serves nothing. Until then it
may serve: it could not have noticed. The writes of a displaced writer are refused by the head register, not here. -/
theorem a_process_serves_nothing_once_it_could_notice [DecidableEq Tag] (ttl now : Int) (prior : Presence Tag)
    (other fresh : Tag) (second : Cas Tag) (reread : Readback Tag) (foreign : prior.observed ≠ some other)
    (events : List (Event Tag)) :
    ∀ served ∈ serves ttl (beat ttl now prior other fresh false false second reread) events, served = false := by
  rw [an_answered_heartbeat_notices_the_loss ttl now prior other fresh second reread foreign]
  exact a_displaced_process_serves_nothing ttl events

/-- The rule before `5c9ecb068f` for every role but a node: the loss was dropped, and the process served on. -/
theorem a_dropped_loss_serves_on :
    serves 10 (.lapsed 0 none : Presence Nat) [.request] = [true] ∧
      serves 10 (beat 10 5 (.active 1 9 : Presence Nat) 2 3 false false .error .error) [.request] = [false] := by decide

end Process

end RTDB.Read.ReadNode
