import RTDB.Core.Resolve
import RTDB.Writer.Outcome
import RTDB.Reclaim.State
import RTDB.Log.Logkeeper
import RTDB.Transaction.Retry

set_option autoImplicit false

namespace RTDB.Transaction.Progress

open RTDB.Core.Resolve.Retained RTDB.Writer.Outcome
open Logkeeper.Ideal Logkeeper.Keeper Logkeeper.Composition

/-- Intake.limit, in resident submissions (including joins and immediate replies).
Only published waiters restore space. The turn budget never refills. -/
def room (capacity budget admitted published : Nat) : Nat :=
  min (capacity - (admitted - published)) (budget - admitted)

theorem renewal {capacity budget admitted published rivals : Nat}
    (accounted : published ≤ admitted) :
    0 < room capacity budget (admitted + rivals) published ↔
      admitted - published + rivals < capacity ∧ admitted + rivals < budget := by
  unfold room
  omega

/-- One new rival takes the one renewed slot each turn. The target polls
after that admission even though the previous occupant always published. -/
theorem overtaken (rival : Nat → Slot) (target : Slot)
    (other : ∀ i, rival i ≠ target) :
    ∀ i, target ∉ [rival i] ∧ room 2 4 2 1 = 1 ∧ room 2 4 3 1 = 0 := by
  intro i
  exact ⟨by simp [Ne.symm (other i)], rfl, rfl⟩

/-- Select the first drain covering an outstanding position.
A byte or epoch split may reduce every group to one item. -/
theorem first_cover {position ahead : Nat} {groups : Nat → Group}
    (rank : position = (groups 0).basis + ahead + 1)
    (next : ∀ i < ahead, (groups i).last < position →
      (groups (i + 1)).basis = (groups i).last) :
    ∃ r ≤ ahead, (groups r).basis < position ∧ position ≤ (groups r).last := by
  apply Classical.byContradiction
  intro absent
  have behind (i : Nat) (hi : i ≤ ahead) :
      (groups 0).basis + i ≤ (groups i).basis ∧ (groups i).basis < position := by
    induction i with
    | zero => omega
    | succ i ih =>
      obtain ⟨lower, upper⟩ := ih (by omega)
      have missed : (groups i).last < position :=
        Nat.lt_of_not_ge (fun covered => absent ⟨i, by omega, upper, covered⟩)
      have link := next i (by omega) missed
      have positive := (groups i).nonempty
      omega
  obtain ⟨lower, upper⟩ := behind ahead (Nat.le_refl _)
  have positive := (groups ahead).nonempty
  exact absent ⟨ahead, Nat.le_refl _, upper, by omega⟩

open Logkeeper.Keeper.DoubleBuffer
  (Barriers Queue Service.Responsive Service.Trace Service.turns)

/-- Inputs for the submitted packet. The decoded request is supplied on
the *input* side. The output log binding follows from the verified packet.
Receipt-to-acceptance binding, delivery and the authenticated roster remain explicit. -/
structure Packet {W R X : Type} (state : Sys Nat W R X) (segment position : Nat)
    (group : Group) (decode : R → Option Request) (request : Request) where
  D : Type
  M : Type
  C : Type
  hash : ChainHash D R
  seed : D
  key : W → Nat
  plain : Logkeeper.Plain.HashInput C D → D
  encrypt : Nat → M → R
  auth : W → Nat → BatchSeal D → Prop
  prior : Sys Nat W R X
  origin : RTDB.Log.Logkeeper.Prefix hash seed key prior
  inj : ChainInjective hash
  expected : AppendExpectationModel D
  inputs : List (Logkeeper.Plain.Input M C)
  batch : BatchSeal D
  links : List (BatchSeal D)
  votes : List (SignedAcceptance D)
  verified : VerifiedBatch hash plain encrypt auth prior.gen expected inputs batch links votes
  hashed : BatchHashed hash seed (prior.log expected.segment)
    (Logkeeper.Plain.encrypt encrypt expected.atPos inputs) batch links votes
  same : expected.segment = segment
  first : expected.atPos = group.basis + 1
  last : expected.lastPos = group.last
  intent : ∀ h : position - expected.atPos < inputs.length,
    decode (encrypt position (inputs[position - expected.atPos]'h).message) = some request
  clock : Nat → Int
  mono : ∀ i j, i ≤ j → clock i ≤ clock j
  ordered : prior.wcommit expected.segment ≤ expected.lastPos
  queues : Nat → Queue
  index : Nat → Nat
  encode : Nat → SignedAcceptance D → List UInt8
  scheduled : ∀ a ∈ votes, ∃ q n fs,
    _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered expected.segment (encode expected.segment a) (index a.keeper) q ∧
    q.failed = false ∧ q.durable < index a.keeper + 1 ∧
    Service.Trace q n fs (queues a.keeper) ∧
    (∀ b ∈ fs, Service.Responsive q.origin b) ∧
    Service.turns q (index a.keeper + 1) ≤ n
  delivered : Nat → Bool
  transport : ∀ a ∈ votes, delivered a.keeper = true
  physical : ∀ a ∈ votes, ∀ start cut g,
    (start, cut, g) ∈ (queues a.keeper).receipts →
    g.origin = (queues a.keeper).origin → Barriers g →
    ∀ i, start ≤ i → i < cut → g.visible[i - start]? = some (encode expected.segment a) →
      a.accepted ≤ prior.aacc a.keeper expected.segment ∧
      a.chain = chainTo hash seed (prior.log expected.segment) a.accepted
  successor : state = recordBatch prior expected votes

theorem Packet.recorded {W R X : Type} {s : Sys Nat W R X} {segment position : Nat}
    {group : Group} {decode : R → Option Request} {request : Request}
    (p : Packet s segment position group decode request)
    (lo : group.basis < position) (hi : position ≤ group.last) :
    Committed s segment group.last ∧ decode (s.log segment position) = some request := by
  obtain ⟨_, _, ⟨ev⟩⟩ := p.verified.commit_from_service p.inj p.hashed p.origin.tenure
    p.origin.rooted.syncTrace p.mono p.ordered p.queues p.index p.encode p.scheduled
    p.delivered p.transport (by
      intro a ha start cut g receipt origin barriers k lower upper body
      obtain ⟨bound, chain⟩ := p.physical a ha start cut g receipt origin barriers k lower upper body
      exact p.origin.voteSync p.inj p.verified a ha bound chain)
  have lower : p.expected.atPos ≤ position := by rw [p.first]; exact lo
  have upper : position ≤ p.expected.lastPos := by rw [p.last]; exact hi
  obtain ⟨h, bytes⟩ := RTDB.Log.Logkeeper.evidenceRecord ev lower upper
  have hcomm : Committed (recordBatch p.prior p.expected p.votes) p.expected.segment p.expected.lastPos :=
    (ev.toOperationAckBinding _ (Nat.le_trans lower upper) (Nat.le_refl _)).committed p.inj
  have hdec := (congrArg decode bytes).trans (p.intent h)
  rw [p.same, p.last] at hcomm
  rw [p.same] at hdec
  rw [p.successor]
  exact ⟨hcomm, hdec⟩

/-- Count prefix advances, allowing a single publication to cover a
whole group. Intermediate observations can stay put after coverage. -/
theorem apply_bound (group : Group) (cut : Nat → Nat)
    (start : group.basis ≤ cut 0)
    (work : ∀ i < group.last - group.basis,
      min group.last (cut i + 1) ≤ cut (i + 1)) :
    group.last ≤ cut (group.last - group.basis) := by
  have progress (i : Nat) (hi : i ≤ group.last - group.basis) :
      min group.last (group.basis + i) ≤ cut i := by
    induction i with
    | zero => omega
    | succ i ih =>
      have lower := ih (by omega)
      have advance := work i (by omega)
      omega
  have done := progress _ (Nat.le_refl _)
  omega

/-- A fixed staged request, with rank counted in positions before it.
Index only fresh drains, excluding polls, busy resends and unclaimed batches.
The scheduling premise is that dispatch capacity and authority recur while
the position waits. No later drain is required once the request is covered.
The log projection and ticket-to-acceptance binding are external evidence
for this segment, roster, packet and position. -/
structure Scheduled (request : Request) (position ahead : Nat) (groups : Nat → Group) where
  W : Type
  R : Type
  X : Type
  state : Nat → Sys Nat W R X
  segment : Nat
  decode : R → Option Request
  installed : Nat → Nat
  applied : Nat → Nat
  event : Nat → RTDB.Writer.Outcome.Event
  rank : position = (groups 0).basis + ahead + 1
  next : ∀ i < ahead, (groups i).last < position →
    (groups (i + 1)).basis = (groups i).last
  service : ∀ r ≤ ahead, (groups r).basis < position → position ≤ (groups r).last →
    Packet (state r) segment position (groups r) decode request
  /-- Confirmed oldest-first delivery and local publication service.
  If the sending allocation changed, the old callback need not await apply. -/
  deliver : ∀ r ≤ ahead, (groups r).basis < position → position ≤ (groups r).last →
    Committed (state r) segment (groups r).last →
    event r = .committed (installed r) (applied r) ∧
    (installed r = (groups r).sender →
      ∃ cut : Nat → Nat, (groups r).basis ≤ cut 0 ∧
        (∀ i < (groups r).last - (groups r).basis,
          min (groups r).last (cut i + 1) ≤ cut (i + 1)) ∧
        applied r = cut ((groups r).last - (groups r).basis))

variable {request : Request} {position ahead : Nat} {groups : Nat → Group}

def Report (run : Scheduled request position ahead groups) (r : Nat) : Prop :=
  Committed (run.state r) run.segment (groups r).last ∧
  run.decode ((run.state r).log run.segment position) = some request ∧
  (RTDB.Writer.Outcome.step (groups r) (begin (groups r)) (run.event r)).2 =
    some (if run.installed r = (groups r).sender then .ack else .unknown)

/-- Zero-based drain index. Ack releases a group callback, with no
claim about the selected business arm or a live client receiver. -/
theorem eventual_outcome (run : Scheduled request position ahead groups) :
    ∃ r ≤ ahead, (groups r).basis < position ∧ position ≤ (groups r).last ∧ Report run r := by
  obtain ⟨r, cost, lo, hi⟩ := first_cover run.rank run.next
  obtain ⟨committed, identity⟩ := (run.service r cost lo hi).recorded lo hi
  obtain ⟨event, applied⟩ := run.deliver r cost lo hi committed
  refine ⟨r, cost, lo, hi, committed, identity, ?_⟩
  rw [event]
  by_cases same : run.installed r = (groups r).sender
  · rw [ite_eq_left same]
    obtain ⟨cut, start, work, finalCut⟩ := applied same
    apply (installed_reply _ _ _).mpr
    refine ⟨same, ?_⟩
    rw [finalCut]
    exact apply_bound _ cut start work
  · rw [ite_eq_right same]
    simp only [RTDB.Writer.Outcome.step, begin, ite_eq_right same] <;> rfl

/-- At an intake opportunity, count every competing submission even
when it joins an existing key. Fresh staged positions can only be fewer.
Dispatch, preparation and keeper service still require their own schedule. -/
theorem renewed_outcome {capacity budget admitted published : Nat}
    (rivals : List Slot) (accounted : published ≤ admitted)
    (resident : admitted - published + rivals.length < capacity)
    (turn : admitted + rivals.length < budget)
    (staged : ahead ≤ admitted - published + rivals.length)
    (dispatch : 0 < room capacity budget (admitted + rivals.length) published →
      Scheduled request position ahead groups) :
    ∃ run : Scheduled request position ahead groups, ∃ r < capacity,
      (groups r).basis < position ∧ position ≤ (groups r).last ∧ Report run r := by
  let run := dispatch ((renewal accounted).mpr ⟨resident, turn⟩)
  obtain ⟨r, cost, result⟩ := eventual_outcome run
  exact ⟨run, r, by omega, result⟩

/-- A first send costs a resolution round. Every further send in that
round follows a completed wait. A pending call has no time bound. -/
def sends (rounds : List (List Retry.Wait)) : Nat :=
  (rounds.map (fun waits => waits.length + 1)).sum

theorem send_count (rounds : List (List Retry.Wait)) :
    sends rounds = rounds.flatten.length + rounds.length := by
  unfold sends
  induction rounds with
  | nil => rfl
  | cons waits rest ih =>
    simp only [List.map_cons, List.sum_cons, List.flatten_cons, List.length_append, List.length_cons]
    omega

theorem send_budget (rounds : List (List Retry.Wait)) (budget : Nat)
    (live : Retry.run rounds.flatten 0 0 < budget) :
    0 < budget ∧ sends rounds ≤ rounds.length + Retry.capacity budget := by
  have charged := (Retry.charged rounds.flatten 0 0).2
  simp only [Retry.cost, Nat.add_zero, Nat.zero_add] at charged
  have bound := (Retry.capacity_iff _ _).mp (Nat.lt_of_le_of_lt charged live)
  rw [send_count]
  omega

/-- In the timing model, every positive send count up to the bound is
attainable. Extra rounds can use the same tick, but none resets the
wait schedule. No claim is made about which replies a writer can produce. -/
theorem send_budget_iff (budget n : Nat) :
    (∃ rounds : List (List Retry.Wait), rounds.length ≤ 16 ∧ sends rounds = n + 1 ∧
      Retry.deliver () budget rounds.flatten 0 0 = some ()) ↔
      0 < budget ∧ n + 1 ≤ 16 + Retry.capacity budget := by
  constructor
  · rintro ⟨rounds, limited, count, live⟩
    have bound := send_budget rounds budget ((Retry.deliver_iff ..).mp live).2
    omega
  · rintro ⟨openNow, count⟩
    have paid := (Retry.capacity_iff (n - 15) budget).mpr ⟨openNow, by omega⟩
    have empty : ∀ k, (List.replicate k ([] : List Retry.Wait)).flatten = [] := by
      intro k
      induction k with
      | zero => rfl
      | succ k ih => rw [List.replicate_succ, List.flatten_cons, List.nil_append, ih]
    refine ⟨List.replicate (n - 15) Retry.quiet :: List.replicate (min n 15) [],
      ?_, ?_, ?_⟩
    · rw [List.length_cons, List.length_replicate]
      omega
    · rw [send_count, List.flatten_cons, empty, List.append_nil, List.length_cons,
        List.length_replicate, List.length_replicate]
      omega
    · rw [List.flatten_cons, empty, List.append_nil]
      refine (Retry.deliver_iff ..).mpr ⟨rfl, ?_⟩
      have exactCost := Retry.quiet_run (n - 15) 0 0
      simp only [Retry.cost, Nat.add_zero, Nat.zero_add] at exactCost
      omega

/-- A caller can abandon the queued order while its drain still reports. -/
theorem cancelled (run : Scheduled request position ahead groups) (later : List Unsettled) :
    (OrderCut.queued.observation :: later).foldl afterSend .clean = .inDoubt ∧
    ∃ r ≤ ahead, (groups r).basis < position ∧ position ≤ (groups r).last ∧ Report run r :=
  ⟨unanswered_prefix .queued (by intro h; cases h) later, eventual_outcome run⟩

/-- Even a different short-lived root each round can prevent retirement. -/
theorem overlapping_readers (states : Nat → RTDB.Reclaim.State) (x : RTDB.Reclaim.Name)
    (held : ∀ i, ∃ id root, (states i).live id root ∧ (states i).expand root.target x) :
    ∀ i, ¬ (states i).grantable x := by
  intro i allowed
  exact allowed.2.1 (.seed (Or.inr (Or.inr (held i))))

end RTDB.Transaction.Progress
