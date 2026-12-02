import RTDB.System.Discharge.Requests
import RTDB.Writer.Safety

set_option autoImplicit false

namespace RTDB.System.Discharge

open RTDB.System.Compose

variable {Value : Type} {backend : Backend Value}

private def replicaAt (s : State backend) (db : DatabaseId) (node : NodeId) :
    Node Database.Replica :=
  (s.nodes node).map (fun replicas => replicas db)

private inductive ReplicaStep (node : NodeId) :
    Node Database.Replica → Database.Action → Node Database.Replica → Prop
  | idle (s) : ReplicaStep node s .idle s
  | crash (boot replica) : ReplicaStep node (.running boot replica) (.crash node) (.stopped boot)
  | restart (boot) :
      ReplicaStep node (.stopped boot) (.restart node) (.running (boot + 1) Database.freshReplica)
  | command (boot replica command proposal) :
      ReplicaStep node (.running boot replica) (.replica node command proposal)
        (.running boot (command.step replica proposal).1)

private def replicaAction (s : State backend) (db : DatabaseId) (node : NodeId) :
    Action backend → Database.Action
  | .crash actor => if node = actor then .crash node else .idle
  | .restart actor => if node = actor then .restart node else .idle
  | .replica target actor command =>
    if node = actor ∧ db = target then .replica node command s.nextProposal else .idle
  | _ => .idle

private theorem next_replica {before after : State backend} {action : Action backend}
    (step : Next before action after) (db : DatabaseId) (node : NodeId) :
    ReplicaStep node (replicaAt before db node) (replicaAction before db node action)
      (replicaAt after db node) := by
  cases step with
  | @crash actor boot replicas running =>
    by_cases same : node = actor
    · subst actor
      simp [replicaAt, running, Node.map, replicaAction]
      exact .crash _ _
    · simpa only [replicaAt, replicaAction, ite_eq_right same, update_elsewhere _ same] using
        ReplicaStep.idle (node := node) (replicaAt before db node)
  | @restart actor boot stopped =>
    by_cases same : node = actor
    · subst actor
      simp [replicaAt, stopped, Node.map, replicaAction]
      exact .restart _
    · simpa only [replicaAt, replicaAction, ite_eq_right same, update_elsewhere _ same] using
        ReplicaStep.idle (node := node) (replicaAt before db node)
  | @replica target actor boot replicas command running allowed bounded =>
    by_cases sameNode : node = actor
    · subst actor
      by_cases sameDb : db = target
      · subst target
        simp [State.applyCommand, replicaAt, running, Node.map, replicaAction]
        exact .command _ _ _ _
      · simp [State.applyCommand, replicaAt, running, Node.map, replicaAction, sameDb]
        exact .idle _
    · simp [State.applyCommand, replicaAt, replicaAction, sameNode]
      exact .idle _
  | _ => exact .idle _

private def replicaMachine (node : NodeId) : Machine (Node Database.Replica) Database.Action where
  initial s := s = .stopped 0
  next := ReplicaStep node

private def replicaRun (run : Run (machine backend)) (db : DatabaseId) (node : NodeId) :
    Run (replicaMachine node) :=
  run.project (fun s => replicaAt s db node) (fun s => replicaAction s db node)
    (by intro s initial; simp [replicaMachine, replicaAt, initial.2.2.2 node, Node.map])
    (fun step => next_replica step db node)

private def SeenAt (boot epoch : Nat) : Node Database.Replica → Prop
  | .stopped current => boot ≤ current
  | .running current replica => boot < current ∨ (current = boot ∧ epoch ≤ replica.writer.seen)

private theorem seen_next {node : NodeId} {before after : Node Database.Replica}
    {action : Database.Action} (step : ReplicaStep node before action after)
    {boot epoch : Nat} (seen : SeenAt boot epoch before) : SeenAt boot epoch after := by
  cases step with
  | idle => exact seen
  | crash =>
    exact seen.elim Nat.le_of_lt (fun last => Nat.le_of_eq last.1.symm)
  | restart =>
    exact .inl (Nat.lt_succ_of_le seen)
  | command current replica command proposal =>
    have mono : replica.writer.seen ≤ (command.step replica proposal).1.writer.seen := by
      unfold Database.Command.step
      split
      · exact Nat.le_refl _
      · exact RTDB.Writer.Safety.seen_monotone _ _
    exact seen.imp id fun ⟨sameBoot, lower⟩ => ⟨sameBoot, Nat.le_trans lower mono⟩

private theorem seen_mono {node : NodeId} (run : Run (replicaMachine node))
    {boot earlier later : Nat} {first last : Database.Replica} (ordered : earlier ≤ later)
    (atFirst : run.state earlier = .running boot first)
    (atLast : run.state later = .running boot last) :
    first.writer.seen ≤ last.writer.seen := by
  have seen : SeenAt boot first.writer.seen (run.state later) := by
    clear atLast
    induction ordered with
    | refl => simp [atFirst, SeenAt]
    | @step time _ ih => exact seen_next (run.next time) ih
  simpa only [atLast, SeenAt, Nat.lt_irrefl, false_or, true_and] using seen

private def OpensAt {node : NodeId} (run : Run (replicaMachine node))
    (time boot epoch proposal : Nat) : Prop :=
  ∃ command candidate replica guard,
    run.action time = .replica node command candidate ∧
      run.state time = .running boot replica ∧
      Request.Kind.claim epoch guard proposal ∈ (command.step replica candidate).2

private theorem after_claim {node : NodeId} {before after : Node Database.Replica}
    {boot candidate : Nat} {replica : Database.Replica} {command : Database.Command}
    (next : ReplicaStep node before (.replica node command candidate) after)
    (running : before = .running boot replica) :
    after = .running boot (command.step replica candidate).1 := by
  cases next with
  | command =>
    cases running
    rfl

private theorem later_local_epoch {node : NodeId} (run : Run (replicaMachine node))
    {boot earlier later firstEpoch lastEpoch firstProposal lastProposal : Nat}
    (ordered : earlier < later)
    (first : OpensAt run earlier boot firstEpoch firstProposal)
    (last : OpensAt run later boot lastEpoch lastProposal) :
    firstEpoch < lastEpoch := by
  obtain ⟨firstCommand, firstCandidate, firstReplica, _, firstLabel, firstRun, firstOpen⟩ := first
  obtain ⟨_, _, lastReplica, _, _, lastRun, lastOpen⟩ := last
  obtain ⟨firstEvent, firstEq, firstEmitted, _⟩ := command_emits_claim firstOpen
  obtain ⟨lastEvent, _, lastEmitted, _⟩ := command_emits_claim lastOpen
  have advanced := after_claim (firstLabel ▸ run.next earlier) firstRun
  have watermark := seen_mono run ordered advanced lastRun
  have seen := (RTDB.Writer.Safety.emitted_claim_is_fresh _ _ _ _ firstEmitted).2
  simp only [Database.Command.step, firstEq, seen] at watermark
  exact Nat.lt_of_le_of_lt watermark (RTDB.Writer.Safety.emitted_claim_is_fresh _ _ _ _ lastEmitted).1

private theorem local_open {before : State backend} {action : Action backend}
    {db : DatabaseId} {issuer : SessionId} {epoch proposal : Nat} {guard : RTDB.Writer.Guard}
    (emitted : Emits before action ⟨db, issuer, .claim epoch guard proposal⟩) :
    ∃ command candidate replica,
      replicaAction before db issuer.node action = .replica issuer.node command candidate ∧
        replicaAt before db issuer.node = .running issuer.boot replica ∧
        Request.Kind.claim epoch guard proposal ∈ (command.step replica candidate).2 := by
  cases action with
  | replica target actor command =>
    cases running : before.nodes actor with
    | stopped => simp [Emits, Compose.emitted, running] at emitted
    | running boot replicas =>
      simp only [Emits, Compose.emitted, running, List.mem_map] at emitted
      obtain ⟨_, opened, equality⟩ := emitted
      cases equality
      exact ⟨command, before.nextProposal, replicas db, by simp [replicaAction],
        by simp [replicaAt, running, Node.map], opened⟩
  | _ => simp [Emits, Compose.emitted] at emitted

theorem later_epoch (run : Run (machine backend)) {earlier later firstEpoch lastEpoch : Nat}
    {db : DatabaseId} {issuer : SessionId} {firstProposal lastProposal : Nat}
    {firstGuard lastGuard : RTDB.Writer.Guard} (ordered : earlier < later)
    (first : Emits (run.state earlier) (run.action earlier) ⟨db, issuer, .claim firstEpoch firstGuard firstProposal⟩)
    (last : Emits (run.state later) (run.action later) ⟨db, issuer, .claim lastEpoch lastGuard lastProposal⟩) :
    firstEpoch < lastEpoch := by
  obtain ⟨firstCmd, firstCandidate, firstReplica, firstLabel, firstRunning, firstOpen⟩ := local_open first
  obtain ⟨lastCmd, lastCandidate, lastReplica, lastLabel, lastRunning, lastOpen⟩ := local_open last
  exact later_local_epoch (replicaRun run db issuer.node) ordered
    ⟨firstCmd, firstCandidate, firstReplica, firstGuard, firstLabel, firstRunning, firstOpen⟩
    ⟨lastCmd, lastCandidate, lastReplica, lastGuard, lastLabel, lastRunning, lastOpen⟩

theorem claim_epoch_unique (run : Run (machine backend)) {earlier later epoch : Nat}
    {db : DatabaseId} {issuer : SessionId} {firstProposal lastProposal : Nat}
    {firstGuard lastGuard : RTDB.Writer.Guard}
    (first : Emits (run.state earlier) (run.action earlier) ⟨db, issuer, .claim epoch firstGuard firstProposal⟩)
    (last : Emits (run.state later) (run.action later) ⟨db, issuer, .claim epoch lastGuard lastProposal⟩) :
    earlier = later := by
  rcases Nat.lt_trichotomy earlier later with forward | same | backward
  · exact (Nat.lt_irrefl _ (later_epoch run forward first last)).elim
  · exact same
  · exact (Nat.lt_irrefl _ (later_epoch run backward last first)).elim

end RTDB.System.Discharge
