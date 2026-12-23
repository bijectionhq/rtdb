import RTDB.Writer.Session
import RTDB.Core.Resolve

namespace RTDB.Writer.Handoff

structure Request where
  incarnation : Core.Incarnation
  fromEpoch : Option Core.Epoch

structure Reply where
  epoch : Core.Epoch
  cut : Core.Cut
  deriving DecidableEq

inductive Refusal where
  | incarnationMismatch
  | fenced (current : Core.Epoch)
  | epochExhausted
  deriving DecidableEq

def start (request : Request) (bound : Core.Incarnation) (seen : Core.Epoch) :
    Except Refusal Core.Epoch :=
  if request.incarnation ≠ bound then .error .incarnationMismatch
  else if request.fromEpoch.isSome && request.fromEpoch != some seen then .error (.fenced seen)
  else match Session.nextEpoch seen with
    | none => .error .epochExhausted
    | some epoch => .ok epoch

structure Observation where
  epoch : Core.Epoch
  head : Core.Cut
  ownsSeal : Bool

def reply (request : Request) (claim : Writer.Claim) (observation : Observation) :
    Except Refusal Reply :=
  if request.incarnation ≠ observation.head.incarnation then .error .incarnationMismatch
  else if claim.epoch ≠ observation.epoch ∨ observation.ownsSeal = false ∨
      claim.cover ≠ observation.head.through then .error (.fenced observation.epoch)
  else .ok ⟨claim.epoch, observation.head⟩

private theorem reply_evidence {request : Request} {claim : Writer.Claim} {observation : Observation}
    {result : Reply} (answered : reply request claim observation = .ok result) :
    result.epoch = claim.epoch ∧ result.cut = observation.head ∧
      claim.cover = observation.head.through ∧ request.incarnation = observation.head.incarnation := by
  unfold reply at answered
  split at answered
  · cases answered
  · rename_i hIncarnation
    split at answered
    · cases answered
    · rename_i hSeal
      cases answered
      exact ⟨rfl, rfl, Classical.not_not.mp (fun different => hSeal (.inr (.inr different))),
        Classical.not_not.mp hIncarnation⟩

private theorem start_evidence {request : Request} {bound : Core.Incarnation} {seen epoch : Core.Epoch}
    (begun : start request bound seen = .ok epoch) :
    request.incarnation = bound ∧ seen < epoch := by
  unfold start at begun
  split at begun
  · cases begun
  · rename_i same
    refine ⟨Classical.not_not.mp same, Session.claim_fresh ?_⟩
    split at begun
    · cases begun
    · split at begun <;> simp_all

theorem handoff_fresh {request : Request} {claim : Writer.Claim} {observation : Observation}
    {result : Reply} {bound : Core.Incarnation} {seen : Core.Epoch}
    (begun : start request bound seen = .ok claim.epoch)
    (answered : reply request claim observation = .ok result) :
    ∀ tenure ≤ seen, tenure < result.epoch := by
  intro tenure earlier
  rw [(reply_evidence answered).1]
  exact Nat.lt_of_le_of_lt earlier (start_evidence begun).2

/-- A submit session keeps its opening tenure for the lifetime of the handle. -/
structure Opening (incarnation : Core.Incarnation) where
  owner : Nat
  epoch : Core.Epoch

def Opening.bind {incarnation : Core.Incarnation} (opened : Opening incarnation)
    (call : Nat) (first : Core.Pos) : AppendAttempt :=
  ⟨call, opened.owner, opened.epoch, first⟩

theorem handoff_fences (log : FencedLog) {request : Request} {claim : Writer.Claim}
    {observation : Observation} {result : Reply} {opened : Opening request.incarnation} {call pos first : Nat}
    (sealed : log.claimed claim) (answered : reply request claim observation = .ok result)
    (earlier : opened.epoch < claim.epoch) (applied : log.appended (opened.bind call first) pos) :
    pos ≤ result.cut.through := by
  obtain ⟨_, sameCut, cover, _⟩ := reply_evidence answered
  rw [sameCut, ← cover]
  exact ((log.cover_bounds_earlier claim sealed opened.owner opened.epoch pos earlier).2
    (log.appended_effective applied))

theorem preexisting_sessions_fenced (log : FencedLog) {request : Request} {claim : Writer.Claim}
    {observation : Observation} {result : Reply} {opened : Opening request.incarnation} {call pos first : Nat}
    {bound : Core.Incarnation} {seen : Core.Epoch} (sealed : log.claimed claim)
    (begun : start request bound seen = .ok claim.epoch)
    (answered : reply request claim observation = .ok result)
    (openedBefore : opened.epoch ≤ seen) (applied : log.appended (opened.bind call first) pos) :
    pos ≤ result.cut.through := by
  have older := handoff_fresh begun answered opened.epoch openedBefore
  rw [(reply_evidence answered).1] at older
  exact handoff_fences log sealed answered older applied

theorem handoff_exact {request : Request} {claim : Writer.Claim} {observation : Observation}
    {result : Reply} (answered : reply request claim observation = .ok result) :
    result.cut.through = observation.head.through ∧ result.cut.through = claim.cover := by
  obtain ⟨_, sameCut, cover, _⟩ := reply_evidence answered
  exact ⟨congrArg Core.Cut.through sameCut, by rw [sameCut, cover]⟩

theorem handoff_incarnation {request : Request} {claim : Writer.Claim} {observation : Observation}
    {result : Reply} (answered : reply request claim observation = .ok result) :
    result.cut.incarnation = request.incarnation := by
  obtain ⟨_, sameCut, _, sameIncarnation⟩ := reply_evidence answered
  rw [sameCut, sameIncarnation]

theorem retry_scope {Result : Type} (receipts : Core.Resolve.Receipt.State Result)
    (original repeated : Core.Resolve.Receipt.Ticket) (now : Core.Time) (body : Core.Digest)
    (samePrincipal : original.key.principal = repeated.key.principal)
    (sameKey : original.key.key = repeated.key.key)
    {pos : Core.Pos} {expiry : Core.Time} {result : Result} {writes : List (Core.TableRef × Core.Iid)}
    (stored : receipts original.key = some (.intact pos expiry body result writes))
    (within : now < expiry) :
    Core.Resolve.Receipt.answer receipts repeated now body = .original pos result ∧
      ∀ p next affected, Core.Resolve.Receipt.record receipts repeated now body p next affected = receipts := by
  have same : repeated.key = original.key := by
    cases firstKey : original.key
    cases nextKey : repeated.key
    simp_all
  exact Core.Resolve.Receipt.retry_one_effect receipts repeated now body (by simpa [same] using stored) within

theorem handoff_progress {request : Request} {claim : Writer.Claim} {observation : Observation}
    (sameIncarnation : request.incarnation = observation.head.incarnation) :
    reply request claim observation = .ok ⟨claim.epoch, observation.head⟩ ∨
      reply request claim observation = .error (.fenced observation.epoch) := by
  simp only [reply, sameIncarnation, ne_eq, not_true_eq_false, ite_false]
  split <;> simp

theorem handoff_retry_opens {bound : Core.Incarnation} {current next : Core.Epoch}
    (fresh : Session.nextEpoch current = some next) :
    start ⟨bound, some current⟩ bound current = .ok next := by
  simp [start, fresh]

theorem handoff_retry_succeeds {bound : Core.Incarnation} {current next : Core.Epoch} {owner : Nat}
    (fresh : Session.nextEpoch current = some next) (head : Core.Pos) :
    let request : Request := ⟨bound, some current⟩
    let cut : Core.Cut := ⟨bound, head⟩
    start request bound current = .ok next ∧
      reply request ⟨owner, next, head⟩ ⟨next, cut, true⟩ = .ok ⟨next, cut⟩ := by
  refine ⟨handoff_retry_opens fresh, ?_⟩
  simp [reply]

theorem moved_head_refuses {bound : Core.Incarnation} (epoch owner covered : Nat) :
    reply ⟨bound, none⟩ ⟨owner, epoch, covered⟩ ⟨epoch, ⟨bound, covered + 1⟩, true⟩ =
      .error (.fenced epoch) := by simp [reply]

/-- The adapter binds each new submit handle to the currently published tenure. -/
inductive SubmitHistory (incarnation : Core.Incarnation) : Core.Epoch → List (Opening incarnation) → Prop where
  | initial : SubmitHistory incarnation epoch []
  | opened (before : SubmitHistory incarnation epoch earlier) :
      SubmitHistory incarnation epoch (⟨owner, epoch⟩ :: earlier)
  | published (before : SubmitHistory incarnation previous earlier) (newer : previous < epoch) :
      SubmitHistory incarnation epoch earlier

theorem SubmitHistory.opened_epoch_le {incarnation : Core.Incarnation} {epoch : Core.Epoch}
    {earlier : List (Opening incarnation)} (history : SubmitHistory incarnation epoch earlier)
    {opened : Opening incarnation} (member : opened ∈ earlier) : opened.epoch ≤ epoch := by
  induction history with
  | initial => simp at member
  | opened _ earlierBound =>
    rcases List.mem_cons.mp member with rfl | old
    · exact Nat.le_refl _
    · exact earlierBound old
  | published _ newer earlierBound => exact Nat.le_trans (earlierBound member) (Nat.le_of_lt newer)

/-- Reply production advances the binding for future opens at the same event. -/
def emit (request : Request) (claim : Writer.Claim) (observation : Observation)
    (published : Core.Epoch) : Except Refusal Reply :=
  if published < claim.epoch then reply request claim observation
  else .error (.fenced observation.epoch)

private theorem emit_evidence {request : Request} {claim : Writer.Claim} {observation : Observation}
    {published : Core.Epoch} {result : Reply} (emitted : emit request claim observation published = .ok result) :
    published < claim.epoch ∧ reply request claim observation = .ok result := by
  unfold emit at emitted
  split at emitted
  · exact ⟨by assumption, emitted⟩
  · cases emitted

theorem emit_advances_submit_binding {request : Request} {claim : Writer.Claim} {observation : Observation}
    {published : Core.Epoch} {earlier : List (Opening request.incarnation)} {result : Reply}
    (history : SubmitHistory request.incarnation published earlier)
    (emitted : emit request claim observation published = .ok result) :
    SubmitHistory request.incarnation result.epoch earlier := by
  obtain ⟨newer, answered⟩ := emit_evidence emitted
  have confirmed := (reply_evidence answered).1
  exact .published history (confirmed ▸ newer)

theorem emit_opens_at_reply_epoch {request : Request} {claim : Writer.Claim} {observation : Observation}
    {published : Core.Epoch} {earlier : List (Opening request.incarnation)} {result : Reply}
    (history : SubmitHistory request.incarnation published earlier)
    (emitted : emit request claim observation published = .ok result) (owner : Nat) :
    SubmitHistory request.incarnation result.epoch (⟨owner, result.epoch⟩ :: earlier) :=
  .opened (emit_advances_submit_binding history emitted)

theorem emit_fences_pre_reply_sessions (log : FencedLog) {request : Request} {claim : Writer.Claim}
    {observation : Observation} {published : Core.Epoch} {earlier : List (Opening request.incarnation)}
    {result : Reply} (history : SubmitHistory request.incarnation published earlier) (sealed : log.claimed claim)
    (emitted : emit request claim observation published = .ok result)
    {opened : Opening request.incarnation} (member : opened ∈ earlier) {call first pos : Nat}
    (applied : log.appended (opened.bind call first) pos) : pos ≤ result.cut.through := by
  obtain ⟨newer, answered⟩ := emit_evidence emitted
  exact handoff_fences log sealed answered (Nat.lt_of_le_of_lt (history.opened_epoch_le member) newer) applied

theorem emit_fresh {request : Request} {claim : Writer.Claim} {observation : Observation}
    {published seen : Core.Epoch} {result : Reply} {bound : Core.Incarnation}
    (begun : start request bound seen = .ok claim.epoch)
    (emitted : emit request claim observation published = .ok result) :
    ∀ tenure ≤ seen, tenure < result.epoch :=
  handoff_fresh begun (emit_evidence emitted).2

theorem emit_exact {request : Request} {claim : Writer.Claim} {observation : Observation}
    {published : Core.Epoch} {result : Reply} (emitted : emit request claim observation published = .ok result) :
    result.cut.through = observation.head.through ∧ result.cut.through = claim.cover :=
  handoff_exact (emit_evidence emitted).2

theorem emit_incarnation {request : Request} {claim : Writer.Claim} {observation : Observation}
    {published : Core.Epoch} {result : Reply} (emitted : emit request claim observation published = .ok result) :
    result.cut.incarnation = request.incarnation :=
  handoff_incarnation (emit_evidence emitted).2

theorem emit_progress {request : Request} {claim : Writer.Claim} {observation : Observation}
    {published : Core.Epoch} (sameIncarnation : request.incarnation = observation.head.incarnation) :
    emit request claim observation published = .ok ⟨claim.epoch, observation.head⟩ ∨
      emit request claim observation published = .error (.fenced observation.epoch) := by
  unfold emit
  split
  · exact handoff_progress sameIncarnation
  · exact Or.inr rfl

theorem emit_retry_succeeds {incarnation : Core.Incarnation} {published current next : Core.Epoch} {owner : Nat}
    (frontier : published ≤ current) (fresh : Session.nextEpoch current = some next) (head : Core.Pos) :
    let request : Request := ⟨incarnation, some current⟩
    let cut : Core.Cut := ⟨incarnation, head⟩
    start request incarnation current = .ok next ∧
      emit request ⟨owner, next, head⟩ ⟨next, cut, true⟩ published = .ok ⟨next, cut⟩ := by
  have newer := Nat.lt_of_le_of_lt frontier (Session.claim_fresh fresh)
  obtain ⟨begun, answered⟩ := handoff_retry_succeeds (bound := incarnation) (owner := owner) fresh head
  exact ⟨begun, by simpa [emit, newer] using answered⟩

theorem emit_refuses_early_publication (request : Request) (claim : Writer.Claim) (observation : Observation) :
    emit request claim observation claim.epoch = .error (.fenced observation.epoch) := by
  simp [emit]

/-- The fence bounds earlier effects even if the new owner crashes
before ledger installation or loses its reply. -/
theorem fenced_recovery (log : FencedLog) {request : Request} {claim : Writer.Claim}
    {bound : Core.Incarnation} {seen published : Core.Epoch}
    {earlier : List (Opening request.incarnation)}
    (history : SubmitHistory request.incarnation published earlier) (observed : published ≤ seen)
    (begun : start request bound seen = .ok claim.epoch) (sealed : log.claimed claim) :
    request.incarnation = bound ∧ seen < claim.epoch ∧
    (∀ opened ∈ earlier, ∀ call first pos,
      log.appended (opened.bind call first) pos → pos ≤ claim.cover) ∧
    ∀ observation result, emit request claim observation published = .ok result →
      result.cut = ⟨bound, claim.cover⟩ ∧ result.epoch = claim.epoch := by
  obtain ⟨identity, fresh⟩ := start_evidence begun
  refine ⟨identity, fresh, ?_, ?_⟩
  · intro opened member call first pos applied
    have older := Nat.lt_of_le_of_lt (Nat.le_trans (history.opened_epoch_le member) observed) fresh
    exact (log.cover_bounds_earlier claim sealed opened.owner opened.epoch pos older).2
      (log.appended_effective applied)
  · intro observation result emitted
    obtain ⟨epoch, cut, cover, same⟩ := reply_evidence (emit_evidence emitted).2
    refine ⟨?_, epoch⟩
    rw [cut, cover, ← identity, same]

/-- Even a coincident epoch and position cannot transfer a handoff
across database identities. This does not discard inherited receipts. -/
theorem replacement_refuses (request : Request) (replacement : Core.Incarnation)
    (changed : request.incarnation ≠ replacement) (seen : Core.Epoch) (claim : Writer.Claim) :
    start request replacement seen = .error .incarnationMismatch ∧
    reply request claim ⟨claim.epoch, ⟨replacement, claim.cover⟩, true⟩ =
      .error .incarnationMismatch := by
  simp [start, reply, changed]

theorem interrupted_install (epoch cover applied basis : Nat) (behind : applied < cover) :
    let pending : Session.State := ⟨.install epoch cover, epoch, applied⟩
    let waiting : Session.State := ⟨.installed epoch cover, epoch, applied⟩
    Session.step pending (.submit basis) = (pending, []) ∧
    Session.step pending (.ledgerInstalled epoch) = (waiting, [.readThrough cover]) ∧
    Session.step waiting (.submit basis) = (waiting, []) ∧
    Session.step waiting (.applied cover) =
      (⟨.writable epoch cover [], epoch, cover⟩, [.serve cover]) := by
  simp [Session.step, Session.ready_eq, Nat.ne_of_lt behind, Nat.not_lt_of_ge (Nat.le_of_lt behind),
    Nat.max_eq_right (Nat.le_of_lt behind)]

end RTDB.Writer.Handoff
