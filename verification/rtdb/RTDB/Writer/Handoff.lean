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

theorem handoff_fresh {request : Request} {claim : Writer.Claim} {observation : Observation}
    {result : Reply} {bound : Core.Incarnation} {seen : Core.Epoch}
    (begun : start request bound seen = .ok claim.epoch)
    (answered : reply request claim observation = .ok result) :
    ∀ tenure ≤ seen, tenure < result.epoch := by
  intro tenure earlier
  have picked : Session.nextEpoch seen = some claim.epoch := by
    unfold start at begun
    split at begun
    · cases begun
    · split at begun
      · cases begun
      · split at begun <;> simp_all
  rw [(reply_evidence answered).1]
  exact Nat.lt_of_le_of_lt earlier (Session.claim_fresh picked)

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
    Core.Resolve.Receipt.admit receipts repeated now body = .original pos result ∧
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

end RTDB.Writer.Handoff
