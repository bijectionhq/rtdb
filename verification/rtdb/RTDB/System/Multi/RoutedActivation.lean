import RTDB.System.Compose.RegisterHistory
import RTDB.System.Multi.WriterActivation

set_option autoImplicit false

namespace RTDB.System.Multi.WriterActivation

open Compose
open Compose.SuccessorClaim (Turn Won recipient)
open Compose.SuccessorClaim.RegisterHistory (Cursor)
open _root_.Logkeeper
open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure)
open WriterOpening (advance)

variable {V W R X D : Type} [DecidableEq W] {backend : Backend V}
  {s : State backend} {db : DatabaseId} {id : SessionId}
  {apps : DatabaseId → Database.Replica} {turn : Turn} {delivery : SuccessorClaim.Delivery}
  {S T q cover key epoch proposal : Nat} {owner : W} {calls : List Request}
  {target : Sys Nat W R X}

/-- A delivery for another nonce cannot supply this seat. The register
and even the issued request are identical in the two histories. -/
theorem wrongNonce
    (won : Won target turn delivery calls T key owner db id .none epoch cover proposal)
    (other : SuccessorClaim.Delivery) (n : Nat) (different : turn.nonce ≠ n)
    («scoped» : ∀ i, other db T key i = some proposal → i = n) :
    turn.seat T owner (recipient delivery turn.nonce key calls T) =
      some ((T, owner), epoch) ∧
    turn.seat T owner (recipient other turn.nonce key calls T) = none ∧
    ¬ Won target turn other calls T key owner db id .none epoch cover proposal := by
  have lost : other db T key turn.nonce ≠ some proposal :=
    fun sent => different («scoped» _ sent)
  exact ⟨won.leased, (won.lost_delivery other lost).2, fun bad => lost bad.delivered⟩

/-- Issue on this deployment. The register history supplies the observation,
while the private route independently names the allocator's current proposal. -/
theorem routedGrant {hash : ChainHash D R} {d0 : D} {prior : Sys Nat W R X}
    {cursor : Cursor} (capacity : Nat) (writer : W) (secret : X)
    (inj : ChainInjective hash) (h : RepeatedFence.Input hash d0 prior S q cover)
    (fresh : prior.gen T = none) (absent : prior.keys T = .absent) (draw : secret ∉ prior.drawn)
    (room : prior.ver < HeadAnnex.lastVersion) (wf : WriterFaithfulTenure prior)
    (current : wf.epochOf S ≤ prior.ver)
    (live : s.nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, prior.ver, cover⟩)
    (ticket : s.nextProposal ≤ maxProposal)
    (history : SuccessorClaim.RegisterHistory.Step cursor turn S T (prior.ver + 1))
    (sent : delivery db T (wf.writerKey writer) turn.nonce = some s.nextProposal) :
    let cmd := Database.Command.claim .none none
    let issued := s.applyCommand db id apps cmd
    let batch := emitted s (.replica db id.node cmd)
    let opened := HotPublication.nextState prior S q T cover capacity writer secret
    Next s (.replica db id.node cmd) issued ∧
    Steps hash d0 prior opened ∧
    HotPublication.Opened hash d0 opened S T cover (prior.ver + 1) writer ∧
    Won opened turn delivery batch T (wf.writerKey writer) writer db id .none
      (prior.ver + 1) cover s.nextProposal ∧
    (∃ stamp, ControlPackets.Ready opened T (prior.ver + 1) stamp cover
      (Successor.genesis writer cover capacity) RepeatedFence.votes) ∧
    issued.pending = s.pending ++ batch ∧ issued.nextProposal = s.nextProposal + 1 := by
  intro cmd issued batch opened
  obtain ⟨edge, emit, pending, allocator, _⟩ :=
    SuccessorClaim.issue (s := s) (db := db) (apps := apps) (id := id) .none live follower room ticket
  obtain ⟨path, start, won, ready, _⟩ :=
    grant capacity writer secret inj h fresh absent draw room wf current emit
      turn delivery history.observed sent
  exact ⟨edge, path, start, won, ready, pending.trans (congrArg (s.pending ++ ·) emit.symm),
    allocator⟩

/-- The selected one-recipient delivery schedule, independent of the register.
The key is the authenticated writer key, not the issuing node. -/
def dispatch (database : DatabaseId) (segment writerKey nonce ticket : Nat) : SuccessorClaim.Delivery :=
  fun d t k n =>
    if d = database ∧ t = segment ∧ k = writerKey ∧ n = nonce then some ticket else none

theorem dispatch_at (database : DatabaseId) (segment writerKey nonce ticket : Nat) :
    dispatch database segment writerKey nonce ticket database segment writerKey nonce =
      some ticket := by
  simp [dispatch]

theorem staleDispatch
    (won : Won target turn delivery calls T key owner db id .none epoch cover proposal)
    (n : Nat) (different : turn.nonce ≠ n) :
    turn.seat T owner
      (recipient (dispatch db T key n proposal) turn.nonce key calls T) = none :=
  (wrongNonce won (dispatch db T key n proposal) n different
    (by
      intro i sent
      by_cases eq : i = n
      · exact eq
      · simp [dispatch, eq] at sent)).2.1

/-- Starting at the actual follower, retain the unrelated queue and derive
the claiming replica, active ballot and counter. The adapter supplies the
matching backend action and its scoped journal observation. -/
theorem installRouted {v : Nat} {before : Ledger} {action : backend.Action} {log : backend.State}
    (live : s.nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, v, cover⟩)
    (width : v < 2 ^ 64 - 1) (ticket : s.nextProposal ≤ maxProposal)
    (won : Won target turn delivery (emitted s (.replica db id.node (.claim .none none)))
      T key owner db id .none (v + 1) cover s.nextProposal)
    (unused : Request.mk db id (.claim (v + 1) .none s.nextProposal) ∉ s.pending)
    (step : backend.machine.next s.log action log)
    (demand : backend.requires s.log action log =
      [⟨db, id, .claim (v + 1) .none s.nextProposal⟩])
    (observed : (backend.journal log db).observed id (.claimed (v + 1) cover s.nextProposal))
    (head : (backend.journal log db).view.head = cover)
    (stored : s.store.ledgers db = some before) (inv : before.image.inv)
    (fresh : ∀ old, before.image.epoch = some old → old ≤ v + 1) :
    let cmd := Database.Command.claim .none none
    let issued := s.applyCommand db id apps cmd
    Next s (.replica db id.node cmd) issued ∧
    (∀ e pos p, p < s.nextProposal →
      ¬ ∃ t, Next issued (.replica db id.node (.reply (.claimed e pos p))) t) ∧
    ∃ a b c d : State backend, ∃ ready : DatabaseId → Database.Replica,
      Next issued (.log action) a ∧
      Next a (.replica db id.node (.reply (.claimed (v + 1) cover s.nextProposal))) b ∧
      Next b (.ledger db id.node (.update before.version none (.install (v + 1)))) c ∧
      Next c (.replica db id.node (.installed (v + 1))) d ∧
      ControlEmission.Ready d db id ready (v + 1) cover s.nextProposal ∧
      d.store.ledgers db = some (advance before (v + 1)) ∧ d.log = log ∧
      d.pending = s.pending ∧ d.nextProposal = s.nextProposal + 1 := by
  intro cmd issued
  obtain ⟨edge, emit, pending, allocator, ballot, waiting⟩ :=
    SuccessorClaim.issue (s := s) (db := db) (apps := apps) (id := id) .none live follower width ticket
  let rs := update apps db (cmd.step (apps db) s.nextProposal).1
  have running : issued.nodes id.node = .running id.boot rs :=
    update_at s.nodes id.node (.running id.boot rs)
  have active : (rs db).ballot = some ⟨v + 1, s.nextProposal⟩ := by
    unfold rs
    rw [update_at]
    exact ballot
  have claiming : (rs db).writer = ⟨.claiming (v + 1) none cover, v + 1, cover⟩ := by
    unfold rs
    rw [update_at]
    exact waiting
  refine ⟨edge, fun _ _ _ lt => SuccessorClaim.delayed (id := id) (s := issued)
    (db := db) (apps := rs) running active lt, ?_⟩
  rw [emit] at won
  obtain ⟨a, b, c, d, ready, route, reply, cas, localStep, valid, paid, journal, rest, next⟩ :=
    respond (s := issued) (apps := rs) (old := s.pending) (action := action) (log := log)
      won running claiming active pending unused step demand observed head stored inv fresh
  exact ⟨a, b, c, d, ready, route, reply, cas, localStep, valid, paid, journal, rest,
    next.trans allocator⟩

end RTDB.System.Multi.WriterActivation
