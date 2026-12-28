import RTDB.Log.Contract
import Logkeeper.HotPublication
import Logkeeper.Ideal.Export
import RTDB.System.Discharge.Requests

set_option autoImplicit false

namespace RTDB.System.Compose.SuccessorClaim

open _root_.Logkeeper
open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure export_ideal_faithful)

variable {W R X D : Type} {H : ChainHash D R} {d0 : D}
  {t : Sys Nat W R X} {S T E epoch p : Nat} {writer : W}
  {db : DatabaseId} {id : SessionId} {guard : Writer.Guard}

/-- One authenticated register scope. The route associates the installed segment
and capability with the request that initiated it. Genesis alone has no boot,
proposal or guard. The seat comes from the readback, not a scan of the head. -/
def replyAt [DecidableEq W] (state : Sys Nat W R X) (routed : Nat → W → Option Request)
    (seat : Option ((Nat × W) × Nat)) :
    Option (DatabaseId × SessionId × Writer.Guard × Database.Observation) := do
  let ((segment, owner), observedEpoch) ← seat
  let g ← state.gen segment
  let req ← routed segment owner
  match req.kind with
  | .claim requested policy ticket =>
    if g.writer = owner ∧ requested = observedEpoch then
      some (req.database, req.issuer, policy, .claimed observedEpoch (g.base - 1) ticket)
    else none
  | .append .. | .head .. => none

variable {routed : Nat → W → Option Request}

theorem project [DecidableEq W] (opened : HotPublication.Opened H d0 t S T E epoch writer)
    (bound : routed T writer = some ⟨db, id, .claim epoch guard p⟩) :
    replyAt t routed (some ((T, writer), epoch)) = some (db, id, guard, .claimed epoch E p) := by
  obtain ⟨g, gen, own, base⟩ := opened.genesis
  simp [replyAt, gen, own, base, bound]

/-- Private delivery within one deployment, indexed by database, segment,
authenticated writer key and seal nonce. Only the recipient proposal crosses
this boundary. Its issuer and guard come from the deployment's own turn. -/
abbrev Delivery := DatabaseId → Nat → Nat → Nat → Option Nat

structure Turn where
  prior : HeadAnnex.Observation Nat
  live : HeadAnnex.Observation Nat
  nonce : Nat
  read : HeadAnnex.Record Nat
  seen : HeadAnnex.Record Nat

def Turn.candidate (turn : Turn) (segment : Nat) :=
  HeadAnnex.sealCandidate turn.prior segment turn.nonce true

structure Observed (turn : Turn) (S T epoch : Nat) : Prop where
  source : turn.live.record.head = S
  version : turn.live.record.version + 1 = epoch
  binds : turn.live.tag = turn.prior.tag → turn.live.record = turn.prior.record
  matched : turn.live.tag = turn.prior.tag
  first : HeadAnnex.AnnexWrites (turn.candidate T).replacement turn.read
  second : HeadAnnex.AnnexWrites turn.read turn.seen

/-- A schedule with two intervening annex writes. The original observation
and the private delivery remain inputs, even when both reads are available. -/
def annexTurn (prior : HeadAnnex.Observation Nat) (T nonce : Nat)
    (a b : HeadAnnex.Bytes) : Turn :=
  let sent := (HeadAnnex.sealCandidate prior T nonce true).replacement
  let read := HeadAnnex.annexCandidate sent a
  ⟨prior, prior, nonce, read, HeadAnnex.annexCandidate read b⟩

theorem observed_annex (prior : HeadAnnex.Observation Nat) (T nonce : Nat)
    (a b : HeadAnnex.Bytes) :
    Observed (annexTurn prior T nonce a b) prior.record.head T (prior.record.version + 1) :=
  ⟨rfl, rfl, fun _ => rfl, rfl, .step (.refl _) a, .step (.refl _) b⟩

/-- Only the initiating claim can consume this delivery. In particular an
append reusing its proposal cannot be mistaken for the opening call. -/
def recipient (delivery : Delivery) (nonce key : Nat) (calls : List Request)
    (segment : Nat) : Option Request := do
  let req ← calls.head?
  match req.kind with
  | .claim _ _ ticket =>
    if delivery req.database segment key nonce = some ticket then some req else none
  | .append .. | .head .. => none

def routedCall [DecidableEq W] (delivery : Delivery) (nonce key : Nat) (calls : List Request)
    (writer : W) (segment : Nat) (owner : W) : Option Request :=
  if owner = writer then recipient delivery nonce key calls segment else none

def Turn.boot (turn : Turn) (segment : Nat) (owner : W) (call : Option Request) :=
  WriterLifecycle.start (call.map fun _ => (segment, owner))
    (HotPublication.judge (turn.candidate segment).replacement turn.read)

def Turn.seat (turn : Turn) (segment : Nat) (owner : W) (call : Option Request) :=
  (turn.boot segment owner call).bind fun core =>
    HotPublication.lease (turn.candidate segment).replacement.version core turn.seen

/-- Evidence at opening, before any boundary, admission grant or ledger
installation. The writer binding authenticates a key, not a process. -/
structure Won [DecidableEq W] (state : Sys Nat W R X) (turn : Turn) (delivery : Delivery)
    (calls : List Request) (T key : Nat) (writer : W) (db : DatabaseId) (id : SessionId)
    (guard : Writer.Guard) (epoch cover p : Nat) : Prop where
  issued : calls = [⟨db, id, .claim epoch guard p⟩]
  observed : Observed turn turn.live.record.head T epoch
  owner : ∃ wf : WriterFaithfulTenure state, wf.opener epoch = some T ∧
    wf.writerKey writer = key ∧ wf.ownerOf T = key
  put : HeadAnnex.comparePut turn.live (turn.candidate T) = some (turn.candidate T).replacement
  version : (turn.candidate T).replacement.version = epoch
  routed : recipient delivery turn.nonce key calls T = some ⟨db, id, .claim epoch guard p⟩
  started : turn.boot T writer (recipient delivery turn.nonce key calls T) =
    some ⟨.live (T, writer), false⟩
  leased : turn.seat T writer (recipient delivery turn.nonce key calls T) = some ((T, writer), epoch)
  reply : replyAt state (routedCall delivery turn.nonce key calls writer)
    (turn.seat T writer (recipient delivery turn.nonce key calls T)) =
    some (db, id, guard, .claimed epoch cover p)

/-- The conditional action and both reads are supplied by the same scoped
register history. They need not all observe the same version. -/
theorem refine_issued [DecidableEq W] {V : Type} {backend : Backend V}
    {s : State backend} {action : Action backend}
    (opened : HotPublication.Opened H d0 t S T E epoch writer)
    (inj : ChainInjective H) (reach : Reachable H d0 t)
    (wf : WriterFaithfulTenure t) (opener : wf.opener epoch = some T)
    (issued : emitted s action = [⟨db, id, .claim epoch guard p⟩])
    (turn : Turn) (delivery : Delivery) (observed : Observed turn S T epoch)
    (delivered : delivery db T (wf.writerKey writer) turn.nonce = some p) :
    (export_ideal_faithful inj reach wf _root_.id).claimed ⟨wf.writerKey writer, epoch, E⟩ ∧
    Won t turn delivery (emitted s action) T (wf.writerKey writer) writer db id guard epoch E p := by
  obtain ⟨put, _, version, started, leased⟩ := opened.delivered turn.prior turn.live turn.nonce
    turn.read turn.seen observed.source observed.version observed.binds observed.matched
    observed.first observed.second
  obtain ⟨g, gen, own, base⟩ := opened.genesis
  obtain ⟨time, installed⟩ := opened.installed
  have owner := (wf.ownerMatchesGenesis T time g installed gen).trans (congrArg wf.writerKey own)
  have bound : recipient delivery turn.nonce (wf.writerKey writer) (emitted s action) T =
      some ⟨db, id, .claim epoch guard p⟩ := by
    simp [recipient, issued, delivered]
  have seat : turn.seat T writer
      (recipient delivery turn.nonce (wf.writerKey writer) (emitted s action) T) =
      some ((T, writer), epoch) := by
    rw [bound]
    exact leased
  refine ⟨⟨T, g, opener, owner, gen, ?_⟩,
    issued, ?_, ⟨wf, opener, rfl, owner⟩, put, version, bound, ?_, seat, ?_⟩
  · change E = g.base - 1
    simp [base]
  · rw [observed.source]
    exact observed
  · rw [bound]
    exact started
  · rw [seat]
    apply project opened
    simpa [routedCall] using bound

/-- The issued claim, fenced keeper and observed register have one common
target. The installation does not require the caller to exhibit a winning
partition or a seat. Delivery remains scoped to this writer and nonce. -/
theorem next_issued [DecidableEq W] {V : Type} {backend : Backend V}
    {state : State backend} {action : Action backend} {s : Sys Nat W R X} {q : Nat}
    (capacity : Nat) (writer : W) (key : X)
    (inj : ChainInjective H) (h : RepeatedFence.Input H d0 s S q E)
    (fresh : s.gen T = none) (absent : s.keys T = .absent) (draw : key ∉ s.drawn)
    (room : s.ver < HeadAnnex.lastVersion) (wf : WriterFaithfulTenure s)
    (current : wf.epochOf S ≤ s.ver)
    (issued : emitted state action = [⟨db, id, .claim (s.ver + 1) guard p⟩])
    (turn : Turn) (delivery : Delivery) (observed : Observed turn S T (s.ver + 1))
    (delivered : delivery db T (wf.writerKey writer) turn.nonce = some p) :
    let u := HotPublication.nextState s S q T E capacity writer key
    Steps H d0 s u ∧ HotPublication.Opened H d0 u S T E (s.ver + 1) writer ∧
      Won u turn delivery (emitted state action) T (wf.writerKey writer) writer db id guard
        (s.ver + 1) E p := by
  obtain ⟨path, opened, nextWf, _, opener, keys⟩ :=
    HotPublication.next_open capacity writer key inj h fresh absent draw room wf current
  have sent : delivery db T (nextWf.writerKey writer) turn.nonce = some p := by
    rw [keys]
    exact delivered
  have won := (refine_issued opened inj (path.reachable h.reached) nextWf opener issued
    turn delivery observed sent).2
  rw [keys] at won
  exact ⟨path, opened, won⟩

variable {turn : Turn} {delivery : Delivery} {key : Nat}

theorem Won.delivered [DecidableEq W] {calls : List Request}
    (won : Won t turn delivery calls T key writer db id guard epoch E p) :
    delivery db T key turn.nonce = some p := by
  by_cases sent : delivery db T key turn.nonce = some p
  · exact sent
  · have bound := won.routed
    simp [won.issued, recipient, sent] at bound

/-- Two recipients for the same scoped preparation in one deployment
must be the very same issuing turn. No equality of proposals is assumed. -/
theorem Won.unique [DecidableEq W] {V : Type} {backend : Backend V}
    (run : Run (machine backend)) {i j q e cover : Nat} {other : SessionId}
    {policy : Writer.Guard}
    (first : Won t turn delivery (emitted (run.state i) (run.action i))
      T key writer db id guard epoch E p)
    (second : Won t turn delivery (emitted (run.state j) (run.action j))
      T key writer db other policy e cover q) :
    i = j ∧ id = other ∧ guard = policy ∧ epoch = e ∧ p = q := by
  have ticket := Option.some.inj (first.delivered.symm.trans second.delivered)
  subst q
  have a : Request.mk db id (.claim epoch guard p) ∈ emitted (run.state i) (run.action i) := by
    rw [first.issued]
    exact List.mem_cons_self
  have b : Request.mk db other (.claim e policy p) ∈ emitted (run.state j) (run.action j) := by
    rw [second.issued]
    exact List.mem_cons_self
  obtain ⟨same, eq⟩ := Discharge.claim_proposal_unique run a b
  cases eq
  exact ⟨same, rfl, rfl, rfl, rfl⟩

/-- A ballot surviving to an append identifies this exact claim turn, even
with unrelated requests pending or a later incarnation on the same node. -/
theorem Won.append_origin [DecidableEq W] {V : Type} {backend : Backend V}
    (run : Run (machine backend)) {claimTime sendTime pos e : Nat}
    {target : DatabaseId} {issuer : SessionId} {digest : Core.Digest}
    (won : Won t turn delivery (emitted (run.state claimTime) (run.action claimTime))
      T key writer db id guard epoch E p)
    (send : Request.mk target issuer (.append e pos p digest) ∈
      emitted (run.state sendTime) (run.action sendTime)) :
    claimTime < sendTime ∧ target = db ∧ issuer = id ∧ e = epoch := by
  obtain ⟨earlier, before, policy, source⟩ := append_follows_claim run send
  have claim : Request.mk db id (.claim epoch guard p) ∈
      emitted (run.state claimTime) (run.action claimTime) := by
    rw [won.issued]
    exact List.mem_cons_self
  obtain ⟨same, eq⟩ := Discharge.claim_proposal_unique run source claim
  cases eq
  exact ⟨same ▸ before, rfl, rfl, rfl⟩

theorem Won.recycled_node [DecidableEq W] {V : Type} {backend : Backend V}
    (run : Run (machine backend)) {claimTime sendTime node boot pos e : Nat}
    {target : DatabaseId} {digest : Core.Digest}
    (won : Won t turn delivery (emitted (run.state claimTime) (run.action claimTime))
      T key writer db ⟨node, boot⟩ guard epoch E p) :
    Request.mk target ⟨node, boot + 1⟩ (.append e pos p digest) ∉
      emitted (run.state sendTime) (run.action sendTime) := by
  intro send
  exact Nat.succ_ne_self boot (congrArg SessionId.boot (won.append_origin run send).2.2.1)

/-- Leave the CAS and both authenticated observations unchanged. Without
delivery to this proposal the same public history supplies no seat. -/
theorem Won.lost_delivery [DecidableEq W] {calls : List Request}
    (won : Won t turn delivery calls T key writer db id guard epoch E p)
    (other : Delivery) (lost : other db T key turn.nonce ≠ some p) :
    turn.seat T writer (recipient delivery turn.nonce key calls T) = some ((T, writer), epoch) ∧
    turn.seat T writer (recipient other turn.nonce key calls T) = none := by
  refine ⟨won.leased, ?_⟩
  have missing : recipient other turn.nonce key calls T = none := by
    simp [won.issued, recipient, lost]
  rw [missing]
  rfl

/-- Delay settlement alone. Even with the very same recipient, successful
conditional write and final head read, a stale first read cannot create
the local core. This is a cut before evidence arrives, not a lost CAS. -/
theorem Won.before_settlement [DecidableEq W] {calls : List Request}
    (won : Won t turn delivery calls T key writer db id guard epoch E p)
    (fresh : turn.prior.record.nonce ≠ turn.nonce) :
    let early := { turn with read := turn.prior.record }
    let call := recipient delivery turn.nonce key calls T
    let route := routedCall delivery turn.nonce key calls writer
    HeadAnnex.comparePut early.live (early.candidate T) = some (early.candidate T).replacement ∧
      early.seen = turn.seen ∧
      early.boot T writer call = none ∧
      replyAt t route (early.seat T writer call) = none ∧
      replyAt t route (turn.seat T writer call) = some (db, id, guard, .claimed epoch E p) := by
  intro early call route
  have stopped : early.boot T writer call = none := by
    unfold call
    rw [won.routed]
    exact (HotPublication.unresolved (T := T) turn.prior turn.nonce writer fresh).2.2.2.1
  refine ⟨won.put, rfl, stopped, ?_, won.reply⟩
  unfold Turn.seat
  rw [stopped] <;> rfl

theorem competitor_no_seat (turn : Turn) (T : Nat) (writer : W) (call : Request)
    (changed : turn.prior.tag ≠ turn.live.tag) (other : turn.live.record.nonce ≠ turn.nonce)
    (next : turn.live.record.version = turn.prior.record.version + 1)
    (read : turn.read = turn.live.record) :
    HeadAnnex.comparePut turn.live (turn.candidate T) = none ∧
    turn.seat T writer (some call) = none := by
  obtain ⟨refused, _, lost⟩ := HotPublication.competitor (T := T) turn.prior turn.live
    turn.nonce writer changed other next
  have stopped : turn.boot T writer (some call) = none := by
    unfold Turn.boot
    rw [read]
    exact lost
  refine ⟨refused, ?_⟩
  unfold Turn.seat
  rw [stopped] <;> rfl

/-- A self-seal at a higher version can still lease the continuing
writer. That observation cannot answer a fresh claim for the new version. -/
theorem self_seal [DecidableEq W] (state : Sys Nat W R X)
    (seen : HeadAnnex.Record Nat) (old : Nat) (writer : W)
    (kept : seen.writerEpoch = some old) (later : old < seen.version)
    (bound : routed seen.head writer = some ⟨db, id, .claim seen.version guard p⟩) :
    let core : WriterLifecycle.Core (Nat × W) := ⟨.live (seen.head, writer), false⟩
    HotPublication.lease seen.version core seen = some ((seen.head, writer), old) ∧
    replyAt state routed (HotPublication.lease seen.version core seen) = none := by
  intro core
  have lease : HotPublication.lease seen.version core seen = some ((seen.head, writer), old) := by
    simp [HotPublication.lease, core, kept]
  refine ⟨lease, ?_⟩
  rw [lease]
  cases gen : state.gen seen.head <;> simp [replyAt, gen, bound, Nat.ne_of_gt later]

theorem no_seat_no_reply [DecidableEq W] (state : Sys Nat W R X)
    (calls : Nat → W → Option Request) : replyAt state calls none = none := rfl

theorem reply_unique [DecidableEq W] (opened : HotPublication.Opened H d0 t S T E epoch writer)
    (bound : routed T writer = some ⟨db, id, .claim epoch guard p⟩)
    {otherDb : DatabaseId} {other : SessionId} {policy : Writer.Guard} {e cover q : Nat}
    (reply : replyAt t routed (some ((T, writer), epoch)) =
      some (otherDb, other, policy, .claimed e cover q)) :
    db = otherDb ∧ id = other ∧ guard = policy ∧ epoch = e ∧ E = cover ∧ p = q := by
  rw [project opened bound] at reply
  cases reply
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem wrong_epoch_no_reply [DecidableEq W] (opened : HotPublication.Opened H d0 t S T E epoch writer)
    {other : Nat} (different : other ≠ epoch)
    (bound : routed T writer = some ⟨db, id, .claim other guard p⟩) :
    replyAt t routed (some ((T, writer), epoch)) = none := by
  obtain ⟨g, gen, _, _⟩ := opened.genesis
  simp [replyAt, gen, bound, different]

end RTDB.System.Compose.SuccessorClaim
