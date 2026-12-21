import Logkeeper.RecurringPublication
import Logkeeper.ControlPackets
import RTDB.System.Multi.NativeGrant

set_option autoImplicit false

namespace RTDB.System.Multi.WriterActivation

open Compose
open _root_.Logkeeper
open _root_.Logkeeper.Ideal (Sys Steps Reachable ChainInjective Committed Acked history)
open WriterOpening (writable advance postOpen Reporter)
open RecoveredImage (Closure Material outstanding)

variable {V : Type} {backend : Backend V} {s : State backend} {db : DatabaseId}
  {id : SessionId} {apps : DatabaseId → Database.Replica} {epoch cover proposal : Nat}

/-- The reply at the replayed cover requests installation.
Only the two following turns make the boundary transport ready. -/
theorem activate {before : Ledger}
    (live : s.nodes id.node = .running id.boot apps)
    (writer : (apps db).writer = ⟨.install epoch cover, epoch, cover⟩)
    (ballot : (apps db).ballot = some ⟨epoch, proposal⟩)
    (head : (backend.journal s.log db).view.head = cover)
    (stored : s.store.ledgers db = some before) (inv : before.image.inv)
    (fresh : ∀ old, before.image.epoch = some old → old ≤ epoch) :
    ∃ b c : State backend, ∃ ready : DatabaseId → Database.Replica,
      Next s (.ledger db id.node (.update before.version none (.install epoch))) b ∧
      Next b (.replica db id.node (.installed epoch)) c ∧
      ControlEmission.Ready c db id ready epoch cover proposal ∧
      c.store.ledgers db = some (advance before epoch) ∧ c.log = s.log ∧
      c.pending = s.pending ∧ c.nextProposal = s.nextProposal := by
  have cas : Ledger.Next (s.store.ledgers db) (.update before.version none (.install epoch))
      (some (advance before epoch)) := by
    rw [stored]
    exact WriterOpening.installLedger before epoch inv fresh
  let b := { s with store := s.store.updateLedger db cas }
  let c := b.applyCommand db id apps (.installed epoch)
  let ready := update apps db (writable (apps db) epoch cover)
  have current : b.store.ledgers db = some (advance before epoch) := by
    simp [b, Store.updateLedger]
  obtain ⟨_, done⟩ := WriterOpening.atCover (apps db) epoch cover b.nextProposal
    (by rw [writer]) (by rw [writer])
  have same : ready db = writable (apps db) epoch cover := update_at _ _ _
  refine ⟨b, c, ready, .ledger live ⟨cover, by rw [writer]⟩ cas (by trivial),
    .replica (s := b) live ⟨_, current, rfl⟩ (by simp [done]),
    ⟨?_, ?_, ?_, ?_, ⟨_, current, rfl⟩⟩, current, rfl, ?_, ?_⟩
  · simp [c, State.applyCommand, done, ready]
  · rw [same] <;> rfl
  · rw [same]
    exact head.symm
  · rw [same]
    exact ballot
  · change c.pending = b.pending
    simp [c, State.applyCommand, done]
  · change c.nextProposal = b.nextProposal
    simp [c, State.applyCommand, done]

private theorem appliedLedger {before : Ledger} {after : Option Ledger}
    {op : Reclaim.Op} {result : Reclaim.State}
    (ok : Reclaim.apply before.image none op = .ok result)
    (edge : Ledger.Next (some before) (.update before.version none op) after) :
    after = some ⟨before.version + 1, result⟩ := by
  cases edge with
  | update applied => rw [ok] at applied; cases applied; rfl
  | lostCAS changed => exact False.elim (changed rfl)
  | refused failed => rw [ok] at failed; contradiction

private theorem staleInstall {before : Ledger} {expected rival : Nat} {after : Option Ledger}
    (stale : before.version ≠ expected)
    (edge : Ledger.Next (some before) (.update expected none (.install rival)) after) :
    after = some before := by
  cases edge with
  | update _ => exact False.elim (stale rfl)
  | lostCAS _ | refused _ => rfl

/-- An install action alone also admits a lost CAS or a refusal.
The incoming image and the expected version rule out both branches.
A competitor reusing that version can only leave the new image untouched. -/
theorem handoff {before : Ledger} {b c : State backend} {node : NodeId}
    (stored : s.store.ledgers db = some before) (inv : before.image.inv)
    (fresh : ∀ old, before.image.epoch = some old → old ≤ epoch)
    (paid : Next s (.ledger db node (.update before.version none (.install epoch))) b)
    (localStep : Next b (.replica db node (.installed epoch)) c) :
    c.log = s.log ∧ c.store.objects = s.store.objects ∧
    c.store.ledgers db = some (advance before epoch) ∧
    (∀ other, other ≠ db → c.store.ledgers other = s.store.ledgers other) ∧
    ∀ rival after, Ledger.Next (c.store.ledgers db)
      (.update before.version none (.install rival)) after → after = c.store.ledgers db := by
  have ok := WriterOpening.installImage before epoch inv fresh
  cases localStep
  cases paid with
  | ledger _ _ applied _ =>
    have edge := applied
    rw [stored] at edge
    have image := appliedLedger (before := before) ok edge
    have current : (s.store.updateLedger db applied).ledgers db =
        some (advance before epoch) := (update_at s.store.ledgers db _).trans image
    refine ⟨rfl, rfl, current, ?_, ?_⟩
    · intro other different
      exact update_elsewhere s.store.ledgers different _
    · intro rival after competing
      change Ledger.Next ((s.store.updateLedger db applied).ledgers db) _ after at competing
      change after = (s.store.updateLedger db applied).ledgers db
      rw [current] at competing ⊢
      exact staleInstall (before := advance before epoch) (Nat.succ_ne_self _) competing

variable {W X D : Type} {H : D → Option (Core.Framed V) → D} {d0 : D}
  {u : Sys Nat W (Option (Core.Framed V)) X}
  {S T key time : Nat} {writer : W} {turn : SuccessorClaim.Turn}
  {delivery : SuccessorClaim.Delivery} {calls : List Request}

/-- The opening and the emitted control use the same issuer, ballot and cover.
Counting the writer fact follows the two admissions. -/
theorem boundary [DecidableEq W] {g : Ideal.Genesis Nat W} {votes : Nat → Bool}
    (won : SuccessorClaim.Won u turn delivery calls T key writer db id .none epoch cover proposal)
    (opened : HotPublication.Opened H d0 u S T cover epoch writer)
    (inj : ChainInjective H) (reach : Reachable H d0 u)
    (ready : ControlEmission.Ready s db id apps epoch cover proposal)
    (head : (backend.journal s.log db).view.head = cover)
    (pair : ControlPackets.Ready u T epoch time cover g votes)
    (f : Core.Framed V) (pos : f.pos = cover + 1)
    (room : cover + 1 ≤ g.lastAllowed) (fits : cover < 2 ^ 64 - 1) :
    let cmd := Database.Command.submit cover f.stored.digest
    let q := ControlPackets.quorum u T cover (some f)
    let t := ControlPackets.report u T cover (some f) votes
    turn.seat T writer (SuccessorClaim.recipient delivery turn.nonce key calls T) =
      some ((T, writer), epoch) ∧
    g.writer = writer ∧ g.base = f.pos ∧
    Next s (.replica db id.node cmd) (s.applyCommand db id apps cmd) ∧
    emitted s (.replica db id.node cmd) = [⟨db, id, .append epoch f.pos proposal f.stored.digest⟩] ∧
    Steps H d0 u q ∧ Committed q T f.pos ∧ ¬ Acked q T f.pos ∧
    Ideal.Step H d0 q t ∧ Acked t T f.pos ∧ history t f.pos = some f ∧
    ControlPackets.Ready t T epoch time f.pos g votes := by
  intro cmd q t
  obtain ⟨header, gen, own, base⟩ := opened.genesis
  have eq := Option.some.inj (gen.symm.trans pair.gen)
  subst header
  obtain ⟨submit, send⟩ := ready.emit f (by rw [head]; exact fits)
  rw [head] at submit send
  obtain ⟨w, a, b, committed, _, count, _, ack⟩ := pair.packet H d0 (some f) room
  rw [pos]
  refine ⟨won.leased, own, base, submit, send, .tail (.tail (.tail .refl w) a) b,
    committed, pair.unreported inj reach (some f), count, ⟨_, ack⟩, ?_, pair.advance (some f)⟩
  have hot : t.head = .hot T := opened.hot
  unfold history
  rw [hot]
  exact pair.slot (some f)

/-- The adapter implements the boundary action and observes its readback.
Derive the two inputs to service at the same frame, including the actual
post-replay replica. The earlier quorum cut has no writer report. -/
theorem replay [DecidableEq W] {g : Ideal.Genesis Nat W} {votes : Nat → Bool}
    (won : SuccessorClaim.Won u turn delivery calls T key writer db id .none epoch cover proposal)
    (opened : HotPublication.Opened H d0 u S T cover epoch writer)
    (inj : ChainInjective H) (reach : Reachable H d0 u)
    (ready : ControlEmission.Ready s db id apps epoch cover proposal)
    (head : (backend.journal s.log db).view.head = cover)
    (pair : ControlPackets.Ready u T epoch time cover g votes)
    (f : Core.Framed V) (pos : f.pos = cover + 1)
    (room : cover + 1 ≤ g.lastAllowed) (fits : cover < 2 ^ 64 - 1)
    (action : backend.Action) (log : backend.State)
    (fresh : SuccessorAppend.request db id epoch cover proposal f ∉ s.pending)
    (step : backend.machine.next s.log action log)
    (demand : backend.requires s.log action log =
      [SuccessorAppend.request db id epoch cover proposal f])
    (growth : (backend.journal log db).view.history =
      (backend.journal s.log db).view.history ++ [some f])
    (floor : (backend.journal log db).view.floor ≤ cover)
    (decoded : (backend.journal log db).replayError cover (cover + 1) = none)
    (observed : (backend.journal log db).observed id
      (.readBack epoch (cover + 1) f.stored.digest true)) :
    let q := ControlPackets.quorum u T cover (some f)
    let t := ControlPackets.report u T cover (some f) votes
    Committed q T (cover + 1) ∧ ¬ Acked q T (cover + 1) ∧
    Steps H d0 u t ∧ Acked t T (cover + 1) ∧ history t (cover + 1) = some f ∧
    ControlPackets.Ready t T epoch time (cover + 1) g votes ∧
    ∃ sent placed played done : State backend, ∃ rs : DatabaseId → Database.Replica,
      Next s (.replica db id.node (.submit cover f.stored.digest)) sent ∧
      Next sent (.log action) placed ∧
      Next placed (.replica db id.node (.replay (cover + 1))) played ∧
      Next played (.replica db id.node (SuccessorAppend.reply epoch cover f)) done ∧
      ControlEmission.Ready done db id rs epoch cover proposal ∧
      (backend.journal done.log db).view.head = cover + 1 ∧
      done.store = s.store ∧ done.pending = s.pending ∧ done.nextProposal = s.nextProposal := by
  intro q t
  obtain ⟨_, _, _, _, _, path, committed, silent, count, ack, slot, sync⟩ :=
    boundary won opened inj reach ready head pair f pos room fits
  rw [pos] at committed silent ack slot sync
  have execution := ControlEmission.execute s db id apps epoch cover proposal f action log
    ready (by rw [head]; exact pos) (by rw [head]; exact fresh) (by rw [head]; exact fits)
    step (by rw [head]; exact demand) growth (by rw [head]; exact floor)
    (by rw [head]; exact decoded) (by rw [head]; exact observed)
  rw [head] at execution
  obtain ⟨send, _, _, place, _, _, play, _, answer, _, active, pending, store, allocator,
    tip, _⟩ := execution
  exact ⟨committed, silent, path.tail count, ack, slot, sync, _, _, _, _, _, send, place,
    play, answer, active, tip, store, pending, allocator⟩

/-- After replay of the counted boundary, use a fresh seat sample.
On this schedule closure adds no records. Payment is bounded by the local
mark, so a separate per-entry bound at the opened version is unnecessary. -/
theorem serve {E : Type} {g : Ideal.Genesis Nat W} {votes : Nat → Bool}
    (ready : ControlEmission.Ready s db id apps epoch cover proposal)
    (head : (backend.journal s.log db).view.head = cover + 1)
    (pair : ControlPackets.Ready u T epoch time (cover + 1) g votes)
    (counted : Acked u T (cover + 1))
    (pool : DatabaseId → Nat) (scope : pool db = u.pool)
    (read : NativeGrant.ReadSeat) (retired : Nat) (fresh : retired < epoch)
    (found : read db id.node = some ⟨id.boot, u.pool, epoch, .serving retired⟩)
    (member : Nat) (database : Nat → DatabaseId) (same : database member = db)
    (basis : StreamBasis) (reserved : Nat)
    (within : reserved ≤ cover + 1 + basis.offset)
    (room : cover + 1 + basis.offset < 18446744073709551615)
    (m : Material) (family : List Closure) (ledger : RecoveredImage.Ledger)
    (current : ∀ mark, ledger.marked member = some mark → mark ≤ cover + 1 + basis.offset)
    (paid : ∀ d ∈ m.owed ++ family, ∃ e ∈ ledger.entries, e.member = member ∧
      (∃ mark, ledger.marked member = some mark ∧ e.version ≤ mark) ∧
      (d.issuer, d.position) ∈ e.resolves)
    (hold : Except E RecoveredImage.Ledger) (held : hold = .ok ledger)
    (send : Reporter E) (sample : RecoveredImage.Ledger → Except E Due.Report.Input)
    (input : Due.Report.Input) (sampled : sample ledger = .ok input)
    (reported : send ⟨epoch, .sealed (cover + 1)⟩ (Due.Report.derive input .serving) = .ok ()) :
    let tip := cover + 1
    let version := tip + basis.offset
    u.head = .hot T ∧ Acked u T tip ∧ (apps db).writer.applied = tip ∧
    outstanding member version ledger (m.owed ++ family) = [] ∧
    ServingAuthority.permits basis epoch tip reserved version (tip + 1) hold (some send) sample
      (NativeGrant.current s pool read (database member) id epoch) ∧
    ∀ err : E, ¬ ServingAuthority.permits basis epoch tip reserved version (tip + 1)
      (.error err) (some send) sample (NativeGrant.current s pool read db id epoch) := by
  intro tip version
  have clear : outstanding member version ledger (m.owed ++ family) = [] := by
    apply WriterOpening.closed
    intro d owed
    obtain ⟨e, mem, localEntry, ⟨mark, marked, bound⟩, resolves⟩ := paid d owed
    exact ⟨e, mem, localEntry, Nat.le_trans bound (current mark marked),
      ⟨mark, marked, bound⟩, resolves⟩
  refine ⟨pair.hot, counted, ready.cursor.trans head, clear, ?_, ?_⟩
  · rw [same, ServingAuthority.permits_iff]
    refine ⟨(basis.contiguous_grant tip reserved).mpr ⟨within, room⟩, ?_, ?_⟩
    · simp [postOpen, held, sampled, tip, reported]
    · apply (NativeGrant.exact_scope pool read ready.running).mpr
      exact ⟨retired, by rw [scope]; exact found, fresh⟩
  · intro err
    rw [ServingAuthority.permits_iff]
    simp [postOpen]

/-- Serving alone cannot settle another key. A failed configured report
prevents even this permission at the same replay and ledger cut. -/
theorem settle {E K B : Type} [DecidableEq K] {basis : StreamBasis}
    {tip reserved version : Nat} {ledger : RecoveredImage.Ledger}
    {send : Reporter E} {sample : RecoveredImage.Ledger → Except E Due.Report.Input}
    {current : ServingAuthority.Current}
    (permission : ServingAuthority.permits basis epoch tip reserved version (tip + 1)
      (.ok ledger) (some send) sample (current db id epoch))
    (w : Schedule.W) (window : Writer.Window.State K B)
    (k : K) (receipt : Writer.Window.Receipt B)
    (same : w.seatPhase epoch = postOpen epoch tip (.ok ledger) (some send) sample)
    (applied : w.rs.lsn = tip) (cursor : window.position = tip + 1)
    (pending : window.staged k = some receipt) :
    ¬ Schedule.HeldPrefix w window epoch epoch epoch tip (some epoch) ∧
    (Schedule.HeldPrefix w (Writer.Window.acknowledge window k) epoch epoch epoch tip
      (some epoch) ↔ ∀ j, j ≠ k → window.staged j = none) ∧
    ∀ input, sample ledger = .ok input → ∀ err : E,
      send ⟨epoch, .sealed tip⟩ (Due.Report.derive input .serving) ≠ .error err := by
  have phase := (ServingAuthority.permits_iff.mp permission).2.1
  have cleared := Schedule.settled_decision_prefix w window epoch k receipt
    (Schedule.seatPhase_serving (same.trans phase)) (by rw [applied, cursor]) pending
  rw [applied] at cleared
  refine ⟨cleared.1, cleared.2, ?_⟩
  intro input sampled err failed
  exact ServingAuthority.failedReport ledger send input err sampled failed permission

/-- Redeem exactly the routed ballot, preserving unrelated pending calls.
The backend adapter supplies its transition and observation for this winner.
The reply cut still precedes both ledger installation and the control. -/
theorem respond [DecidableEq W] {old : List Request} {action : backend.Action}
    {log : backend.State} {before : Ledger}
    (won : SuccessorClaim.Won u turn delivery calls T key writer db id .none epoch cover proposal)
    (live : s.nodes id.node = .running id.boot apps)
    (waiting : (apps db).writer = ⟨.claiming epoch none cover, epoch, cover⟩)
    (ballot : (apps db).ballot = some ⟨epoch, proposal⟩)
    (pending : s.pending = old ++ calls)
    (unused : Request.mk db id (.claim epoch .none proposal) ∉ old)
    (step : backend.machine.next s.log action log)
    (demand : backend.requires s.log action log = calls)
    (observed : (backend.journal log db).observed id (.claimed epoch cover proposal))
    (head : (backend.journal log db).view.head = cover)
    (stored : s.store.ledgers db = some before) (inv : before.image.inv)
    (fresh : ∀ prior, before.image.epoch = some prior → prior ≤ epoch) :
    ∃ a b c d : State backend, ∃ ready : DatabaseId → Database.Replica,
      Next s (.log action) a ∧
      Next a (.replica db id.node (.reply (.claimed epoch cover proposal))) b ∧
      Next b (.ledger db id.node (.update before.version none (.install epoch))) c ∧
      Next c (.replica db id.node (.installed epoch)) d ∧
      ControlEmission.Ready d db id ready epoch cover proposal ∧
      d.store.ledgers db = some (advance before epoch) ∧ d.log = log ∧
      d.pending = old ∧ d.nextProposal = s.nextProposal := by
  rw [won.issued] at pending demand
  obtain ⟨route, reply, queue, allocator, _, journal, rs, running, install, ticket⟩ :=
    SuccessorClaim.respondKeeping live waiting ballot pending unused step demand
      (Nat.le_refl cover) observed
  obtain ⟨c, d, ready, cas, localStep, active, updated, kept, rest, next⟩ :=
    activate running install ticket head stored inv fresh
  exact ⟨_, _, c, d, ready, route, reply, cas, localStep, active, updated,
    kept.trans journal, rest.trans queue, next.trans allocator⟩

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure)

private theorem inherited {R : Type} {prior : Sys Nat W R X} {q capacity : Nat}
    {owner : W} {secret : X} (hot : prior.head = .hot S) (p : Nat) (bound : p ≤ cover) :
    history (HotPublication.nextState prior S q T cover capacity owner secret) p =
      history prior p := by
  change Ideal.upd prior.log T (fun i => if i ≤ cover then prior.log S i else prior.log T i)
    T p = history prior p
  simp [history, hot, bound]

/-- A single target for the deployment Grant and the first packet.
Neither a winner nor synchronized successor voters are inputs.
The historical equality below is logical, including positions below a trim. -/
theorem grant [DecidableEq W] {R : Type} {hash : D → R → D} {prior : Sys Nat W R X}
    {q : Nat} {action : Action backend} {guard : Writer.Guard}
    (capacity : Nat) (owner : W) (secret : X)
    (inj : ChainInjective hash) (h : RepeatedFence.Input hash d0 prior S q cover)
    (fresh : prior.gen T = none) (absent : prior.keys T = .absent) (draw : secret ∉ prior.drawn)
    (room : prior.ver < HeadAnnex.lastVersion) (wf : WriterFaithfulTenure prior)
    (current : wf.epochOf S ≤ prior.ver)
    (issued : emitted s action = [⟨db, id, .claim (prior.ver + 1) guard proposal⟩])
    (observations : SuccessorClaim.Turn) (route : SuccessorClaim.Delivery)
    (observed : SuccessorClaim.Observed observations S T (prior.ver + 1))
    (delivered : route db T (wf.writerKey owner) observations.nonce = some proposal) :
    let target := HotPublication.nextState prior S q T cover capacity owner secret
    Steps hash d0 prior target ∧
    HotPublication.Opened hash d0 target S T cover (prior.ver + 1) owner ∧
    SuccessorClaim.Won target observations route (emitted s action) T (wf.writerKey owner)
      owner db id guard (prior.ver + 1) cover proposal ∧
    (∃ stamp, ControlPackets.Ready target T (prior.ver + 1) stamp cover
      (Successor.genesis owner cover capacity) RepeatedFence.votes) ∧
    (∀ p ≤ cover, history target p = history prior p) ∧
    (∀ t, Steps hash d0 target t → ∀ p, Committed t S p → p ≤ cover) := by
  intro target
  obtain ⟨path, opened, won⟩ := SuccessorClaim.next_issued capacity owner secret inj h
    fresh absent draw room wf current issued observations route observed delivered
  refine ⟨path, opened, won, RecurringPublication.ready capacity owner secret inj h fresh, ?_, ?_⟩
  · exact inherited h.hot
  · intro t later p commit
    obtain ⟨cert, copies⟩ := RepeatedFence.guards inj h
    have installed := Successor.install_steps (T := T) capacity owner secret inj
      ((RepeatedFence.collect h).reachable h.reached) h.hot cert copies fresh absent draw
    exact RepeatedFence.excluded inj h (installed.trans later) commit

/-- The old scope fails while the committed record survives, even if its
writer never counted it. Any existing report survives independently. -/
theorem displaced [DecidableEq W] {R : Type} {hash : D → R → D}
    {prior later : Sys Nat W R X} {q p : Nat}
    (capacity : Nat) (owner : W) (secret : X)
    (inj : ChainInjective hash) (h : RepeatedFence.Input hash d0 prior S q cover)
    (path : Steps hash d0 prior (HotPublication.nextState prior S q T cover capacity owner secret))
    (won : SuccessorClaim.Won (HotPublication.nextState prior S q T cover capacity owner secret)
      turn delivery calls T key owner db id .none (prior.ver + 1) cover proposal)
    (suffix : Steps hash d0 (HotPublication.nextState prior S q T cover capacity owner secret) later)
    (committed : Committed prior S p) (positive : 0 < p) (retired : Nat) :
    WriterOpening.ordinary (.serving prior.ver) .serving retired (prior.ver + 1) = false ∧
    (Acked prior S p → Acked later S p) ∧ p ≤ cover ∧ history later p = history prior p := by
  let target := HotPublication.nextState prior S q T cover capacity owner secret
  have sealed : target.sealed S = some ⟨cover, RepeatedFence.votes,
      (RepeatedFence.collected prior S q).now + 4⟩ := Ideal.upd_same _ _ _
  have reach := path.reachable h.reached
  obtain ⟨_, same, _⟩ := RepeatedFence.prefix_history inj reach suffix sealed
  have bound : p ≤ cover := RepeatedFence.excluded inj h
    (Steps.refl (s := RepeatedFence.collected prior S q)) committed
  have old : prior.ver ≤ turn.live.record.version := by
    exact Nat.le_of_eq (Nat.succ.inj won.observed.version).symm
  refine ⟨(WriterOpening.oldGrant won.observed old retired).1, ?_, bound,
    (same p positive bound).trans ?_⟩
  · rintro ⟨stamp, fact, mem, src, segment, position, atTime⟩
    exact ⟨stamp, fact, RepeatedFence.retained (path.trans suffix) mem, src, segment,
      position, atTime⟩
  · exact inherited h.hot p bound

end RTDB.System.Multi.WriterActivation
