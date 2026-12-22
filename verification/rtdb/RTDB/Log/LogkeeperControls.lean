import RTDB.Log.Logkeeper

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log.Logkeeper

open _root_.Logkeeper.Ideal

/-- A symbolic digest, which every run may hash. -/
private abbrev chain : ChainHash (List Nat) Nat := .all fun prior record => record :: prior

private theorem chain_injective : ChainInjective chain :=
  .of_all fun _ _ _ _ same => (List.cons.inj same).symm

private def genesis : Genesis Nat Unit where
  writer := ()
  base := 1
  members := [0, 1, 2]
  lastAllowed := 1
  maxRecords := 1
  validCutoff := by decide
  nodup := by decide

private def quorum : Nat → Bool := fun k => decide (k < 2)

private theorem two_of_three : Quorum genesis.members quorum := by
  unfold Quorum
  decide

theorem one_member_cannot_supply_the_read_quorum :
    ¬ Quorum genesis.members (fun k => decide (k = 0)) := by
  unfold Quorum
  decide

open _root_.Logkeeper.Keeper.DoubleBuffer _root_.Logkeeper.Composition in
theorem serviced_without_delivery {slot sent index q n fs out}
    (ordered : Receipt.Ordered slot sent index q) (live : q.failed = false)
    (pending : q.durable < index + 1) (run : Service.Trace q n fs out)
    (storage : ∀ g ∈ fs, Service.Responsive q.origin g)
    (budget : Service.turns q (index + 1) ≤ n) :
    releasedTicket out index sent ∧ learned out (index + 1) false = none ∧
      learned out (index + 1) true = some (index + 1) := by
  obtain ⟨finalOrder, observed⟩ := ordered.serviced live pending run storage budget
  have delivered : learned out (index + 1) true = some (index + 1) := observed true
  rcases ticket_transfer finalOrder with ⟨_, _, _, waiting⟩ | released
  · rw [waiting true] at delivered
    contradiction
  · exact ⟨released, observed false, delivered⟩

theorem roster_swap_loses_quorum :
    Quorum genesis.members quorum ∧
    ¬ Quorum [0, 3, 2] quorum := by
  refine ⟨two_of_three, ?_⟩
  unfold Quorum
  decide

theorem split_or_unobserved_packet_blocks_release :
    Settle.retainedRelease true true 1 1 2 2 3 (.decided .admitted) none = false ∧
    Settle.retainedRelease true true 1 1 3 2 3 (Settle.readVerdict none) none = false ∧
    Settle.retainedRelease true true 1 1 3 2 3 (Settle.readVerdict (some .lost)) none = false ∧
    Settle.retainedRelease true true 1 1 3 2 3 (.decided .admitted) none = true ∧
    Settle.retainedRelease true true 1 2 3 2 3 (.decided .admitted) none = false := by
  decide

/-- The two groups agree at the first and last position. Substituting
the middle record still changes the end digest used for readback. -/
theorem matching_end_record_cannot_hide_a_changed_interior :
    let sent : Nat → Nat := fun p => p
    let changed : Nat → Nat := fun p => if p = 2 then 9 else p
    sent 1 = changed 1 ∧ sent 3 = changed 3 ∧
      chainTo chain [] sent 3 ≠ chainTo chain [] changed 3 := by
  refine ⟨rfl, rfl, ?_⟩
  intro same
  have interior := agree_of_chainTo chain_injective [] (fun _ _ => trivial) (fun _ _ => trivial) same 2 (by decide) (by decide)
  exact (show (2 : Nat) ≠ 9 by decide) interior

private def syncedAtCutoff (k : Nat) : Option Int :=
  if k = 0 then some 249 else if k = 1 then some 250 else none

/-- Two votes at the cutoff do not supply a quorum strictly before it. -/
theorem quorum_at_cutoff_is_too_late :
    _root_.Logkeeper.DurableTime.DurableAt genesis.members syncedAtCutoff 2 250 ∧
      ¬ ∃ w, w < 250 ∧ _root_.Logkeeper.DurableTime.DurableAt genesis.members syncedAtCutoff 2 w := by
  refine ⟨by unfold _root_.Logkeeper.DurableTime.DurableAt; decide, ?_⟩
  rintro ⟨w, early, durable⟩
  have late : ¬ _root_.Logkeeper.DurableTime.DurableAt genesis.members syncedAtCutoff 2 249 := by
    unfold _root_.Logkeeper.DurableTime.DurableAt
    decide
  exact late (_root_.Logkeeper.DurableTime.durable_mono (show w ≤ 249 by omega) durable)

open _root_.Logkeeper.DurableTime (Answer ClockBounds OnlineBounds)
open _root_.Logkeeper.Composition (FreshPostSyncRound)

/-- A zero nonce or an origin before the acknowledgement rules out a
fresh round. A genuine fresh round can still miss a strict cutoff. -/
theorem stale_or_late_round_cannot_certify_range
    {known origin finished cutoff : Int} {members : List Nat} {answers : List Answer}
    {nonce f elapsed : Nat} {signedAt : Answer → Int} {bad : Nat → Bool}
    {policy : ClockBounds} {bounds : OnlineBounds}
    (invalid : nonce = 0 ∨ origin < known ∨ bounds.latestBeginUs = cutoff) :
    ¬ (FreshPostSyncRound known members answers nonce f elapsed signedAt bad policy
         origin finished bounds ∧ bounds.latestBeginUs < cutoff) := by
  rintro ⟨round, early⟩
  rcases invalid with zero | before | equal
  · exact round.nonzeroNonce zero
  · have ordered := round.postSync.le
    omega
  · omega

theorem committed_position_survives_port_projection :
    ∃ (s : Sys Nat Unit Nat Nat) (reached : Reachable chain [] s)
      (response : VerifiedPage chain [] s)
      (started : s.inv 42 = some 9) (answered : s.ans 42 = some (1, 12)),
      (response.page (floor := 0) (Nat.zero_le _)).records = [7] ∧
        AckedBefore s 9 1 ∧
        1 ≤ (linearizableHead chain_injective reached started answered (floor := 0)
          (Nat.zero_le _)).view.head ∧
        ∃ minority admitted recorded : Sys Nat Unit Nat Nat,
          Reachable chain [] minority ∧ Step chain [] minority admitted ∧
          Step chain [] admitted recorded ∧ minority.wlen 1 = 1 ∧
          (journal minority).head = 0 ∧ admitted.facts = [] ∧
          1 ≤ (journal admitted).head ∧ AckedAt recorded 1 1 8 ∧
          (journal admitted).history = (journal recorded).history := by
  have initial := Reachable.init (H := chain) (d0 := []) (K := Nat) (W := Unit) (X := Nat)
    (fun _ => 0) (fun _ _ => 0)
  have keyed := initial.step (Step.createKey _ 1 0 (some 0) rfl (by decide))
  have created := keyed.step (Step.genesis _ 1 genesis (fun _ => 0) rfl (by decide))
  have member0 := created.step (Step.createMember _ 0 1 genesis rfl (by decide) rfl rfl)
  have member1 := member0.step (Step.createMember _ 1 1 genesis rfl (by decide) rfl rfl)
  have installed := member1.step (Step.wake _ 1 0 (fun _ => 0) genesis rfl rfl rfl rfl (.of_all rfl)
    ⟨⟨0, rfl⟩, fun _ expected => (Option.some.inj expected).symm⟩)
  have written := installed.step (Step.write _ 1 7 genesis 4 rfl rfl (by decide))
  have first := written.step (Step.accept _ 0 1 () 1 7 genesis rfl (by decide) rfl ⟨rfl, rfl⟩
    rfl rfl (by decide) rfl)
  let stateOf {s : Sys Nat Unit Nat Nat} (_ : Reachable chain [] s) := s
  let minority := stateOf first
  have vote := Step.accept (H := chain) (d0 := []) minority 1 1 () 1 7 genesis rfl
    (by decide) rfl ⟨rfl, rfl⟩ rfl rfl (by decide) rfl
  have second := first.step vote
  let admitted := stateOf second
  have votes : ∀ k ∈ genesis.members, quorum k = true → 1 ≤ admitted.aacc k 1 := by
    intro k member votes
    simp [genesis] at member
    rcases member with rfl | rfl | rfl
    · exact Nat.le_refl 1
    · exact Nat.le_refl 1
    · simp [quorum] at votes
  have record := Step.commit (H := chain) (d0 := []) admitted 1 1 quorum genesis 4
    rfl rfl two_of_three votes (by decide) (by decide)
  have committed := second.step record
  have invoked := committed.step (Step.invoke _ 42 rfl)
  have firstReply := invoked.step (Step.respond _ 42 0 1 genesis 9 rfl rfl (by decide) ⟨rfl, rfl⟩)
  have secondReply := firstReply.step (Step.respond _ 42 1 1 genesis 9 rfl rfl (by decide) ⟨rfl, rfl⟩)
  have reached := secondReply.step (Step.answerQuorum _ 42 9 1 4 genesis quorum 1
    rfl rfl rfl rfl two_of_three (by
      intro k member votes
      simp [genesis] at member
      rcases member with rfl | rfl | rfl
      · exact ⟨_, rfl, rfl, rfl, rfl⟩
      · exact ⟨_, rfl, rfl, rfl, rfl⟩
      · simp [quorum] at votes))
  let state := stateOf reached
  let writerFact : Fact Nat := ⟨1, 1, quorum, 8, .writer⟩
  have writerFactPresent : writerFact ∈ state.facts := List.Mem.tail _ List.mem_cons_self
  let batchSeal : BatchSeal (List Nat) := ⟨1, 0, [], [7], [7], 1⟩
  refine ⟨state, reached, ?_, rfl, rfl, ?_, ?_, ?_, ?_⟩
  · refine ⟨⟨1, [7], fun _ => 7, .committed 1 batchSeal⟩, ?_, 0, [7], by decide, ?_,
      fun _ _ => trivial⟩
    · exact ⟨rfl, ⟨rfl, by decide, rfl,
        ⟨⟨genesis, rfl, by decide⟩, rfl, .inr ⟨writerFact, writerFactPresent, rfl, rfl, by decide⟩⟩,
        fun _ lost => by cases lost⟩, .inr ⟨fun _ _ => trivial, fun _ _ => trivial⟩⟩
    · intro i inRange
      have zero : i = 0 := by simpa using inRange
      subst i
      exact ⟨[], fun _ => 0, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
  · rfl
  · exact ⟨1, 8, ⟨writerFact, writerFactPresent, rfl, rfl, rfl, rfl⟩, by decide⟩
  · change (1 : Nat) ≤ 1
    decide
  · have inv := reachable_inv chain_injective second
    have effective : Committed admitted 1 1 := ⟨genesis, rfl, quorum, two_of_three, votes⟩
    have lower := (journal_head_iff inv 1).mpr (.inr ⟨1, rfl, effective⟩)
    refine ⟨minority, admitted, stateOf committed, first, vote, record, rfl, ?_, rfl,
      lower, ⟨writerFact, List.mem_cons_self, rfl, rfl, rfl, rfl⟩, ?_⟩
    · have before := reachable_inv chain_injective first
      suffices h : ¬ 1 ≤ (journal minority).head by omega
      intro pos
      rcases (journal_head_iff before 1).mp pos with empty | ⟨S, hot, g, gen, A, q, held⟩
      · exact Nat.not_succ_le_zero 0 empty
      · change _root_.Logkeeper.Ideal.Head.hot (R := Nat) 1 = .hot S at hot
        cases hot
        change some genesis = some g at gen
        cases gen
        have others : Quorum genesis.members (fun k => decide (k ≠ 0)) := by
          unfold Quorum
          decide
        obtain ⟨k, member, yes, other⟩ := quorum_intersect q others
        have bound := held k member yes
        simp [genesis] at member
        rcases member with rfl | rfl | rfl
        · simp at other
        · exact Nat.not_succ_le_zero 0 bound
        · exact Nat.not_succ_le_zero 0 bound
    · apply (journal_stutter_iff chain_injective second (.tail .refl record)).mpr
      have tip := (journal_head_iff inv _).mp (Nat.le_refl (journal admitted).head)
      refine ⟨tip, fun next => ?_⟩
      exact Nat.not_succ_le_self _ ((journal_head_iff inv _).mpr next)

/-- A terminal reply can be identical with or without the interior one.
A loss covering the slot still supplies no affirmative packet verdict. -/
theorem missing_interior_and_loss :
    let first := (1, 1, Settle.readVerdict (some .admitted), (none : Option Nat))
    let middle := fun answer => (2, 3, Settle.readVerdict answer, (none : Option Nat))
    let last := (4, 4, Settle.readVerdict (some .admitted), (none : Option Nat))
    [first, middle (some .admitted), last].all (Settle.releases 4) = true ∧
    [first, middle none, last].all (Settle.releases 4) = false ∧
    [first, middle (some .lost), last].all (Settle.releases 4) = false ∧
    Settle.readVerdict none ≠ Settle.readVerdict (some .admitted) ∧
    Settle.readVerdict (some .lost) = .revoked ∧
    Settle.readVerdict (some .lost) ≠ Settle.readVerdict (some .admitted) ∧
    Settle.endAgrees .revoked none true 2 3 3 = true ∧
    Settle.endAgrees .revoked none true 2 3 2 = false := by
  decide

section TerminalWindow

open _root_.Logkeeper.Keeper.DoubleBuffer

/-- Compare the written interval, even when chunk boundaries and tags differ.
The direct or linked path must finish its pair. The buffered polling path
must consume its separate barrier. Neither tag is a client receipt. -/
theorem terminal_window_agreement
    {origin file start limit cap cap' off off' tag tag' receipt : Nat}
    {image disk disk' : _root_.Logkeeper.WalPrefix.Bytes}
    {chunks chunks' : List ChunkReturn} {write buffered : Returns} {retry barriers : List Returns}
    (left : Emitted origin file start limit cap image chunks off tag disk)
    (right : Emitted origin file start limit cap' image chunks' off' tag' disk')
    (finished : ((issue off limit cap tag write).finish limit retry).isSome = true)
    (mode : buffered.op = .buffered)
    (synced : (issue off' limit cap' tag' buffered).finish limit barriers = some receipt) :
    ∃ n : Int, buffered.cq = [(tag' + 1, n)] ∧ barriers ≠ [] ∧
      ∀ k, start ≤ k → k < limit →
        returnedImage disk image (issue off limit cap tag write) k =
          putBytes disk' image off' n.toNat k := by
  obtain ⟨⟨n, cq, _, extent, _⟩, barrier, _⟩ := pollFinish_exact mode synced
  refine ⟨n, cq, barrier, ?_⟩
  intro k lo hi
  rw [left.completed finished k lo hi]
  unfold putBytes
  split
  · rfl
  · exact (right.coverage k lo (by omega)).symm

theorem equal_write_count_does_not_replace_a_barrier :
    let buffered : Returns := ⟨.buffered, true, 0, [(1, 8)]⟩
    let direct : Returns := ⟨.direct, true, 0, [(1, 8)]⟩
    (issue 0 8 8 0 direct).finish 8 [] = some 1 ∧
    (issue 0 8 8 0 buffered).finish 8 [] = none ∧
    (issue 0 8 8 0 buffered).finish 8 [⟨.datasync, true, 0, [(1, 0)]⟩] = none ∧
    (issue 0 8 8 0 buffered).finish 8 [⟨.datasync, true, 0, [(3, 0)]⟩] = some 3 := by
  decide

end TerminalWindow

end RTDB.Log.Logkeeper
