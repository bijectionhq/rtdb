import RTDB.Log.Logkeeper

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log.Logkeeper

open _root_.Logkeeper.Ideal

private def chain (prior : List Nat) (record : Nat) : List Nat := record :: prior

private theorem chain_injective : ChainInjective chain := by
  intro left right first second same
  exact (List.cons.inj same).symm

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

theorem committed_position_survives_port_projection :
    ∃ (s : Sys Nat Unit Nat Nat) (reached : Reachable chain [] s)
      (response : VerifiedPage chain [] s)
      (started : s.inv 42 = some 9) (answered : s.ans 42 = some (1, 12)),
      (response.page (floor := 0) (Nat.zero_le _)).records = [7] ∧
        AckedBefore s 9 1 ∧
        1 ≤ (linearizableHead chain_injective reached started answered (floor := 0)
          (Nat.zero_le _)).view.head := by
  have initial := Reachable.init (H := chain) (d0 := []) (K := Nat) (W := Unit) (X := Nat)
    (fun _ => 0) (fun _ _ => 0)
  have keyed := initial.step (Step.createKey _ 1 0 (some 0) rfl (by decide))
  have created := keyed.step (Step.genesis _ 1 genesis (fun _ => 0) rfl (by decide))
  have member0 := created.step (Step.createMember _ 0 1 genesis rfl (by decide) rfl rfl)
  have member1 := member0.step (Step.createMember _ 1 1 genesis rfl (by decide) rfl rfl)
  have installed := member1.step (Step.wake _ 1 0 (fun _ => 0) genesis rfl rfl rfl rfl rfl
    ⟨⟨0, rfl⟩, fun _ expected => (Option.some.inj expected).symm⟩)
  have written := installed.step (Step.write _ 1 7 genesis 4 rfl rfl (by decide))
  have first := written.step (Step.accept _ 0 1 () 1 7 genesis rfl (by decide) rfl ⟨rfl, rfl⟩
    rfl rfl (by decide) rfl)
  have second := first.step (Step.accept _ 1 1 () 1 7 genesis rfl (by decide) rfl ⟨rfl, rfl⟩
    rfl rfl (by decide) rfl)
  have committed := second.step (Step.commit _ 1 1 quorum genesis 4 rfl rfl two_of_three
    (by
      intro k member votes
      simp [genesis] at member
      rcases member with rfl | rfl | rfl
      · exact Nat.le_refl 1
      · exact Nat.le_refl 1
      · simp [quorum] at votes)
    (by decide) (by decide))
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
  let stateOf {s : Sys Nat Unit Nat Nat} (_ : Reachable chain [] s) := s
  let state := stateOf reached
  let writerFact : Fact Nat := ⟨1, 1, quorum, 8, .writer⟩
  have writerFactPresent : writerFact ∈ state.facts := List.Mem.tail _ List.mem_cons_self
  let batchSeal : BatchSeal (List Nat) := ⟨1, 0, [], [7], [7], 1⟩
  refine ⟨state, reached, ?_, rfl, rfl, ?_, ?_, ?_⟩
  · refine ⟨⟨1, [7], fun _ => 7, .committed 1 batchSeal⟩, ?_, 0, [7], by decide, ?_⟩
    · exact ⟨rfl, rfl, by decide, rfl,
        ⟨⟨genesis, rfl, by decide⟩, rfl, ⟨writerFact, writerFactPresent, rfl, rfl, by decide⟩⟩,
        fun _ lost => by cases lost⟩
    · intro i inRange
      have zero : i = 0 := by simpa using inRange
      subst i
      exact ⟨[], fun _ => 0, rfl⟩
  · rfl
  · exact ⟨1, 8, ⟨writerFact, writerFactPresent, rfl, rfl, rfl, rfl⟩, by decide⟩
  · change (1 : Nat) ≤ 1
    decide

end RTDB.Log.Logkeeper
