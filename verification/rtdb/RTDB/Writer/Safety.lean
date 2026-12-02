import RTDB.Writer.Session

namespace RTDB.Writer.Safety

open Session

set_option linter.unusedSimpArgs false

inductive Run (allows : State → Event → Prop) : State → List Event → State → Prop where
  | start : Run allows s [] s
  | next : Run allows s events current → allows current event →
      Run allows s (events ++ [event]) (step current event).1

theorem policy_irrelevance {allows : State → Event → Prop} {s current : State}
    {events : List Event} (behavior : Run allows s events current) :
    Run (fun _ _ => True) s events current := by
  induction behavior with
  | start => exact .start
  | next _ _ ih => exact .next ih trivial

theorem one_effective_tenure (log : FencedLog) {previous next oldEpoch newEpoch p q : Nat}
    (older : oldEpoch < newEpoch) (acked : log.acknowledged previous oldEpoch p)
    (effective : log.effective next newEpoch q) : p < q := by
  obtain ⟨cover, opened⟩ := log.effective_has_opening effective
  let claim : Claim := ⟨next, newEpoch, cover⟩
  have sealed := log.opening_is_claim claim opened
  exact Nat.lt_of_le_of_lt ((log.cover_bounds_earlier claim sealed previous oldEpoch p older).1 acked)
    (log.after_cover claim opened q effective)

theorem acks_survive_takeover (log : FencedLog) {claim : Claim} {owner epoch p : Nat}
    (sealed : log.claimed claim) (older : epoch < claim.epoch)
    (acked : log.acknowledged owner epoch p) : p ≤ claim.cover :=
  (log.cover_bounds_earlier claim sealed owner epoch p older).1 acked

def installedEpoch : Phase → Option Nat
  | .installed epoch _ | .writable epoch _ => some epoch
  | _ => none

private theorem ready_serves_exact (s : State) (epoch cut cover : Nat)
    (member : Effect.serve cover ∈ (ready s epoch cut).2) : (ready s epoch cut).1.applied = cover := by
  by_cases same : s.applied = cut
  · simp [ready_eq, same] at member ⊢
    omega
  by_cases past : cut < s.applied <;> simp [ready_eq, same, past] at member

private theorem ready_installed_epoch (s : State) (epoch cut installed : Nat)
    (evidence : installedEpoch (ready s epoch cut).1.phase = some installed) : epoch = installed := by
  by_cases same : s.applied = cut
  · simpa [ready_eq, same, installedEpoch] using evidence
  by_cases past : cut < s.applied
  · simp [ready_eq, same, past, installedEpoch] at evidence
  · simpa [ready_eq, same, past, installedEpoch] using evidence

private theorem ready_no_append (s : State) (epoch cut written pos : Nat) :
    Effect.append written pos ∉ (ready s epoch cut).2 := by
  by_cases same : s.applied = cut <;> by_cases past : cut < s.applied <;>
    simp [ready_eq, same, past]

theorem serve_after_catch_up (s : State) (event : Event) (cover : Nat)
    (served : Effect.serve cover ∈ (step s event).2) :
    (step s event).1.applied = cover := by
  cases p : s.phase <;> cases event <;> simp [step, p] at served ⊢
  all_goals try (split at served <;> simp_all)
  all_goals try (split at served <;> simp_all)
  all_goals try (split at served <;> simp_all)
  all_goals try (split at served <;> simp_all)
  all_goals exact ready_serves_exact _ _ _ _ served

theorem resolve_basis (s : State) (event : Event) (epoch pos : Nat)
    (appended : Effect.append epoch pos ∈ (step s event).2) : s.applied + 1 = pos := by
  cases p : s.phase <;> cases event <;> simp [step, p, ready_no_append] at appended
  all_goals repeat' first | (solve | simp_all [ready_no_append]) | (split at appended)

theorem ack_only_committed_applied_own (s : State) (event : Event) (through : Nat)
    (acked : Effect.ack through ∈ (step s event).2) :
    ∃ epoch cover, s.phase = .writable epoch cover ∧
      event = .readBack epoch through true ∧ through ≤ s.applied := by
  have readyNeverAcks (s : State) (epoch cut : Nat) :
      Effect.ack through ∉ (ready s epoch cut).2 := by
    by_cases same : s.applied = cut <;> by_cases past : cut < s.applied <;>
      simp [ready_eq, same, past]
  cases p : s.phase <;> cases event <;> simp [step, p, readyNeverAcks] at acked
  all_goals repeat' first | (solve | simp_all [readyNeverAcks, ackIfApplied, Read.Ack.ack_gate]) | (split at acked)

theorem stamp_across_takeover {recorded assigned : Int} (strictlyIncreasing : recorded + 1 ≤ assigned) :
    recorded < assigned := by omega

theorem epoch_fresh {seen epoch : Nat} (claimed : nextEpoch seen = some epoch) : seen < epoch :=
  claim_fresh claimed

theorem emitted_claim_is_fresh (s : State) (event : Event) (epoch : Nat) (guard : Guard)
    (emitted : Effect.claim epoch guard ∈ (step s event).2) :
    s.seen < epoch ∧ (step s event).1.seen = epoch := by
  cases p : s.phase <;> cases event <;> simp [step, p, ready_eq] at emitted ⊢
  all_goals
    repeat' first
      | (solve | simp_all [ready_eq])
      | (split at emitted <;> try (solve | simp_all [ready_eq]))
  all_goals
    have opened : nextEpoch s.seen = some epoch := by simp_all
    exact ⟨claim_fresh opened, by simp_all⟩

theorem seen_monotone (s : State) (event : Event) : s.seen ≤ (step s event).1.seen := by
  cases p : s.phase <;> cases event <;> simp [step, p, ready_eq]
  all_goals repeat' first | (solve | simp_all [ready_eq] <;> omega) | split
  all_goals exact Nat.le_of_lt (claim_fresh (by assumption))

theorem definite_or_unknown (basis last head : Nat) (mine : Bool) :
    afterUnavailable basis last head none mine = .unknown :=
  unavailable_needs_matching_identity basis last head mine

theorem regression_stops (s : State) (event : Event) (stopped : s.phase = .regressed) :
    step s event = (s, []) := Session.regression_stops s event stopped

theorem custody_transparent (log : TerminalLog) {claim : Claim} {basis : Nat}
    (sealed : log.claimed claim) (preserved : log.quietHead claim basis) : claim.cover = basis :=
  log.seal_exact claim sealed basis preserved

theorem handoff_exact {expect cover : Nat} (agrees : handoffOk (some expect) cover = true) :
    cover = expect := Session.handoff_exact agrees

theorem fresh_read_confirms (log : FencedLog) {invoked head : Nat}
    (confirmed : log.headLin invoked head) {owner epoch index : Nat}
    (acked : log.acknowledged owner epoch index) (prior : index ≤ invoked) : index ≤ head :=
  log.head_covers_acks confirmed owner epoch index acked prior

private theorem append_requires_writable (s : State) (event : Event) (epoch pos : Nat)
    (appended : Effect.append epoch pos ∈ (step s event).2) : installedEpoch s.phase = some epoch := by
  cases p : s.phase <;> cases event <;> simp [step, p, installedEpoch, ready_no_append] at appended ⊢
  all_goals repeat' first | (solve | simp_all [ready_no_append]) | (split at appended)

private theorem step_installed_epoch (s : State) (event : Event) (epoch : Nat)
    (installed : installedEpoch (step s event).1.phase = some epoch) :
    installedEpoch s.phase = some epoch ∨ event = .ledgerInstalled epoch := by
  cases p : s.phase <;> cases event <;> simp [step, p] at installed ⊢
  all_goals try (solve | simp_all [installedEpoch])
  all_goals try (split at installed <;> try (solve | simp_all [installedEpoch]))
  all_goals try (split at installed <;> try (solve | simp_all [installedEpoch]))
  all_goals try (split at installed <;> try (solve | simp_all [installedEpoch]))
  all_goals try (split at installed <;> try (solve | simp_all [installedEpoch]))
  all_goals
    have same := ready_installed_epoch _ _ _ _ installed
    simp_all [installedEpoch]

theorem writable_follows_install {allows : State → Event → Prop} {s current : State}
    {events : List Event} (run : Run allows s events current) (genesis : s.phase = .follower)
    {epoch : Nat} (installed : installedEpoch current.phase = some epoch) :
    Event.ledgerInstalled epoch ∈ events := by
  induction run with
  | start => simp [genesis, installedEpoch] at installed
  | next _ _ ih =>
    rcases step_installed_epoch _ _ _ installed with earlier | current
    · exact List.mem_append_left _ (ih earlier)
    · simp [current]

theorem append_after_install {allows : State → Event → Prop} {s current : State}
    {events : List Event} (run : Run allows s events current) (genesis : s.phase = .follower)
    {event : Event} {epoch pos : Nat} (append : Effect.append epoch pos ∈ (step current event).2) :
    Event.ledgerInstalled epoch ∈ events :=
  writable_follows_install run genesis (append_requires_writable current event epoch pos append)

theorem durable_root_after_install {allows : State → Event → Prop} {s current : State}
    {events : List Event} (run : Run allows s events current) (genesis : s.phase = .follower)
    {epoch cover : Nat} (writable : current.phase = .writable epoch cover) :
    Event.ledgerInstalled epoch ∈ events :=
  writable_follows_install run genesis (by simp [writable, installedEpoch])

end RTDB.Writer.Safety
