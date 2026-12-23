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
  | .installed epoch _ | .writable epoch _ _ | .recovering epoch => some epoch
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

private theorem recovered_installed_epoch (s : State) (own epoch head asked installed : Nat) (linearizable : Bool)
    (phase : s.phase = .recovering own)
    (evidence : installedEpoch (recovered s own epoch head asked linearizable).1.phase = some installed) :
    own = installed := by
  rcases recovered_phase s own epoch head asked linearizable with h | h | h | h <;> rw [h] at evidence
  · cases evidence
  · exact Option.some.inj evidence
  · cases evidence
  · rw [phase] at evidence
    exact Option.some.inj evidence

theorem serve_after_catch_up (s : State) (event : Event) (cover : Nat)
    (served : Effect.serve cover ∈ (step s event).2) :
    (step s event).1.applied = cover := by
  cases p : s.phase <;> cases event <;> simp [step, p] at served ⊢
  all_goals try (split at served <;> simp_all)
  all_goals try (split at served <;> simp_all)
  all_goals try (split at served <;> simp_all)
  all_goals try (split at served <;> simp_all)
  all_goals exact ready_serves_exact _ _ _ _ served

/-- **An append follows the last position sent.** Only a submission of the serving writer sends one, behind every group in
flight, and only when `BurstStep.maySend` lets the group go. -/
theorem append_behind_sent (s : State) (event : Event) (epoch pos : Nat)
    (appended : Effect.append epoch pos ∈ (step s event).2) :
    ∃ cover flight more burst, s.phase = .writable epoch cover flight ∧
      event = .submit (sentEnd flight s.applied) more burst ∧
      BurstStep.maySend burst.gate flight.length burst.depth burst.held = true ∧
      sentEnd flight s.applied < pos ∧ pos ≤ sentEnd flight s.applied + more + 1 := by
  cases event with
  | submit basis more burst =>
    obtain ⟨cover, flight, phase, same, _, opened, after, within⟩ := sent_behind appended
    subst same
    exact ⟨cover, flight, more, burst, phase, rfl, opened, after, within⟩
  | _ =>
    cases p : s.phase <;> simp [step, p, ready_no_append] at appended
    all_goals repeat' first | (solve | simp_all [ready_no_append]) | (split at appended)

/-! ## The groups in flight -/

def inFlight : Phase → List Nat
  | .writable _ _ flight => flight
  | _ => []

/-- The ends of the groups in flight rise, and all of them lie behind the applied position. -/
structure InOrder (s : State) : Prop where
  rising : (inFlight s.phase).Pairwise (· < ·)
  ahead : ∀ last ∈ inFlight s.phase, s.applied < last

private theorem idle_in_order (s : State) (idle : inFlight s.phase = []) : InOrder s :=
  ⟨by rw [idle]; exact List.Pairwise.nil, by rw [idle]; exact fun _ there => absurd there List.not_mem_nil⟩

private theorem ready_idle (s : State) (epoch cover : Nat) : inFlight (ready s epoch cover).1.phase = [] := by
  rw [ready_eq]
  split
  · rfl
  · split <;> rfl

private theorem recovered_idle (s : State) (own epoch head asked : Nat) (linearizable : Bool)
    (idle : inFlight s.phase = []) :
    inFlight (recovered s own epoch head asked linearizable).1.phase = [] := by
  rcases recovered_phase s own epoch head asked linearizable with h | h | h | h <;> rw [h]
  · rfl
  · rfl
  · rfl
  · exact idle

/-- No group in flight ends past the last position sent. -/
theorem ends_within_sent (applied : Nat) (flight : List Nat) (rising : flight.Pairwise (· < ·)) :
    ∀ last ∈ flight, last ≤ sentEnd flight applied := by
  induction flight with
  | nil => exact fun _ there => absurd there List.not_mem_nil
  | cons first rest ih =>
    intro last there
    obtain ⟨before, tail⟩ := List.pairwise_cons.mp rising
    cases rest with
    | nil =>
      rw [List.mem_singleton.mp there]
      exact Nat.le_refl first
    | cons second more =>
      have same : sentEnd (first :: second :: more) applied = sentEnd (second :: more) applied := by
        unfold sentEnd
        rw [List.getLast?_cons_cons]
      rw [same]
      rcases List.mem_cons.mp there with head | later
      · rw [head]
        exact Nat.le_trans (Nat.le_of_lt (before second List.mem_cons_self)) (ih tail second List.mem_cons_self)
      · exact ih tail last later

/-- The applied position never passes the last position sent. -/
theorem applied_within_sent {applied : Nat} {flight : List Nat} (ahead : ∀ last ∈ flight, applied < last) :
    applied ≤ sentEnd flight applied := by
  unfold sentEnd
  cases newest : flight.getLast? with
  | none => exact Nat.le_refl _
  | some last => exact Nat.le_of_lt (ahead last (List.mem_of_getLast? newest))

theorem stays_in_order (s : State) (event : Event) (order : InOrder s) : InOrder (step s event).1 := by
  cases p : s.phase with
  | writable epoch cover flight =>
    have rising : flight.Pairwise (· < ·) := by
      have held := order.rising
      rw [p] at held
      exact held
    have ahead : ∀ last ∈ flight, s.applied < last := by
      have held := order.ahead
      rw [p] at held
      exact held
    cases event with
    | submit basis more burst =>
      simp only [step, p]
      split
      · next fits =>
        have next_ : (flight ++ [basis + more + 1]).Pairwise (· < ·) := by
          refine List.pairwise_append.mpr ⟨rising, List.pairwise_singleton _ _, ?_⟩
          intro a there b last
          have within := ends_within_sent s.applied flight rising a there
          rw [← fits.1] at within
          rw [List.mem_singleton.mp last]
          omega
        have after : ∀ last ∈ flight ++ [basis + more + 1], s.applied < last := by
          intro last there
          rcases List.mem_append.mp there with old | new
          · exact ahead last old
          · have within := applied_within_sent ahead
            rw [← fits.1] at within
            rw [List.mem_singleton.mp new]
            omega
        exact ⟨next_, after⟩
      · exact order
    | applied through =>
      rw [applied_keeps p]
      refine ⟨rising.filter _, fun last there => ?_⟩
      exact of_decide_eq_true (List.mem_filter.mp there).2
    | failed ends =>
      simp only [step, p]
      split
      · exact ⟨rising.sublist (List.take_sublist _ _), fun last there => ahead last (List.mem_of_mem_take there)⟩
      · exact idle_in_order _ rfl
    | readBack own through same =>
      simp only [step, p]
      split <;> exact order
    | observe head position asked linearizable =>
      simp only [step, p]
      split
      · exact idle_in_order _ rfl
      · exact ⟨rising, ahead⟩
    | regressed =>
      simp only [step, p]
      exact idle_in_order _ rfl
    | _ =>
      simp only [step, p]
      exact order
  | _ =>
    refine idle_in_order _ ?_
    have idle : inFlight s.phase = [] := by rw [p]; rfl
    cases event <;> simp only [step, p] <;> (repeat' split) <;>
      first
        | exact idle
        | rfl
        | exact ready_idle _ _ _
        | exact recovered_idle _ _ _ _ _ _ idle
        | simp_all [inFlight]

theorem ack_only_committed_applied_own (s : State) (event : Event) (through : Nat)
    (acked : Effect.ack through ∈ (step s event).2) :
    ∃ epoch cover flight, s.phase = .writable epoch cover flight ∧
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

private theorem recovered_seen (s : State) (own epoch head asked : Nat) (linearizable : Bool) :
    s.seen ≤ (recovered s own epoch head asked linearizable).1.seen := by
  unfold recovered
  (repeat' split) <;> exact Nat.le_max_left _ _

theorem seen_monotone (s : State) (event : Event) : s.seen ≤ (step s event).1.seen := by
  cases p : s.phase <;> cases event <;> simp [step, p, ready_eq, recovered_seen]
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
  obtain ⟨_, _, _, _, phase, _⟩ := append_behind_sent s event epoch pos appended
  rw [phase]
  rfl

private theorem step_installed_epoch (s : State) (event : Event) (epoch : Nat)
    (installed : installedEpoch (step s event).1.phase = some epoch) :
    installedEpoch s.phase = some epoch ∨ event = .ledgerInstalled epoch := by
  cases p : s.phase <;> cases event <;> simp [step, p] at installed ⊢
  all_goals try (solve | simp_all [installedEpoch])
  all_goals try (split at installed <;> try (solve | simp_all [installedEpoch]))
  all_goals try (split at installed <;> try (solve | simp_all [installedEpoch]))
  all_goals try (split at installed <;> try (solve | simp_all [installedEpoch]))
  all_goals try (split at installed <;> try (solve | simp_all [installedEpoch]))
  all_goals first
    | (have same := ready_installed_epoch _ _ _ _ installed
       simp_all [installedEpoch])
    | (have same := recovered_installed_epoch _ _ _ _ _ _ _ p installed
       simp_all [installedEpoch])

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
    {epoch cover : Nat} {flight : List Nat} (writable : current.phase = .writable epoch cover flight) :
    Event.ledgerInstalled epoch ∈ events :=
  writable_follows_install run genesis (by simp [writable, installedEpoch])

end RTDB.Writer.Safety
