import RTDB.System.Compose.Deployment

set_option autoImplicit false

/-!
See llm-wiki/wiki/kernel/boundary.md (Same key) and rulings RG-920, RG-923.

Serve one database journal from an elected keeper state.
Positions `1 .. head` are the keeper's own records, so a successor reads
the boundary and the claim that an election appended after a recovered cut.
The floor records the lawful trim.
Slots below the floor remain a correspondence obligation of the opened
checkpoint, never a fetch.

Agreement of the keeper chain with the publication's keeper state on the
covered prefix is what carries opened checkpoint evidence to the served
journal.
Conversely, equal served prefixes force equal keeper records, so a keeper
that differs anywhere below the cut is a different stream whatever its head,
epoch or balances.
-/

namespace RTDB.System.Compose.ControlReplay

open Database (Journal Slot Observation Checkpoint)

variable {V W X : Type}

abbrev Keeper (V W X : Type) := _root_.Logkeeper.Ideal.Sys Nat W (Slot V) X

/-- The keeper records at positions `1 .. head`, in order. -/
def slots (s : Keeper V W X) (head : Nat) : List (Slot V) :=
  (Multi.RecoveredImage.historySlots s 0 head).map Prod.fst

theorem slots_length (s : Keeper V W X) (head : Nat) : (slots s head).length = head := by
  simp [slots, Multi.RecoveredImage.historySlots]

/-- Index `p` holds keeper position `p + 1`. -/
theorem slot_at (s : Keeper V W X) {head p : Nat} (inside : p < head) :
    (slots s head)[p]? = some (_root_.Logkeeper.Ideal.history s (p + 1)) := by
  have within : p < (Multi.RecoveredImage.historySlots s 0 head).length := by
    simpa [Multi.RecoveredImage.historySlots] using inside
  have slot : (Multi.RecoveredImage.historySlots s 0 head)[p]? =
      some (_root_.Logkeeper.Ideal.history s (p + 1), p + 1) := by
    rw [List.getElem?_eq_getElem within]
    simp [Multi.RecoveredImage.historySlots, List.getElem_range', Nat.add_comm]
  simp [slots, List.getElem?_map, slot]

/-- Keeper agreement on `1 .. cut` fixes the served prefix, for any head
at or above the cut. -/
theorem prefix_eq (s : Keeper V W X) {W' X' : Type}
    (u : _root_.Logkeeper.Ideal.Sys Nat W' (Slot V) X') {cut head : Nat} (within : cut ≤ head)
    (agree : _root_.Logkeeper.Ideal.Agree (_root_.Logkeeper.Ideal.history s)
      (_root_.Logkeeper.Ideal.history u) cut) :
    (slots s head).take cut = slots u cut := by
  apply List.ext_getElem?
  intro p
  by_cases inside : p < cut
  · rw [List.getElem?_take_of_lt inside, slot_at s (Nat.lt_of_lt_of_le inside within),
      slot_at u inside, agree (p + 1) (Nat.succ_pos p) inside]
  · have long : cut ≤ p := Nat.le_of_not_lt inside
    rw [List.getElem?_eq_none (by simp only [List.length_take]; omega),
      List.getElem?_eq_none (by rw [slots_length]; exact long)]

/-- The converse. Equal served prefixes are equal keeper records, so no
head, epoch or account value can stand in for the covered history. -/
theorem lineage (s : Keeper V W X) {W' X' : Type}
    (u : _root_.Logkeeper.Ideal.Sys Nat W' (Slot V) X') {cut head head' : Nat}
    (within : cut ≤ head) (within' : cut ≤ head')
    (same : (slots s head).take cut = (slots u head').take cut) :
    _root_.Logkeeper.Ideal.Agree (_root_.Logkeeper.Ideal.history s)
      (_root_.Logkeeper.Ideal.history u) cut := by
  intro p pos le
  have inside : p - 1 < cut := by omega
  have read := congrArg (fun l : List (Slot V) => l[p - 1]?) same
  simp only [List.getElem?_take_of_lt inside, slot_at s (Nat.lt_of_lt_of_le inside within),
    slot_at u (Nat.lt_of_lt_of_le inside within'), Nat.sub_add_cancel pos] at read
  exact Option.some.inj read

/-- Exactly the coordinates needed to deliver an already sampled head.
The caller's previously seen epoch does not enter the reply. -/
structure HeadCall where
  issuer : SessionId
  applied : Nat
  invocation : Nat
  deriving DecidableEq

def HeadCall.request (c : HeadCall) (db : DatabaseId) (seen : Nat) : Request :=
  ⟨db, c.issuer, .head seen c.applied c.invocation⟩

/-- A keeper sample authenticates the served version and head under
the original request coordinates. This observation alone supplies no
lease or fresh-round certificate for a linearizable read. -/
def headReplies (epoch head : Nat) (sample : Option HeadCall)
    (id : SessionId) : Observation → Prop
  | .head e position applied linearizable invocation =>
      e = epoch ∧ position = head ∧ linearizable = false ∧
        sample = some ⟨id, applied, invocation⟩
  | .claimed .. | .readBack .. => False

/-- At fixed keeper coordinates these samples are the precise quotient
for the head observation language, including silence. -/
theorem head_equivalence (epoch head : Nat) (x y : Option HeadCall) :
    (∀ id reply, headReplies epoch head x id reply ↔
      headReplies epoch head y id reply) ↔ x = y := by
  refine ⟨fun h => ?_, by rintro rfl; exact fun _ _ => Iff.rfl⟩
  have probe : ∀ c : HeadCall, x = some c ↔ y = some c := by
    rintro ⟨id, applied, invocation⟩
    simpa [headReplies] using h id (.head epoch head applied false invocation)
  cases x with
  | some c => exact ((probe c).mp rfl).symm
  | none =>
    cases y with
    | none => rfl
    | some c => exact (probe c).mpr rfl

def view (s : Keeper V W X) (floor head : Nat) (le : floor ≤ head) : Log.View (Slot V) :=
  ⟨slots s head, floor, by rw [slots_length]; exact le⟩

/-- The journal served for the recovered database. Replay is total on keeper
records; decoding belongs to the checkpoint and the application. -/
def served (s : Keeper V W X) (floor head : Nat) (le : floor ≤ head) (recovery : Nat)
    (observed : SessionId → Observation → Prop) : Journal V where
  view := view s floor head le
  observed := observed
  recoveryDb := some recovery

/-- Every other database sees an empty, unnamed journal. No alias of the
recovered stream is served under another name. -/
def journal (s : Keeper V W X) (db : DatabaseId) (floor head : Nat) (le : floor ≤ head)
    (recovery : Nat) (observed : SessionId → Observation → Prop) (target : DatabaseId) :
    Journal V :=
  if target = db then served s floor head le recovery observed
  else { view := ⟨[], 0, Nat.zero_le _⟩, observed := fun _ _ => False }

theorem journal_self (s : Keeper V W X) (db : DatabaseId) {floor head : Nat} (le : floor ≤ head)
    (recovery : Nat) (observed : SessionId → Observation → Prop) :
    journal s db floor head le recovery observed db = served s floor head le recovery observed :=
  ite_eq_left rfl

theorem journal_other (s : Keeper V W X) {db target : DatabaseId} {floor head : Nat}
    (le : floor ≤ head) (recovery : Nat) (observed : SessionId → Observation → Prop)
    (other : target ≠ db) :
    (journal s db floor head le recovery observed target).view.history = [] ∧
      (journal s db floor head le recovery observed target).recoveryDb = none ∧
      ∀ id o, ¬ (journal s db floor head le recovery observed target).observed id o := by
  unfold journal
  rw [ite_eq_right other]
  exact ⟨rfl, rfl, fun _ _ absurd => absurd⟩

theorem served_head (s : Keeper V W X) {floor head : Nat} (le : floor ≤ head) (recovery : Nat)
    (observed : SessionId → Observation → Prop) :
    (served s floor head le recovery observed).view.head = head :=
  slots_length s head

/-! A restart determines all four states even when the checkpoint already reaches the head. -/

section
variable {backend : Backend V}

open Database (Command Replica freshReplica)

def afterRestart (s : State backend) (n b : Nat) : State backend :=
  { s with nodes := update s.nodes n (.running (b + 1) (fun _ => freshReplica)) }

def followerAt (point asks : Nat) : Replica :=
  ⟨⟨.follower, 0, point⟩, none, [], asks⟩

def atCursor (s : State backend) (n b : Nat) (db : DatabaseId) (point : Nat) : State backend :=
  { s with
    nodes := update s.nodes n (.running (b + 1) (update (fun _ => freshReplica) db (followerAt point 0))) }

def afterBoot (s : State backend) (n b : Nat) (db : DatabaseId) (head : Nat) : State backend :=
  { s with
    nodes := update s.nodes n (.running (b + 1) (update (fun _ => freshReplica) db (followerAt head 1)))
    pending := s.pending ++ [⟨db, ⟨n, b + 1⟩, .head 0 head 0⟩] }

private theorem overwrite {K D : Type} [DecidableEq K] (f : K → D) (key : K) (a b : D) :
    update (update f key a) key b = update f key b := by
  funext k
  by_cases same : k = key <;> simp [same]

section
variable {s s1 s2 s3 t : State backend} {n b cut head : Nat} {db : DatabaseId}

theorem restart_iff (stopped : s.nodes n = .stopped b) :
    Next s (.restart n) t ↔ t = afterRestart s n b := by
  constructor
  · intro step
    cases step with
    | restart was => rw [stopped] at was; cases was; rfl
  · rintro rfl
    exact .restart stopped

/-- Given a running node, any ordinary command has at most one result.
Neither replay failures nor the proposal counter can be bypassed. -/
theorem command_iff {rs : DatabaseId → Replica} {cmd : Command}
    (live : s.nodes n = .running b rs) :
    Next s (.replica db n cmd) t ↔
      cmd.allows (backend.journal s.log db) (s.store.ledgers db) ⟨n, b⟩ (rs db) ∧
      ((cmd.step (rs db) s.nextProposal).2.any Request.Kind.opens = true →
        s.nextProposal ≤ maxProposal) ∧
      t = s.applyCommand db ⟨n, b⟩ rs cmd := by
  constructor
  · intro step
    cases step with
    | replica was ok bound =>
      rw [live] at was
      cases was
      exact ⟨ok, bound, rfl⟩
  · rintro ⟨ok, bound, rfl⟩
    exact .replica live ok bound

theorem checkpoint_iff :
    Next (afterRestart s n b) (.replica db n (.checkpoint cut)) t ↔
      Database.Checkpoint (backend.journal s.log db) cut ∧
      (backend.journal s.log db).view.floor ≤ cut ∧ cut ≤ (backend.journal s.log db).view.head ∧
      t = atCursor s n b db cut := by
  have live : (afterRestart s n b).nodes n = .running (b + 1) (fun _ => freshReplica) := by
    simp [afterRestart]
  rw [command_iff live]
  simp [afterRestart, Command.allows, State.applyCommand, Command.step, Command.event,
    Writer.Session.step, freshReplica, overwrite, atCursor, followerAt, and_assoc]

theorem replay_iff :
    Next (atCursor s n b db cut) (.replica db n (.replay head)) t ↔
      (backend.journal s.log db).view.floor ≤ cut ∧
      (backend.journal s.log db).replayError cut head = none ∧
      cut ≤ head ∧ head ≤ (backend.journal s.log db).view.head ∧
      t = atCursor s n b db head := by
  have live : (atCursor s n b db cut).nodes n =
      .running (b + 1) (update (fun _ => freshReplica) db (followerAt cut 0)) := by simp [atCursor]
  rw [command_iff live]
  by_cases within : cut ≤ head
  · simp [atCursor, Command.allows, State.applyCommand, Command.step, Command.event,
      Writer.Session.step, followerAt, within, Nat.max_eq_right within, overwrite, and_assoc]
  · simp [Command.allows, followerAt, within]

theorem ask_iff :
    Next (atCursor s n b db head) (.replica db n .head) t ↔ t = afterBoot s n b db head := by
  have live : (atCursor s n b db head).nodes n =
      .running (b + 1) (update (fun _ => freshReplica) db (followerAt head 0)) := by simp [atCursor]
  rw [command_iff live]
  simp [atCursor, Command.allows, State.applyCommand, Command.step, Command.event,
    followerAt, Request.Kind.opens, Request.Kind.ticket, overwrite, afterBoot]

/-- Complete characterization of the four ordinary actions. The requested
replay head may be below the journal head, and the checkpoint and replay
cursors may coincide. No information at other nodes is discarded. -/
theorem boot_iff (stopped : s.nodes n = .stopped b) :
    (Next s (.restart n) s1 ∧
      Next s1 (.replica db n (.checkpoint cut)) s2 ∧
      Next s2 (.replica db n (.replay head)) s3 ∧
      Next s3 (.replica db n .head) t) ↔
    (Database.Checkpoint (backend.journal s.log db) cut ∧
      (backend.journal s.log db).view.floor ≤ cut ∧ cut ≤ head ∧
      head ≤ (backend.journal s.log db).view.head ∧
      (backend.journal s.log db).replayError cut head = none ∧
      s1 = afterRestart s n b ∧ s2 = atCursor s n b db cut ∧
      s3 = atCursor s n b db head ∧ t = afterBoot s n b db head) := by
  constructor
  · rintro ⟨step, load, replayed, asked⟩
    obtain rfl := (restart_iff stopped).mp step
    obtain ⟨cert, floor, _, rfl⟩ := checkpoint_iff.mp load
    obtain ⟨_, clean, forward, within, rfl⟩ := replay_iff.mp replayed
    exact ⟨cert, floor, forward, within, clean, rfl, rfl, rfl, ask_iff.mp asked⟩
  · rintro ⟨cert, floor, forward, within, clean, rfl, rfl, rfl, rfl⟩
    exact ⟨(restart_iff stopped).mpr rfl,
      checkpoint_iff.mpr ⟨cert, floor, Nat.le_trans forward within, rfl⟩,
      replay_iff.mpr ⟨floor, clean, forward, within, rfl⟩, ask_iff.mpr rfl⟩

end
end

/-- The elected keeper serves every retained slot. For a restart through
its head, the only obligations left are the checkpoint and its bounds.
The deployment state at each command is still uniquely determined. -/
theorem served_boot_iff {backend : Backend V} {s s1 s2 s3 t : State backend}
    {n b cut floor head recovery : Nat} {db : DatabaseId} {keeper : Keeper V W X}
    {le : floor ≤ head} {observed : SessionId → Observation → Prop}
    (stopped : s.nodes n = .stopped b)
    (selected : backend.journal s.log db = served keeper floor head le recovery observed) :
    (Next s (.restart n) s1 ∧
      Next s1 (.replica db n (.checkpoint cut)) s2 ∧
      Next s2 (.replica db n (.replay head)) s3 ∧
      Next s3 (.replica db n .head) t) ↔
    (Checkpoint (backend.journal s.log db) cut ∧ floor ≤ cut ∧ cut ≤ head ∧
      s1 = afterRestart s n b ∧ s2 = atCursor s n b db cut ∧
      s3 = atCursor s n b db head ∧ t = afterBoot s n b db head) := by
  rw [boot_iff stopped, selected, served_head]
  simp only [Nat.le_refl, true_and, served, view]

open Multi.RecoveredImage in
/-- The transition law. Opened evidence for `cut` on the publication's keeper
state becomes checkpoint evidence for the journal served from any keeper
state that agrees with it on `1 .. cut`, at any later head. The records above
the cut are whatever that keeper holds there, so the successor's boundary and
claim are replayed rather than assumed. -/
theorem checkpoint {A W' D X' : Type} {H : _root_.Logkeeper.Ideal.ChainHash D (Slot V)} {d0 : D} {key : W' → Nat}
    {states : Nat → _root_.Logkeeper.Ideal.Sys Nat W' (Slot V) X'}
    {line : Log.Logkeeper.Timeline H d0 key states}
    {src : Source (Slot V) V A} {store : Multi.RecoveredImage.Store A D}
    {i cut : Nat} {xs : List (Chunk V A)} {m : Material}
    {ref : RTDB.Log.RootStore.RootRef Nat D}
    (injective : _root_.Logkeeper.Ideal.ChainInjective H)
    (prior : Multi.RecoveredImage.Run line src i cut xs)
    (folded : materialize src xs = some m)
    (pub : Published line src store i cut ⟨m, Core.Resolve.Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (s : Keeper V W X) {floor head : Nat} (le : floor ≤ head) (within : cut ≤ head)
    (observed : SessionId → Observation → Prop)
    (agree : _root_.Logkeeper.Ideal.Agree (_root_.Logkeeper.Ideal.history s)
      (_root_.Logkeeper.Ideal.history (states i)) cut) :
    Checkpoint (served s floor head le src.db observed) cut :=
  .opened injective rfl prior folded pub binding read (prefix_eq s (states i) within agree)

/-- A replica that has applied exactly the cut may replay through the head
of the served journal. Nothing above the head is replayed. -/
theorem replay_allowed (s : Keeper V W X) {floor cut head : Nat} (le : floor ≤ head)
    (recovery : Nat) (observed : SessionId → Observation → Prop) (ledger : Option Ledger)
    (id : SessionId) (r : Database.Replica) (applied : r.writer.applied = cut)
    (trimmed : floor ≤ cut) (within : cut ≤ head) :
    (Database.Command.replay head).allows (served s floor head le recovery observed) ledger id r := by
  refine ⟨⟨?_, rfl⟩, ?_, Nat.le_of_eq (served_head s le recovery observed).symm⟩
  · rw [applied]
    exact trimmed
  · rw [applied]
    exact within

/-- No head beyond the keeper's records can be replayed. -/
theorem replay_bounded (s : Keeper V W X) {floor head : Nat} (le : floor ≤ head)
    (recovery : Nat) (observed : SessionId → Observation → Prop) (ledger : Option Ledger)
    (id : SessionId) (r : Database.Replica) {through : Nat} (beyond : head < through) :
    ¬ (Database.Command.replay through).allows (served s floor head le recovery observed)
      ledger id r := by
  intro allowed
  have bound : through ≤ (served s floor head le recovery observed).view.head := allowed.2.2
  rw [served_head s le recovery observed] at bound
  omega

#print axioms head_equivalence
#print axioms served_boot_iff

end RTDB.System.Compose.ControlReplay
