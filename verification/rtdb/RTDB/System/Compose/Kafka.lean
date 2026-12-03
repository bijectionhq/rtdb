import RTDB.Log.Kafka
import RTDB.System.Compose.Provenance

set_option autoImplicit false

namespace RTDB.System.Compose.Kafka

/-- The attempted position identifies the request. The broker slot determines the observed frame's position. -/
inductive Produced (Value : Type) where
  | claim (producer : SessionId) (term : Nat) (guard : Writer.Guard) (proposal : Nat) (frame : Core.Framed Value)
  | write (producer : SessionId) (term priorSequence proposal : Nat) (frame : Core.Framed Value)
  | barrier (caller : SessionId) (seen appliedAtRequest invocation : Nat)

def Produced.record {Value : Type} (position : Nat) : Produced Value → Log.Kafka.Record (Core.Framed Value)
  | .claim _ term _ _ frame => .sequenced term 0 { frame with pos := position }
  | .write _ term priorSequence _ frame => .sequenced term (priorSequence + 1) { frame with pos := position }
  | .barrier _ seen _ _ => .barrier seen

def Produced.records {Value : Type} (entries : List (Produced Value)) (first : Nat) :
    List (Log.Kafka.Record (Core.Framed Value)) :=
  (entries.zipIdx first).map fun (entry, position) => entry.record position

@[simp] theorem Produced.records_length {Value : Type} (entries : List (Produced Value)) (first : Nat) :
    (records entries first).length = entries.length := by simp [records]

theorem Produced.records_append {Value : Type} (before after : List (Produced Value)) (first : Nat) :
    records (before ++ after) first = records before first ++ records after (first + before.length) := by
  simp [records, List.zipIdx_append]

def Produced.request {Value : Type} (db : DatabaseId) : Produced Value → Request
  | .claim issuer term guard proposal _ => ⟨db, issuer, .claim term guard proposal⟩
  | .write issuer term _ proposal frame => ⟨db, issuer, .append term frame.pos proposal frame.stored.digest⟩
  | .barrier issuer seen atRequest invocation => ⟨db, issuer, .head seen atRequest invocation⟩

abbrev Partition (Value : Type) := Log.View (Produced Value)

def Partition.empty (Value : Type) : Partition Value := ⟨[], 0, Nat.le_refl _⟩

inductive Partition.Action (Value : Type) where
  | append (records : List (Produced Value))
  | trim (through : Nat)

/-- The partition models Kafka under the default mode's A-log assumptions. -/
inductive Partition.Next {Value : Type} : Partition Value → Partition.Action Value → Partition Value → Prop where
  | append (s : Partition Value) (records : List (Produced Value)) :
      Next s (.append records) ⟨s.history ++ records, s.floor,
        Nat.le_trans s.floor_le_head (by simp)⟩
  | trim (s : Partition Value) (through : Nat) : s.floor ≤ through → ∀ available : through ≤ s.head,
      Next s (.trim through) ⟨s.history, through, available⟩

theorem Partition.Next.grows {Value : Type} {s t : Partition Value} {a : Partition.Action Value}
    (step : Partition.Next s a t) : s.Grows t := by
  cases step with
  | append records => exact ⟨⟨records, rfl⟩, Nat.le_refl _⟩
  | trim _ advances _ => exact ⟨List.prefix_rfl, advances⟩

def Partition.raw {Value : Type} (part : Partition Value) : Log.View (Log.Kafka.Record (Core.Framed Value)) :=
  ⟨Produced.records part.history 1, part.floor, by simpa using part.floor_le_head⟩

theorem Partition.raw_grows {Value : Type} {s t : Partition Value} (growth : s.Grows t) :
    s.raw.Grows t.raw := by
  obtain ⟨suffix, extendsLog⟩ := growth.1
  refine ⟨⟨Produced.records suffix (1 + s.history.length), ?_⟩, growth.2⟩
  simp only [Partition.raw, ← extendsLog, Produced.records_append]

def Partition.view {Value : Type} (part : Partition Value) : Log.View (Database.Slot Value) :=
  ⟨Log.Kafka.committed part.raw.history, part.raw.floor,
    by simpa only [Log.Kafka.committed, Log.Kafka.committedFrom_length] using part.raw.floor_le_head⟩

theorem Partition.view_grows {Value : Type} {s t : Partition Value} (growth : s.Grows t) :
    s.view.Grows t.view := ⟨Log.Kafka.committed_prefix_mono (raw_grows growth).1, growth.2⟩

def Partition.observed {Value : Type} (part : Partition Value) (id : SessionId) : Database.Observation → Prop
  | .claimed epoch cover proposal => 0 < cover ∧ ∃ guard frame claim,
      part.history[cover - 1]? = some (.claim id epoch guard proposal frame) ∧
      part.view.history[cover - 1]? = some (some { frame with pos := cover }) ∧
      frame.stored.entry = .claim claim ∧ claim.epoch = epoch
  | .readBack epoch through digest sameIdentity => part.floor < through ∧ ∃ producer sequence proposal frame,
      part.history[through - 1]? = some (.write producer epoch sequence proposal frame) ∧
      part.view.history[through - 1]? = some (some { frame with pos := through }) ∧
      sameIdentity = decide (producer = id ∧ frame.stored.digest = digest)
  | .head epoch position atRequest linearizable invocation =>
      linearizable = true ∧ 0 < position ∧ ∃ seen,
        part.history[position - 1]? = some (.barrier id seen atRequest invocation) ∧
        epoch = (Log.Kafka.foldFence Log.Kafka.TermFence.initial (part.raw.history.take position)).highest

inductive Action (Value : Type) where
  | idle
  | partition (db : DatabaseId) (action : Partition.Action Value)

abbrev State (Value : Type) := DatabaseId → Partition Value

inductive Next {Value : Type} : State Value → Action Value → State Value → Prop where
  | idle (s : State Value) : Next s .idle s
  | partition {s : State Value} {db : DatabaseId} {action : Partition.Action Value}
      {part : Partition Value} : Partition.Next (s db) action part →
      Next s (.partition db action) (update s db part)

theorem Next.partition_grows {Value : Type} {s t : State Value} {action : Action Value}
    (step : Next s action t) (db : DatabaseId) : (s db).Grows (t db) := by
  cases step with
  | idle => exact ⟨List.prefix_rfl, Nat.le_refl _⟩
  | @partition target _ _ next =>
    by_cases same : db = target
    · subst db
      simpa only [update_at] using next.grows
    · simp only [update_elsewhere _ same]
      exact ⟨List.prefix_rfl, Nat.le_refl _⟩

def backend (Value : Type) : Backend Value where
  State := State Value
  Action := Action Value
  machine := ⟨fun s => ∀ db, s db = Partition.empty Value, Next⟩
  idle := .idle
  stutter := .idle
  requires _ action _ := match action with
    | .partition db (.append records) => records.map (Produced.request db)
    | _ => []
  journal s db := { view := (s db).view, observed := (s db).observed }

theorem journal_grows {Value : Type} (run : Run (Compose.machine (backend Value))) (db : DatabaseId) :
    JournalGrows run db := fun time => Partition.view_grows (((logRun run).next time).partition_grows db)

def rawPort {Value : Type} (run : Run (Compose.machine (backend Value))) (db : DatabaseId) :
    Log.Port (Log.Kafka.Record (Core.Framed Value)) :=
  portFromSteps (fun time => ((run.state time).log db).raw)
    (fun time => Partition.raw_grows (((logRun run).next time).partition_grows db))

/-- In particular, barriers and fenced records preserve their physical Kafka positions. -/
theorem log_refines_port {Value : Type} (run : Run (Compose.machine (backend Value))) (db : DatabaseId) :
    logPort run db (journal_grows run db) = Log.Kafka.port (rawPort run db) := rfl

private theorem append_history {Value : Type} {s t : Compose.State (backend Value)} {db : DatabaseId}
    {records : List (Produced Value)} (step : Compose.Next s (.log (.partition db (.append records))) t) :
    (t.log db).history = (s.log db).history ++ records := by
  cases step with
  | log transition _ =>
    change Next _ _ _ at transition
    cases transition with
    | partition advanced =>
      cases advanced
      exact congrArg Log.View.history (update_at (fun id : DatabaseId => s.log id) db _)

def barrierReadBack {Value : Type} {s t : Compose.State (backend Value)} {db : DatabaseId}
    (before after : List (Produced Value)) (caller : SessionId) (seen applied invocation : Nat)
    (published : Compose.Next s
      (.log (.partition db (.append (before ++ .barrier caller seen applied invocation :: after)))) t) :
    Log.Kafka.BarrierReadBack (s.log db).raw.history (t.log db).raw.history where
  intervening := Produced.records before (1 + (s.log db).history.length)
  seenTerm := seen
  later := Produced.records after (1 + (s.log db).history.length + before.length + 1)
  readBack := by
    simp [Partition.raw, append_history published, Produced.records, Produced.record,
      List.zipIdx_append, List.append_assoc]

theorem barrier_has_earlier_invocation {Value : Type} (run : Run (Compose.machine (backend Value)))
    {time : Nat} {db : DatabaseId} {before after : List (Produced Value)} {caller : SessionId}
    {seen applied invocation : Nat}
    (published : run.action time =
      .log (.partition db (.append (before ++ .barrier caller seen applied invocation :: after)))) :
    ∃ earlier < time, Request.mk db caller (.head seen applied invocation) ∈
      emitted (run.state earlier) (run.action earlier) := by
  apply required_previously_emitted run published
  change _ ∈ (before ++ .barrier caller seen applied invocation :: after).map (Produced.request db)
  exact List.mem_map.mpr ⟨.barrier caller seen applied invocation, by simp, rfl⟩

theorem barrier_covers_earlier_ack {Value : Type} (run : Run (Compose.machine (backend Value)))
    {time earlier : Nat} {db : DatabaseId} {before after : List (Produced Value)} {caller : SessionId}
    {seen applied invocation acknowledged : Nat}
    (published : run.action time =
      .log (.partition db (.append (before ++ .barrier caller seen applied invocation :: after))))
    (earlier_than_publish : earlier ≤ time)
    (ack : acknowledged ≤ ((rawPort run db).view earlier).head) :
    acknowledged < ((run.state time).log db).raw.head + before.length + 1 := by
  have step := run.next time
  rw [published] at step
  have earlierHead := ((rawPort run db).grows earlier_than_publish).1.length_le
  have covers := (Log.Kafka.kafka_head_covers_acks (barrierReadBack before after caller seen applied invocation step)
    (Nat.le_trans ack earlierHead)).1
  simpa only [Log.Kafka.BarrierReadBack.position, barrierReadBack, Log.View.head, Produced.records_length] using covers

end RTDB.System.Compose.Kafka
