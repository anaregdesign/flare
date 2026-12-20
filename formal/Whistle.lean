import Publication
import Dispatch
import Transport
import Recovery

/-!
The public receipt, lifecycle record and native Hitch token are separate.
These results connect the models at the atomic KV boundary. A transaction
either commits both projections, or neither. The transport can then crash or
lose the ACK reply. The persistent lane watermark survives logical history GC.
-/
namespace Whistle

def lifecycle (h : Dispatch.Head) : Recovery.Scope :=
  ⟨h.publication, h.scope.subscription⟩

-- New publications cannot act on older history, even if producer IDs coincide.
theorem replacement_isolation (old : Publication.Entry) (s : Publication.Book)
    (valid : Publication.Valid s) (member : old ∈ s.obligations)
    (subscription d : Nat) (db : Recovery.Table) (cmds : List Recovery.Command) :
    let newer := Publication.fresh s old.key d
    let previous : Recovery.Scope := ⟨old.publication, subscription⟩
    let current : Recovery.Scope := ⟨newer.publication, subscription⟩
    Recovery.runAt db current cmds previous = db previous := by
  apply Recovery.isolation
  intro eq
  have e := congrArg (fun k : Recovery.Scope => k.publication.serial) eq
  have le := (valid.bounds old member).2.1
  simp [Publication.fresh] at e
  omega

-- A single Apply projects to both dispatch history and lifecycle state.
structure Snapshot where
  dispatch : Dispatch.State
  row : Recovery.Row

def Aligned (h : Dispatch.Head) (s : Snapshot) : Prop :=
  h.cycle = s.row.cycle ∧
  match s.dispatch.phase with
  | .ready _ => s.row.phase = .active ∧ s.row.attempts = s.dispatch.closed.length
  | .active _ => s.row.phase = .waiting ∧ s.row.attempts = Dispatch.number s.dispatch
  | .acknowledged => ∃ t, s.row.phase = .resolved t
  | .dead => s.row.phase = .held ∧ s.row.attempts = 5

def toFailure : Dispatch.Reply → Recovery.Failure
  | .timeout => .timeout
  | .transportError => .transportError
  | _ => .rejected

def command (r : Recovery.Row) (now : Nat) (op : Recovery.Action) : Recovery.Command :=
  ⟨r.cycle, r.revision, now, op⟩

-- The row is an audit projection of an authorized transition. A transition
-- rejected by Dispatch issues no KV command.
def project (r : Recovery.Row) (a : Dispatch.Action) : Recovery.Command :=
  match a with
  | .claim now _ => command r now .reserve
  | .finish now _ result =>
    command r now (if Dispatch.confirms result then .succeed else .fail (toFailure result))

def commit (h : Dispatch.Head) (s : Snapshot) (a : Dispatch.Action) : Snapshot :=
  let d := Dispatch.step h s.dispatch a
  if d = s.dispatch then s
  else ⟨d, (Recovery.apply (some s.row) (project s.row a)).getD s.row⟩

theorem dispatch_projection (h : Dispatch.Head) (s : Snapshot) (a : Dispatch.Action) :
    (commit h s a).dispatch = Dispatch.step h s.dispatch a := by
  unfold commit
  dsimp
  split <;> simp_all

theorem initial_alignment (h : Dispatch.Head) (o : Recovery.Origin) (body : Nat)
    (original : h.cycle = 0) :
    Aligned h ⟨Dispatch.initial, Recovery.Row.initial o body⟩ := by
  simp [Aligned, original, Recovery.Row.initial, Dispatch.initial]

theorem close_alignment (h : Dispatch.Head) (s : Snapshot) (t : Nat) (r : Dispatch.Receipt)
    (reply : Dispatch.Reply) (a : Dispatch.Attempt) (ok : Aligned h s)
    (active : s.dispatch.phase = .active a) :
    let updated := Recovery.apply (some s.row) (project s.row (.finish t r reply))
    Aligned h ⟨Dispatch.close s.dispatch a t reply, updated.getD s.row⟩ := by
  simp only [Aligned, active] at ok
  obtain ⟨cycle, waiting, count⟩ := ok
  cases success : Dispatch.confirms reply
  · by_cases last : Dispatch.number s.dispatch = 5
    · simp [Aligned, project, command, Dispatch.close, Recovery.apply, Recovery.valid,
        Recovery.allowed, Recovery.update, Recovery.hold, Recovery.write, waiting, cycle,
        success, count, last]
    · simp [Aligned, project, command, Dispatch.close, Recovery.apply, Recovery.valid,
        Recovery.allowed, Recovery.update, Recovery.write, waiting, cycle, success, count, last]
      rfl
  · simp [Aligned, project, command, Dispatch.close, Recovery.apply, Recovery.valid,
      Recovery.allowed, Recovery.update, Recovery.resolve, Recovery.write, waiting, cycle, success]

theorem aligned_step (h : Dispatch.Head) (s : Snapshot) (a : Dispatch.Action)
    (ok : Aligned h s) : Aligned h (commit h s a) := by
  simp only [commit]
  split
  · exact ok
  next changed =>
    cases a with
    | claim t w =>
      simp only [Dispatch.step, Dispatch.reserve] at changed ⊢
      split at changed
      · rename_i due hp
        split at changed
        · rename_i eligible
          have count := eligible.2
          simp only [Dispatch.number] at count
          have bound : s.dispatch.closed.length < 5 := by omega
          simp only [Aligned, hp] at ok
          obtain ⟨cycle, ready, alignment⟩ := ok
          simp [eligible, Aligned, project, command, Recovery.apply, Recovery.valid,
            Recovery.allowed, Recovery.update, Recovery.write, alignment, ready, cycle,
            bound, Dispatch.number, count]
        · exact False.elim (changed rfl)
      · exact False.elim (changed rfl)
    | finish t r reply =>
      simp only [Dispatch.step, Dispatch.resolve] at changed ⊢
      split
      · rename_i a hp
        simp only [hp] at changed
        split <;> split
        all_goals first
          | exact close_alignment h s t r reply a ok hp
          | simp_all
      · simp_all

theorem aligned_trace (h : Dispatch.Head) (s : Snapshot) (xs : List Dispatch.Action)
    (ok : Aligned h s) (safe : Dispatch.Safe h s.dispatch) :
    let final := xs.foldl (commit h) s
    Aligned h final ∧ Dispatch.Safe h final.dispatch := by
  induction xs generalizing s with
  | nil => exact ⟨ok, safe⟩
  | cons a rest ih =>
    apply ih (commit h s a) (aligned_step h s a ok)
    rw [dispatch_projection]
    exact (Dispatch.step_safe h s.dispatch a safe).1

-- No native ACK can retire this head before one of the two durable outcomes.
theorem retirement_requires_evidence (h : Dispatch.Head) (s : Snapshot)
    (c : Transport.Cursor) (t worker : Nat) (token : Transport.Receipt)
    (head : c.next = h.offset) (ok : Aligned h s) (safe : Dispatch.Safe h s.dispatch)
    (advanced : Transport.retire c h.scope t worker token (Dispatch.prefixEnd h s.dispatch) ≠ c) :
    (s.dispatch.phase = .acknowledged ∧ ∃ atTime, s.row.phase = .resolved atTime) ∨
    (s.dispatch.phase = .dead ∧ s.row.phase = .held ∧ s.dispatch.closed.length = 5 ∧
      Dispatch.Failed s.dispatch.closed) := by
  have past := (Transport.only_settled_head_advances _ _ _ _ _ _ advanced).1
  cases hp : s.dispatch.phase <;>
    simp_all [Dispatch.prefixEnd, Dispatch.settled, Aligned, Dispatch.Safe]

-- A guard on a permanent scope key precedes ANY recreation of a visible
-- head. In particular this check still applies after a history row is gone.
def bindOriginal (watermark offset : Nat) (existing : Option Recovery.Row)
    (origin : Recovery.Origin) (payload : Nat) : Option Recovery.Row :=
  if offset = watermark ∧ existing.isNone then some (Recovery.Row.initial origin payload)
  else existing

theorem no_resurrection (prefixNow offset : Nat) (origin : Recovery.Origin) (payload : Nat)
    (past : offset < prefixNow) :
    bindOriginal prefixNow offset none origin payload = none := by
  simp [bindOriginal, Nat.ne_of_lt past]

-- A matching retry transport starts a fresh five-attempt budget. Re-using
-- the old cycle in a public receipt fails dispatch validation.
theorem redrive_alignment (h : Dispatch.Head) (old : Recovery.Row) (now op later id : Nat)
    (next : h.cycle = old.cycle + 1)
    (fresh : id ≠ old.source.event) (different : id ≠ old.transport) :
    let queued := Recovery.redrive old now op
    let received := Recovery.apply (some queued) (command queued later (.receive id))
    Aligned h ⟨Dispatch.initial, received.getD old⟩ ∧
    (received.getD old).source = old.source ∧ (received.getD old).payload = old.payload := by
  obtain ⟨arrived, cycle, attempts, origin, body, _⟩ :=
    Recovery.retry_arrival old now op later id fresh different
  simp only [command, arrived, Option.getD_some]
  exact ⟨⟨next.trans cycle.symm, rfl, attempts⟩, origin, body⟩

-- Used only by the winning invocation. Consumer encodes both the worker and
-- its fresh private contender nonce. Observing the same attempt number after
-- an ambiguous reservation is not sufficient evidence of ownership.
def owns (s : Dispatch.State) (invocation t : Nat) : Prop :=
  ∃ a, s.phase = .active a ∧ a.receipt.consumer = invocation ∧ a.started ≤ t ∧ t < a.deadline

theorem one_winner (s : Dispatch.State) (i j t u : Nat) (first : owns s i t)
    (other : owns s j u) : i = j := by
  obtain ⟨a, ha, ia, _⟩ := first
  obtain ⟨b, hb, jb, _⟩ := other
  obtain rfl := Dispatch.Phase.active.inj (ha.symm.trans hb)
  exact ia.symm.trans jb

-- A timed-out Apply reply is consistent with either durable outcome. A
-- retry of the same closure cannot create an extra history revision.
theorem lost_reply (h : Dispatch.Head) (s : Snapshot) (t : Nat)
    (token : Dispatch.Receipt) (reply : Dispatch.Reply) :
    let cmd := Dispatch.Action.finish t token reply
    let after := commit h s cmd
    commit h after cmd = after := by
  intro cmd after
  have stop : Dispatch.step h after.dispatch cmd = after.dispatch := by
    unfold after
    rw [dispatch_projection]
    by_cases unchanged : Dispatch.step h s.dispatch cmd = s.dispatch
    · rw [unchanged, unchanged]
    have wasClosed : ∃ a, Dispatch.step h s.dispatch cmd =
        Dispatch.close s.dispatch a t reply := by
      simp only [cmd, Dispatch.step, Dispatch.resolve] at unchanged ⊢
      split at unchanged
      · rename_i a ha
        split at unchanged <;> split at unchanged
        all_goals first | contradiction | exact ⟨a, by grind⟩
      · contradiction
    obtain ⟨a, recorded⟩ := wasClosed
    rw [recorded]
    cases ok : Dispatch.confirms reply <;> by_cases last : Dispatch.number s.dispatch = 5 <;>
      simp [cmd, Dispatch.step, Dispatch.resolve, Dispatch.close, ok, last]
  show commit h after cmd = after
  simp [commit, stop]

-- The physical cursor cannot overtake settlement. When consuming a single
-- native head an uncertain retirement leaves at most one offset to clean up.
theorem cleanup_lag (h : Dispatch.Head) (s : Snapshot) (c : Transport.Cursor)
    (t w : Nat) (token : Transport.Receipt) (head : c.next = h.offset) :
    let cut := Dispatch.prefixEnd h s.dispatch
    let observed := Transport.retire c h.scope t w token cut
    observed.next ≤ cut ∧ cut ≤ observed.next + 1 := by
  intro cut observed
  by_cases same : observed = c
  · rw [same, head]
    unfold cut Dispatch.prefixEnd
    split <;> omega
  · obtain ⟨later, _, _, _, _, moved⟩ :=
      Transport.only_settled_head_advances c h.scope t w token cut same
    unfold observed
    rw [moved]
    simp only [Transport.committed]
    unfold cut Dispatch.prefixEnd at *
    cases hs : Dispatch.settled s.dispatch.phase <;> simp [hs] at later ⊢ <;> omega

-- An external receiver applies an effect before its first reply is lost.
-- A second invocation is eligible after timeout and backoff. Both can apply
-- their effects even though exactly one application success was recorded.
private def sample : Dispatch.Head := ⟨⟨0, 0, 1, false⟩, 0, ⟨0, 1⟩, 0, .push⟩

theorem duplicate_external_effect :
    let first := Dispatch.reserve sample Dispatch.initial 0 11
    let expired := Dispatch.resolve sample first 30 ⟨sample, 1, 11⟩ .timeout
    let again := Dispatch.reserve sample expired 31 12
    let done := Dispatch.resolve sample again 32 ⟨sample, 2, 12⟩ (.http 202)
    owns first 11 1 ∧ owns again 12 31 ∧
    Dispatch.prefixEnd sample expired = 0 ∧ Dispatch.prefixEnd sample done = 1 ∧
    done.closed.length = 2 ∧ done.phase = .acknowledged := by
  refine ⟨⟨⟨⟨sample, 1, 11⟩, 0⟩, rfl, rfl, by decide, by decide⟩,
          ⟨⟨⟨sample, 2, 12⟩, 31⟩, rfl, rfl, by decide, by decide⟩,
          rfl, rfl, rfl, rfl⟩

-- Concrete regression across both projections. Each failed POST closes its
-- own reservation. Failure intervals are 1, 2, 4 and 8 seconds. A delayed
-- successful reply from the original cycle cannot resolve the new attempt.
private def failurePair (n t : Nat) : List Dispatch.Action :=
  [.claim t n, .finish t ⟨sample, n, n⟩ (.http 503)]

private def poison : Snapshot :=
  let start : Snapshot := ⟨Dispatch.initial, Recovery.Row.initial ⟨91, 0, 0⟩ 42⟩
  let actions := failurePair 1 0 ++ failurePair 2 1 ++ failurePair 3 3 ++
                 failurePair 4 7 ++ failurePair 5 15
  actions.foldl (commit sample) start

theorem poison_to_dlq :
    poison.row.phase = .held ∧ poison.row.history.length = 10 ∧
    poison.row.payload = some 42 ∧ poison.row.attempts = 5 ∧
    Dispatch.prefixEnd sample poison.dispatch = 1 := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

private def retryHead : Dispatch.Head :=
  { sample with scope := { sample.scope with retryLane := true }, cycle := 1 }

private def recovered : Snapshot :=
  let queued := (Recovery.apply (some poison.row)
    (command poison.row 16 (.redrive (some 17)))).getD poison.row
  let arrived := (Recovery.apply (some queued) (command queued 17 (.receive 92))).getD queued
  commit retryHead ⟨Dispatch.initial, arrived⟩ (.claim 18 21)

theorem stale_cycle_is_inert :
    let old : Dispatch.Receipt := ⟨sample, 5, 5⟩
    commit retryHead recovered (.finish 19 old (.http 204)) = recovered ∧
    recovered.row.attempts = 1 ∧ recovered.row.cycle = 1 ∧
    recovered.row.source.event = 91 ∧ recovered.row.transport = 92 ∧
    lifecycle sample = lifecycle retryHead := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem redrive_to_gc :
    let done := commit retryHead recovered (.finish 20 ⟨retryHead, 1, 21⟩ (.http 204))
    done.row.phase = .resolved 20 ∧ done.row.payload = none ∧
    done.row.history.length = 14 ∧
    Recovery.apply (some done.row) (command done.row 2592019 .collect) = some done.row ∧
    Recovery.apply (some done.row) (command done.row 2592020 .collect) = none := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

end Whistle
