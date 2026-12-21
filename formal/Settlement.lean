import Transport
import Flow
import DeliveryPolicy

namespace Whistle.Settlement

/- A single bound physical head and one cycle in milliseconds. The inputs
   represent the results of authenticated, revision-guarded decisions.
   "grant" includes flow and due-time eligibility. "success" includes the
   HTTP response deadline. A timeout is a closure only after lease expiry. -/
inductive Phase | idle | active | acked | held | elapsed deriving DecidableEq
structure Head where
  phase : Phase
  opened : Nat
  closed : Nat
  deriving DecidableEq

inductive Command | check (grant : Bool) | close (authorized success : Bool)
  deriving DecidableEq

def terminal : Phase → Bool
  | .acked | .held | .elapsed => true
  | _ => false

def step (budget : Nat) (elapsed : Bool) (s : Head) (cmd : Command) : Head :=
  match s.phase, cmd with
  | .idle, .check grant =>
    if elapsed then {s with phase := .elapsed}
    else if grant && decide (s.opened < budget)
    then ⟨.active, s.opened + 1, s.closed⟩ else s
  | .active, .close true success =>
    let phase := if elapsed then Phase.elapsed else if success then Phase.acked
      else if s.opened = budget then Phase.held else Phase.idle
    ⟨phase, s.opened, s.closed + 1⟩
  | _, _ => s

def Safe (budget : Nat) (s : Head) : Prop :=
  s.opened ≤ budget ∧ s.opened = s.closed + (if s.phase = .active then 1 else 0) ∧
  (s.phase = .held → s.closed = budget)

theorem preserves (k : Nat) (s : Head) (e : Bool) (c : Command)
    (ok : Safe k s) : Safe k (step k e s c) := by
  obtain ⟨p, a, b⟩ := s
  cases p <;> cases c <;> simp [Safe, step] at * <;>
    repeat' split
  all_goals simp_all <;> omega

def run (k : Nat) (s : Head) (steps : List (Bool × Command)) : Head :=
  steps.foldl (fun h i => step k i.1 h i.2) s

theorem trace (k : Nat) (s : Head) (steps : List (Bool × Command)) (ok : Safe k s) :
    Safe k (run k s steps) := by
  induction steps generalizing s with
  | nil => exact ok
  | cons a rest ih => exact ih _ (preserves _ _ a.1 a.2 ok)

theorem terminal_fixed (k : Nat) (s : Head) (e : Bool) (c : Command)
    (done : terminal s.phase) : step k e s c = s := by
  cases h : s.phase <;> simp_all [step, terminal]

theorem no_new_delivery_at_expiry (k : Nat) (s : Head) (c : Command) :
    (step k true s c).opened = s.opened := by
  cases h : s.phase <;> cases c <;> simp [step, h] <;> split <;> rfl

theorem cleanup_while_paused (k a : Nat) :
    step k true ⟨.idle, a, a⟩ (.check false) = ⟨.elapsed, a, a⟩ := by rfl

theorem ttl_beats_budget (k a : Nat) (success : Bool) :
    step k true ⟨.active, k, a⟩ (.close true success) = ⟨.elapsed, k, a+1⟩ := by rfl

def watermark (offset : Nat) (s : Head) : Nat :=
  if terminal s.phase then offset + 1 else offset

theorem physical_ack_requires_evidence (x : Transport.Cursor) (g : Scope)
    (now worker k : Nat) (r : Transport.Receipt) (s : Head) (ok : Safe k s)
    (moved : Transport.retire x g now worker r (watermark x.next s) ≠ x) :
    s.opened = s.closed ∧ (s.phase = .acked ∨ s.phase = .elapsed ∨
      (s.phase = .held ∧ s.closed = k)) := by
  have h := (Transport.only_settled_head_advances _ _ _ _ _ _ moved).1
  cases hp : s.phase <;> simp_all [watermark, terminal, Safe]

def resolution : DeliveryPolicy.Phase → Phase
  | .waiting _ => .idle
  | .held => .held
  | .ttlExpired => .elapsed

theorem policy_agrees (p : DeliveryPolicy.Retry) (ttl now a sample : Nat)
    (within : a ≤ p.attempts) :
    resolution (DeliveryPolicy.failure p ttl now a sample) =
    (step p.attempts (decide (¬DeliveryPolicy.Live ttl now))
      ⟨.active, a, a - 1⟩ (.close true false)).phase := by
  by_cases live : DeliveryPolicy.Live ttl now
  · rcases Nat.lt_or_eq_of_le within with h | h
    · simp [DeliveryPolicy.failure, live, resolution, step, h, Nat.ne_of_lt h]
    · simp [DeliveryPolicy.failure, live, resolution, step, h]
  · simp [DeliveryPolicy.failure, live, resolution, step]

theorem expired_gate (p : Flow.Limits) (s : Flow.State) (id now ttl k a : Nat)
    (expired : ¬DeliveryPolicy.Live ttl (max s.clock now)) :
    Flow.reserve p s id now ttl = s ∧
    step k true ⟨.idle, a, a⟩ (.check false) = ⟨.elapsed, a, a⟩ := by
  simp [DeliveryPolicy.Live] at expired
  exact ⟨Flow.expired_blocks _ _ _ _ _ expired.1 expired.2, cleanup_while_paused _ _⟩

-- The elapsed time is sampled immediately before submitting a guarded
-- reservation. Only a confirmed conflict permits the next submission.
-- An unknown outcome requires reconciliation with the same identity.
inductive ApplyResult | committed | conflict | unknown deriving DecidableEq

def pullSubmissions : List (Nat × ApplyResult) → List Nat
  | [] => []
  | (elapsed, outcome) :: rest =>
    if elapsed < 15000 then
      elapsed :: (if outcome = .conflict then pullSubmissions rest else [])
    else []

theorem within_poll_budget (attempts : List (Nat × ApplyResult)) :
    ∀ t ∈ pullSubmissions attempts, t < 15000 := by
  induction attempts with
  | nil => simp [pullSubmissions]
  | cons head tail ih =>
    obtain ⟨elapsed, outcome⟩ := head
    by_cases before : elapsed < 15000
    · cases outcome <;> simp [pullSubmissions, before]
      exact ih
    · simp [pullSubmissions, before]

theorem no_blind_retry (elapsed : Nat) (steps : List (Nat × ApplyResult))
    (before : elapsed < 15000) :
    pullSubmissions ((elapsed, .unknown) :: steps) = [elapsed] := by
  simp [pullSubmissions, before]

-- A ready or retrying head. Only the lifecycle clock can make a live
-- retry due. The shared reservation clock can already establish expiry.
def checkIdle (p : Flow.Limits) (s : Flow.State) (id now ttl due budget closed : Nat) :
    Flow.State × Head :=
  let reserved := if due ≤ now ∧ closed < budget then Flow.reserve p s id now ttl else s
  let elapsed := decide (¬DeliveryPolicy.Live ttl (max s.clock now))
  (reserved, step budget elapsed ⟨.idle,closed,closed⟩ (.check (decide (reserved ≠ s))))

theorem expiry_before_retry (p : Flow.Limits) (s : Flow.State) (id now ttl due k n : Nat)
    (expired : ¬DeliveryPolicy.Live ttl (max s.clock now)) :
    checkIdle p s id now ttl due k n = (s, ⟨.elapsed,n,n⟩) := by
  obtain ⟨blocked, settled⟩ := expired_gate p s id now ttl k n expired
  simp [checkIdle, blocked, expired, settled]

theorem live_retry_waits (p : Flow.Limits) (s : Flow.State) (id now ttl due k n : Nat)
    (live : DeliveryPolicy.Live ttl (max s.clock now)) (early : now < due) :
    checkIdle p s id now ttl due k n = (s, ⟨.idle,n,n⟩) := by
  simp [checkIdle, Nat.not_le.mpr early, live, step]

theorem retry_reaches_ack :
    let trace := [(false, Command.check true), (false, .close true false),
      (false, .check true), (false, .close true true), (false, .close true false)]
    run 5 ⟨.idle,0,0⟩ trace = ⟨.acked,2,2⟩ := by decide

end Whistle.Settlement
