import Publication

namespace Whistle

-- Scope identifies one physical Group cursor. Retry Topics have their own
-- cursor even if their partition numbers coincide with the original ones.
structure Scope where
  topic : Nat
  partition : Nat
  subscription : Nat
  retryLane : Bool
  deriving DecidableEq

namespace Dispatch

inductive Mode | pull | push deriving DecidableEq

structure Head where
  scope : Scope
  offset : Nat
  publication : PublicationId
  cycle : Nat
  mode : Mode
  deriving DecidableEq

-- Abstract authenticated capability. The concrete secret is never stored in
-- the audit log. The model assumes no forgery and an injective ID encoding.
structure Receipt where
  head : Head
  number : Nat
  consumer : Nat
  deriving DecidableEq

structure Attempt where
  receipt : Receipt
  started : Nat
  deriving DecidableEq

def Attempt.deadline (a : Attempt) := a.started + 30

inductive Reply
  | ack
  | nack
  | http (status : Nat)
  | transportError
  | timeout
  deriving DecidableEq

def allowed : Mode → Reply → Bool
  | .pull, .ack | .pull, .nack | .push, .http _ | .push, .transportError
  | _, .timeout => true
  | _, _ => false

def confirms : Reply → Bool
  | .ack => true
  | .http n => decide (200 ≤ n ∧ n < 300)
  | _ => false

structure Record where
  attempt : Attempt
  reply : Reply
  finished : Nat
  deriving DecidableEq

inductive Phase
  | ready (due : Nat)
  | active (attempt : Attempt)
  | acknowledged
  | dead
  deriving DecidableEq

-- One durable per-cycle head. The open attempt, when present, is already
-- visible in history before a Pull reply or a Push invocation is attempted.
structure State where
  phase : Phase
  closed : List Record -- newest first
  deriving DecidableEq

def initial : State := ⟨.ready 0, []⟩

def number (s : State) := s.closed.length + 1

def reserve (h : Head) (s : State) (now worker : Nat) : State :=
  match s.phase with
  | .ready due =>
    if due ≤ now ∧ number s ≤ 5 then
      ⟨.active ⟨⟨h, number s, worker⟩, now⟩, s.closed⟩
    else s
  | _ => s

-- A single guarded KV decision closes the record and changes its disposition.
-- A successful response is only authorization to attempt this transaction.
def close (s : State) (a : Attempt) (now : Nat) (reply : Reply) : State :=
  let phase := if confirms reply then Phase.acknowledged
    else if number s = 5 then Phase.dead
    else Phase.ready (now + 2 ^ s.closed.length)
  ⟨phase, ⟨a, reply, now⟩ :: s.closed⟩

def resolve (h : Head) (s : State) (now : Nat) (r : Receipt) (reply : Reply) : State :=
  match s.phase with
  | .active a =>
    if r = a.receipt ∧ r.head = h ∧ allowed h.mode reply ∧ a.started ≤ now ∧
       (if reply = .timeout then a.deadline ≤ now else now < a.deadline)
    then close s a now reply else s
  | _ => s

inductive Action
  | claim (now worker : Nat)
  | finish (now : Nat) (token : Receipt) (reply : Reply)

def step (h : Head) (s : State) : Action → State
  | .claim now worker => reserve h s now worker
  | .finish now r result => resolve h s now r result

def settled : Phase → Bool
  | .acknowledged | .dead => true
  | _ => false

def prefixEnd (h : Head) (s : State) : Nat :=
  if settled s.phase then h.offset + 1 else h.offset

-- A history is a contiguous, immutable sequence. An open attempt has the
-- next unused number. Every completed attempt except an optional final success
-- has failed. The failure limit is per cycle, including lost responses.
def Chain (h : Head) : List Record → Prop
  | [] => True
  | x :: xs => x.attempt.receipt.head = h ∧ x.attempt.receipt.number = xs.length + 1 ∧
                x.attempt.started ≤ x.finished ∧ Chain h xs

def Failed (xs : List Record) : Prop := ∀ x ∈ xs, confirms x.reply = false

def Safe (h : Head) (s : State) : Prop :=
  Chain h s.closed ∧
  match s.phase with
  | .ready _ => Failed s.closed ∧ s.closed.length < 5
  | .active a => Failed s.closed ∧ s.closed.length < 5 ∧
      a.receipt.head = h ∧ a.receipt.number = number s
  | .dead => Failed s.closed ∧ s.closed.length = 5
  | .acknowledged => s.closed.length ≤ 5 ∧ ∃ x xs,
      s.closed = x :: xs ∧ confirms x.reply ∧ Failed xs

theorem fresh (h : Head) : Safe h initial := by simp [Safe, initial, Chain, Failed]

theorem reserve_safe (h : Head) (s : State) (now w : Nat) (good : Safe h s) :
    Safe h (reserve h s now w) := by
  cases hp : s.phase <;> simp only [reserve, hp]
  · split
    · simpa [Safe, hp, number] using good
    · exact good
  all_goals exact good

theorem close_safe (h : Head) (s : State) (a : Attempt) (now : Nat) (reply : Reply)
    (good : Safe h s) (active : s.phase = .active a) (later : a.started ≤ now) :
    Safe h (close s a now reply) := by
  simp only [Safe, active, number] at good
  obtain ⟨chain, failures, bound, same, index⟩ := good
  have chain' : Chain h (⟨a, reply, now⟩ :: s.closed) :=
    ⟨same, index, later, chain⟩
  refine ⟨chain', ?_⟩
  cases ok : confirms reply with
  | true =>
    simp only [close, ok, ↓reduceIte, List.length_cons]
    exact ⟨bound, _, _, rfl, ok, failures⟩
  | false =>
    have failed : Failed (⟨a, reply, now⟩ :: s.closed) := by
      intro x hx
      rcases List.mem_cons.mp hx with rfl | prev
      · exact ok
      · exact failures _ prev
    by_cases endOfBudget : number s = 5
    · simp only [close, ok, endOfBudget, Bool.false_eq_true, ↓reduceIte, List.length_cons]
      exact ⟨failed, endOfBudget⟩
    · simp [close, ok, endOfBudget, failed]
      unfold number at endOfBudget
      omega

theorem step_safe (h : Head) (s : State) (cmd : Action) (good : Safe h s) :
    Safe h (step h s cmd) ∧ ∃ added, (step h s cmd).closed = added ++ s.closed := by
  cases cmd with
  | claim t w =>
    refine ⟨reserve_safe _ _ _ _ good, [], ?_⟩
    simp only [step, reserve, List.nil_append]
    split <;> try split
    all_goals rfl
  | finish t r reply =>
    simp only [step, resolve]
    split
    · rename_i a ha
      split <;> split
      all_goals first
        | exact ⟨good, [], rfl⟩
        | rename_i valid
          exact ⟨close_safe h s a t reply good ha valid.2.2.2.1, [⟨a, reply, t⟩], rfl⟩
    · exact ⟨good, [], rfl⟩

theorem trace_safe (h : Head) (s : State) (cmds : List Action) (good : Safe h s) :
    Safe h (cmds.foldl (step h) s) ∧
      ∃ added, (cmds.foldl (step h) s).closed = added ++ s.closed := by
  induction cmds generalizing s with
  | nil => exact ⟨good, [], rfl⟩
  | cons cmd rest ih =>
    obtain ⟨safe, first, hf⟩ := step_safe h s cmd good
    obtain ⟨last, more, hm⟩ := ih _ safe
    exact ⟨last, more ++ first, by simp [hm, hf]⟩

theorem terminal_immutable (h : Head) (s : State) (cmds : List Action)
    (final : settled s.phase) : cmds.foldl (step h) s = s := by
  induction cmds with
  | nil => rfl
  | cons cmd rest ih =>
    cases cmd <;> cases hp : s.phase <;>
      simp_all [step, reserve, resolve, settled]

theorem stale_receipt (h : Head) (s : State) (a : Attempt) (t : Nat)
    (r : Receipt) (reply : Reply) (openAttempt : s.phase = .active a)
    (wrong : r ≠ a.receipt ∨ r.head ≠ h) : resolve h s t r reply = s := by
  rcases wrong with diff | diff <;> simp [resolve, openAttempt, diff]

theorem deadline (h : Head) (s : State) (a : Attempt) (t : Nat)
    (r : Receipt) (reply : Reply) (openAttempt : s.phase = .active a)
    (external : reply ≠ .timeout) (late : a.deadline ≤ t) :
    resolve h s t r reply = s := by
  simp [resolve, openAttempt, external, Nat.not_lt.mpr late]

theorem last_failure (h : Head) (s : State) (a : Attempt) (now : Nat)
    (reply : Reply) (active : s.phase = .active a) (same : a.receipt.head = h)
    (valid : allowed h.mode reply) (later : a.started ≤ now)
    (window : if reply = .timeout then a.deadline ≤ now else now < a.deadline)
    (failure : confirms reply = false) (last : number s = 5) :
    let result := resolve h s now a.receipt reply
    result.phase = .dead ∧ result.closed = ⟨a, reply, now⟩ :: s.closed ∧
      prefixEnd h result = h.offset + 1 := by
  simp [resolve, active, same, valid, later, window, close, failure, last, prefixEnd, settled]

theorem rejected_push (n : Nat) (bad : n < 200 ∨ 300 ≤ n) :
    confirms (.http n) = false := by simp [confirms]; omega

theorem only_success_acknowledged (h : Head) (s : State) (good : Safe h s)
    (done : s.phase = .acknowledged) :
    ∃ a xs, s.closed = a :: xs ∧
      (a.reply = .ack ∨ ∃ n, a.reply = .http n ∧ 200 ≤ n ∧ n < 300) := by
  simp only [Safe, done] at good
  obtain ⟨_, _, x, xs, hx, success, _⟩ := good
  refine ⟨x, xs, hx, ?_⟩
  cases he : x.reply <;> simp_all [confirms]

end Dispatch
end Whistle
