import Settlement

namespace Whistle.PushContinue
open Settlement

/- Continue for one bound publication and Subscription.
   Time inputs are guarded millisecond floors. Each active reservation
   projects the private nonce to owner and its per-cycle ID to attempt.
   Job is an immutable logical identity, not storage retention. -/
structure Policy where
  retry : DeliveryPolicy.Retry
  limit : Nat
  bound : limit ≤ 65535

structure Job where
  publication : Nat
  payload : List UInt8
  ttl : Nat
  deriving DecidableEq

structure Head where
  job : Job
  cycle : Nat := 0
  attempt : Nat := 0
  failures : Nat := 0
  continued : Nat := 0
  progress : Nat := 0
  phase : Phase := .idle
  due : Nat := 0
  start : Nat := 0
  owner : Nat := 0
  -- Volatile right of the winning invocation. Recovery cannot restore it.
  canSettle : Bool := false
  deriving DecidableEq

def Head.lease (s : Head) := DeliveryPolicy.reserve s.job.ttl s.start s.attempt true

structure Frame where
  publication : Nat
  cycle : Nat
  obs : PushObservation
  values : List (List Char)
  deriving DecidableEq

-- WH-CONT-01. Normalize absent or malformed fields to zero, which
-- cannot advance even the initial checkpoint.
def marker : List (List Char) → Nat
  | [v] =>
    if v.length ≤ 20 then
      let n := v.foldl (fun a c => a * 10 + (c.toNat - 48)) 0
      if v.all Char.isDigit ∧ v.head? ≠ some '0' ∧ n < 18446744073709551616 then n else 0
    else 0
  | _ => 0

theorem marker_bound (values : List (List Char)) : marker values < 18446744073709551616 := by
  unfold marker
  split <;> grind

inductive Outcome | success | more (n : Nat) | failure deriving DecidableEq

def classify (p : Policy) (s : Head) (f : Frame) : Outcome :=
  if f.obs.reason = .accepted then .success
  else if f.obs.reason = .rejected ∧ f.obs.status = 409 ∧
      s.continued < p.limit ∧ s.progress < marker f.values then .more (marker f.values)
  else .failure

theorem exact_more (p : Policy) (s : Head) (f : Frame) (n : Nat) :
    classify p s f = .more n ↔
      f.obs.observed < DeliveryPolicy.pushDeadline f.obs.lease f.obs.sent f.obs.timeout ∧
      f.obs.observedTick < f.obs.sentTick + f.obs.timeout ∧ f.obs.status = 409 ∧
      s.continued < p.limit ∧ s.progress < n ∧ n = marker f.values := by
  unfold classify PushObservation.reason
  grind

theorem success_iff (p : Policy) (s : Head) (f : Frame) :
    classify p s f = .success ↔ f.obs.accepted = true := by
  unfold classify PushObservation.accepted
  grind

theorem disabled (p : Policy) (s : Head) (f : Frame)
    (off : p.limit = 0) (bad : f.obs.reason ≠ .accepted) :
    classify p s f = .failure := by simp [classify, off, bad]

-- WH-CONT-02/03. Each branch describes the durable result of one Apply.
def advance (s : Head) (now n : Nat) : Head :=
  {s with phase := .idle, continued := s.continued + 1, progress := n, due := now}

def failure (p : Policy) (s : Head) (now sample : Nat) : Head :=
  match DeliveryPolicy.failure p.retry s.job.ttl now (s.failures + 1) sample with
  | .waiting due => {s with phase := .idle, failures := s.failures + 1, due}
  | .held => {s with phase := .held, failures := s.failures + 1}
  | .ttlExpired => {s with phase := .elapsed}

def close (p : Policy) (s : Head) (f : Frame) (now sample : Nat) : Head :=
  match classify p s f with
  | .success => {s with phase := .acked}
  | .more n => advance s now n
  | .failure => failure p s now sample

def watermark (s : Head) (offset : Nat) : Nat :=
  if terminal s.phase then offset + 1 else offset

theorem continuation (p : Policy) (s : Head) (f : Frame) (now sample n offset : Nat)
    (more : classify p s f = .more n) :
    let t := close p s f now sample
    t.job = s.job ∧ t.cycle = s.cycle ∧ t.attempt = s.attempt ∧ t.phase = .idle ∧
    t.due = now ∧ t.progress = n ∧ s.progress < n ∧ t.continued = s.continued + 1 ∧
    t.failures = s.failures ∧ watermark t offset = offset := by
  have h := (exact_more _ _ _ _).mp more
  simp [close, more, advance, watermark, terminal, h.2.2.2.2.1]

theorem no_retire (x : Transport.Cursor) (g : Scope) (now w : Nat)
    (r : Transport.Receipt) (s : Head) (due n : Nat) :
    Transport.retire x g now w r (watermark (advance s due n) x.next) = x :=
  Transport.no_early_ack _ _ _ _ _ _ (Nat.le_refl _)

theorem exhausted (p : Policy) (s : Head) (now sample : Nat)
    (last : s.failures + 1 = p.retry.attempts) (live : DeliveryPolicy.Live s.job.ttl now) :
    (failure p s now sample).phase = .held := by
  simp [failure, DeliveryPolicy.failure, last, live]

-- WH-CONT-04. The original observation and parsed fields are fixed
-- through conflicts. Unknown models both actual storage outcomes.
def owns (s : Head) (f : Frame) : Bool :=
  decide (s.phase = .active ∧ f.publication = s.job.publication ∧ f.cycle = s.cycle ∧
    f.obs.lease = s.lease ∧ f.obs.owner = s.owner ∧ s.canSettle)

def settle (p : Policy) (s : Head) (f : Frame) (sample : Nat) : List PushRead → Head
  | [] => s
  | r :: rs =>
    if owns s f ∧ r.cancelled = false ∧ f.obs.current r then
      match r.reply with
      | .conflict => settle p s f sample rs
      | .committed | .unknown true =>
        close p s f (DeliveryPolicy.decisionTime r.clock f.obs.sent f.obs.observed r.clock) sample
      | _ => s
    else s

theorem stale (p : Policy) (s : Head) (f : Frame) (sample : Nat) (rs : List PushRead)
    (lost : owns s f = false) : settle p s f sample rs = s := by
  cases rs <;> simp [settle, lost]

theorem conflict (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (r : PushRead) (rs : List PushRead) (winner : owns s f)
    (ok : f.obs.current r) (live : r.cancelled = false) (no : r.reply = .conflict) :
    settle p s f sample (r :: rs) = settle p s f sample rs := by
  simp [settle, winner, ok, live, no]

theorem no_blind_retry (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (r : PushRead) (rs : List PushRead) (other : r.reply ≠ .conflict) :
    settle p s f sample (r :: rs) = settle p s f sample [r] := by
  cases h : r.reply <;> simp_all [settle]
  rename_i b
  cases b <;> rfl

theorem committed_more (p : Policy) (s : Head) (f : Frame) (sample n : Nat)
    (r : PushRead) (rs : List PushRead) (winner : owns s f)
    (ok : f.obs.current r) (live : r.cancelled = false)
    (yes : r.reply = .committed ∨ r.reply = .unknown true)
    (more : classify p s f = .more n) :
    settle p s f sample (r :: rs) =
      advance s (DeliveryPolicy.decisionTime r.clock f.obs.sent f.obs.observed r.clock) n := by
  rcases yes with h | h <;> simp [settle, winner, ok, live, h, close, more]

def check (s : Head) (now shared owner : Nat) (grant : Bool) : Head :=
  if s.phase ≠ .idle then s
  else if ¬DeliveryPolicy.Live s.job.ttl (max now shared) then {s with phase := .elapsed}
  else if grant ∧ s.due ≤ now then
    {s with phase := .active, attempt := s.attempt + 1, start := max now shared, owner, canSettle := true}
  else s

def expire (p : Policy) (s : Head) (cycle attempt now sample : Nat) : Head :=
  if s.phase = .active ∧ cycle = s.cycle ∧ attempt = s.attempt ∧ s.lease.deadline ≤ now
  then failure p s now sample else s

-- Project an authorized Redrive followed by matching private head arrival.
def redrive (s : Head) (now : Nat) : Head :=
  if s.phase = .held ∧ DeliveryPolicy.Live s.job.ttl now ∧ s.cycle < 18446744073709551615 then
    {job := s.job, cycle := s.cycle + 1, progress := s.progress}
  else s

inductive Action
  | reserve (now shared owner : Nat) (grant : Bool)
  | reply (f : Frame) (sample : Nat) (reads : List PushRead)
  | timeout (cycle attempt now sample : Nat)
  | rebind (now : Nat)
  | restart | reassign | lostResponse

def stop (s : Head) : Head := {s with canSettle := false}

-- A reply action contains the entire settlement loop. Only its internal
-- confirmed conflicts may keep the observed response alive.
def step (p : Policy) (s : Head) : Action → Head
  | .reserve now shared owner grant => check s now shared owner grant
  | .reply f sample rs => if owns s f then stop (settle p s f sample rs) else s
  | .timeout cycle attempt now sample => expire p s cycle attempt now sample
  | .rebind now => redrive s now
  | .restart | .reassign | .lostResponse => stop s

-- Open reservations and closures must balance even after uncertainty.
def Safe (p : Policy) (s : Head) : Prop :=
  s.continued ≤ p.limit ∧ s.failures ≤ p.retry.attempts ∧
  s.attempt ≤ p.limit + p.retry.attempts ∧
  s.progress < 18446744073709551616 ∧ s.cycle < 18446744073709551616 ∧
  (s.phase = .idle → s.failures < p.retry.attempts ∧ s.attempt = s.continued + s.failures) ∧
  (s.phase = .active → s.failures < p.retry.attempts ∧ s.attempt = s.continued + s.failures + 1) ∧
  (s.phase = .held → s.failures = p.retry.attempts)

theorem ack_requires_settlement (p : Policy) (s : Head) (x : Transport.Cursor) (g : Scope)
    (now worker : Nat) (r : Transport.Receipt) (ok : Safe p s)
    (moved : Transport.retire x g now worker r (watermark s x.next) ≠ x) :
    s.phase = .acked ∨ s.phase = .elapsed ∨ (s.phase = .held ∧ s.failures = p.retry.attempts) := by
  have h := (Transport.only_settled_head_advances _ _ _ _ _ _ moved).1
  cases hp : s.phase <;> simp_all [Safe, watermark, terminal]

def Ordered (s t : Head) : Prop :=
  t.job = s.job ∧ s.progress ≤ t.progress ∧
  (s.cycle < t.cycle ∨ (s.cycle = t.cycle ∧ s.attempt ≤ t.attempt ∧
      s.failures ≤ t.failures ∧ s.continued ≤ t.continued))

theorem initial (p : Policy) (j : Job) : Safe p {job := j} := by
  have := p.retry.budget
  simp [Safe]
  omega

theorem stable (p : Policy) (s : Head) (ok : Safe p s) : Safe p s ∧ Ordered s s := by
  simp [ok, Ordered]

theorem failure_safe (p : Policy) (s : Head) (now sample : Nat)
    (ok : Safe p s) (active : s.phase = .active) :
    Safe p (failure p s now sample) ∧ Ordered s (failure p s now sample) := by
  unfold failure DeliveryPolicy.failure
  split <;> simp [Safe, Ordered] at * <;> grind

theorem close_safe (p : Policy) (s : Head) (f : Frame) (now sample : Nat)
    (ok : Safe p s) (active : s.phase = .active) :
    Safe p (close p s f now sample) ∧ Ordered s (close p s f now sample) := by
  unfold close
  cases h : classify p s f with
  | failure => exact failure_safe _ _ _ _ ok active
  | success => simp [Safe, Ordered] at * <;> grind
  | more n =>
    have valid := (exact_more _ _ _ _).mp h
    have bound := marker_bound f.values
    simp [Safe, Ordered, advance] at * <;> grind

theorem settle_safe (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (rs : List PushRead) (ok : Safe p s) :
    Safe p (settle p s f sample rs) ∧ Ordered s (settle p s f sample rs) := by
  induction rs with
  | nil => exact stable _ _ ok
  | cons r rs ih =>
    rw [settle]
    split
    · rename_i guard
      have active : s.phase = .active := (of_decide_eq_true guard.1).1
      split <;> first | exact ih | exact close_safe _ _ _ _ _ ok active | exact stable _ _ ok
    · exact stable _ _ ok

theorem preserves (p : Policy) (s : Head) (a : Action) (ok : Safe p s) :
    Safe p (step p s a) ∧ Ordered s (step p s a) := by
  cases a with
  | reply f sample rs =>
    simp only [step]
    split
    · exact settle_safe p s f sample rs ok
    · exact stable _ _ ok
  | reserve =>
    simp only [step, check]
    repeat' split
    all_goals first | exact stable _ _ ok | simp [Safe, Ordered] at * <;> grind
  | timeout =>
    simp only [step, expire]
    split
    · rename_i guard
      exact failure_safe _ _ _ _ ok guard.1
    · exact stable _ _ ok
  | rebind =>
    have := p.retry.budget
    simp only [step, redrive]
    split
    · simp [Safe, Ordered] at * <;> omega
    · exact stable _ _ ok
  | restart | lostResponse | reassign => exact stable _ _ ok

def run (p : Policy) (s : Head) (actions : List Action) := actions.foldl (step p) s

theorem trace (p : Policy) (s : Head) (actions : List Action) (ok : Safe p s) :
    Safe p (run p s actions) ∧ Ordered s (run p s actions) := by
  induction actions generalizing s with
  | nil => exact stable _ _ ok
  | cons a rest ih =>
    obtain ⟨next, first⟩ := preserves p s a ok
    obtain ⟨last, later⟩ := ih _ next
    refine ⟨last, ?_⟩
    change Ordered s (run p (step p s a) rest)
    unfold Ordered at *
    grind

theorem bounded_attempt (p : Policy) (j : Job) (actions : List Action) :
    (run p {job := j} actions).attempt ≤ 65567 := by
  have := (trace p _ actions (initial p j)).1.2.2.1
  have := p.bound
  have := p.retry.budget
  omega

theorem fresh (s : Head) (now shared owner : Nat)
    (ready : s.phase = .idle) (due : s.due ≤ now)
    (live : DeliveryPolicy.Live s.job.ttl (max now shared)) :
    let t := check s now shared owner true
    t.phase = .active ∧ t.attempt = s.attempt + 1 ∧ t.cycle = s.cycle ∧
      t.job = s.job ∧ t.progress = s.progress := by simp [check, ready, due, live]

theorem overflow (s : Head) (now : Nat) (full : s.cycle = 18446744073709551615) :
    redrive s now = s := by simp [redrive, full]

theorem paused (s : Head) (now shared owner : Nat) :
    (check s now shared owner false).attempt = s.attempt := by
  unfold check
  repeat' split
  all_goals simp_all

theorem elapsed (p : Policy) (s : Head) (now sample : Nat)
    (past : ¬DeliveryPolicy.Live s.job.ttl now) :
    (failure p s now sample).phase = .elapsed := by
  simp [failure, DeliveryPolicy.failure, past]

theorem duplicate (p : Policy) (s : Head) (now n sample : Nat)
    (f : Frame) (rs : List PushRead) :
    settle p (advance s now n) f sample rs = advance s now n := by
  apply stale
  simp [owns, advance]

theorem old_cycle (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (rs : List PushRead) (wrong : f.cycle ≠ s.cycle) :
    settle p s f sample rs = s := by
  apply stale
  simp [owns, wrong]

theorem old_attempt (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (rs : List PushRead) (wrong : f.obs.lease.receipt ≠ s.attempt) :
    settle p s f sample rs = s := by
  apply stale
  have ne : f.obs.lease ≠ s.lease := fun h => wrong (congrArg DeliveryPolicy.Lease.receipt h)
  simp [owns, ne]

theorem stalled (p : Policy) (s : Head) (f : Frame) (code : f.obs.status = 409)
    (stop : p.limit ≤ s.continued ∨ marker f.values ≤ s.progress) :
    classify p s f = .failure := by
  unfold classify PushObservation.reason
  grind

theorem late (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (r : PushRead) (rs : List PushRead) (past : s.lease.deadline ≤ r.clock) :
    settle p s f sample (r :: rs) = s := by
  rw [settle]
  split
  · rename_i guard
    obtain ⟨_, _, _, _, _, _, _, _, bound, _⟩ := guard.2.2
    have same : f.obs.lease = s.lease := (of_decide_eq_true guard.1).2.2.2.1
    rw [same] at bound
    unfold DeliveryPolicy.decisionTime at bound
    omega
  · rfl

-- A dispatch right is issued only by a newly won reservation. Neither
-- retrying a settlement nor reading a recovered active row can issue it.
def dispatch (s : Head) : Action → Bool
  | .reserve now shared owner grant =>
    decide (s.attempt < (check s now shared owner grant).attempt)
  | _ => false

theorem dispatch_fence (p : Policy) (s : Head) (a : Action) (send : dispatch s a) :
    s.phase = .idle ∧ (step p s a).phase = .active ∧
    (step p s a).attempt = s.attempt + 1 ∧ (step p s a).cycle = s.cycle := by
  cases a <;> simp [dispatch, step] at *
  unfold check at *
  grind

theorem stopped_reply (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (rs : List PushRead) :
    step p (stop s) (.reply f sample rs) = stop s := by simp [step, owns, stop]

theorem uncertain_stop (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (r : PushRead) (rs : List PushRead) (winner : owns s f)
    (unknown : r.reply = .unknown false) :
    step p s (.reply f sample (r :: rs)) = stop s := by
  simp [step, settle, winner, unknown]

-- No command can restore a consumed right on this or an older ticket.
def Fenced (cycle attempt : Nat) (s : Head) : Prop :=
  cycle < s.cycle ∨ (cycle = s.cycle ∧
    (attempt < s.attempt ∨ (attempt = s.attempt ∧ s.canSettle = false)))

theorem stays_fenced (p : Policy) (s : Head) (actions : List Action) (ok : Safe p s)
    (c a : Nat) (lost : Fenced c a s) : Fenced c a (run p s actions) := by
  induction actions generalizing s with
  | nil => exact lost
  | cons act rest ih =>
    have h := preserves p s act ok
    apply ih _ h.1
    obtain ⟨_, _, order⟩ := h.2
    unfold Fenced at *
    cases act <;> simp only [step, stop, check, expire, failure, redrive] at * <;> grind

namespace Examples

def policy : Policy :=
  ⟨⟨2, 1000, 8000, 2, false, by decide, by decide, by decide⟩, 33, by decide⟩

def start : Head := {job := ⟨7, [1,2], 90000⟩}

def frame (s : Head) (status : Nat) (vs : List (List Char)) : Frame :=
  ⟨s.job.publication, s.cycle,
    ⟨s.lease, s.owner, s.start, 0, 10000, s.start, 0, status⟩, vs⟩

def readAt (s : Head) (reply : PushReply) : PushRead :=
  ⟨s.attempt, s.owner, true, false, s.start, 0, 30000, reply⟩

def deliver (s : Head) (now status : Nat) (vs : List (List Char)) : Head :=
  let t := step policy s (.reserve now 0 8 true)
  step policy t (.reply (frame t status vs) 0 [readAt t .committed])

def many : Head :=
  (List.range 33).foldl (fun s i => deliver s (i+1) 409 [Nat.toDigits 10 (i+1)]) start

set_option maxRecDepth 8192 in
set_option maxHeartbeats 1500000 in
theorem long_run :
    many.phase = .idle ∧ many.attempt = 33 ∧ many.progress = 33 ∧
    many.failures = 0 ∧ many.continued = 33 ∧
    (deliver many 34 204 []).phase = .acked ∧
    (deliver many 34 409 [['3','4']]).failures = 1 := by decide

theorem interleaved :
    let first := deliver start 0 500 []
    let next := deliver first 1000 409 [['1']]
    let last := deliver next 1001 409 [['1']]
    first.due = 1000 ∧ next.failures = 1 ∧ next.phase = .idle ∧
      last.failures = 2 ∧ last.phase = .held ∧
      (redrive last 1010).cycle = 1 ∧ (redrive last 1010).progress = 1 := by decide

theorem protocol :
    (deliver start 0 202 []).phase = .acked ∧
    (deliver start 0 202 [['1']]).phase = .acked ∧
    (deliver start 0 409 []).failures = 1 ∧
    (deliver start 0 400 [['1']]).failures = 1 ∧
    marker [['1'],['1']] = 0 ∧ marker [['1',',','2']] = 0 ∧ marker [['0','1']] = 0 ∧
    marker [['+','1']] = 0 ∧
    marker [Nat.toDigits 10 18446744073709551616] = 0 ∧
    marker [Nat.toDigits 10 18446744073709551615] = 18446744073709551615 := by decide

theorem uncertainty :
    let t := check start 0 0 8 true
    let f := frame t 409 [['1']]
    let lost := settle policy t f 0 [readAt t (.unknown false), readAt t .committed]
    let won := settle policy t f 0 [readAt t .conflict, readAt t (.unknown true)]
    let recovered := run policy lost [.restart, .reassign, .lostResponse, .reserve 9 0 9 true]
    lost = t ∧ recovered = stop t ∧ won.phase = .idle ∧ won.progress = 1 ∧
      settle policy won f 0 [readAt t .committed] = won ∧
      check won 1 0 9 false = won ∧ (check won 1 90000 9 false).phase = .elapsed ∧
      (expire policy recovered 0 1 30000 0).failures = 1 ∧
      (expire policy recovered 0 1 90000 0).phase = .elapsed := by decide

theorem lost_then_restart :
    let t := check start 0 0 8 true
    let f := frame t 409 [['1']]
    let replay := Action.reply f 0 [readAt t .committed]
    run policy t [.reply f 0 [readAt t (.unknown false)], .restart, replay] = stop t ∧
    run policy t [.reassign, replay] = stop t ∧
    run policy t [.lostResponse, replay] = stop t ∧
    (run policy t [.restart, .timeout 0 1 30000 0, .reserve 31000 0 9 true]).attempt = 2 :=
  by decide

theorem cutoff :
    let t := check start 0 0 8 true
    let f := frame t 409 [['1']]
    let lateFrame := {f with obs := {f.obs with observedTick := 10000}}
    let r := readAt t .committed
    classify policy t lateFrame = .failure ∧
      settle policy t f 0 [readAt t .conflict, {r with elapsed := 30000}] = t ∧
      settle policy t f 0 [{r with owner := 9}] = t ∧
      settle policy t f 0 [{r with clock := 30000}] = t := by decide

end Examples
end Whistle.PushContinue
