import Settlement
import History
import PushContinue

open Whistle

-- Each line contains an input trace and the projected observations.
-- All time offsets are in milliseconds. Keep the reference decisions
-- in the verified modules, separate from this serialization adapter.
def start : Settlement.Head := ⟨.idle, 0, 0⟩

-- L3. Each row requests one real reservation, optional extension, completion
-- or silence, then recovery. op 3 and 4 reconcile a committed ACK or NACK
-- whose first response was lost. Replay of the same durable transition is
-- represented by one successful abstract command per the model assumptions.
def policy (budget : Nat) : DeliveryPolicy.Retry :=
  if budget = 1 then ⟨1,1000,8000,2,false,by decide,by decide,by decide⟩
  else DeliveryPolicy.defaults

def evaluate (ttlOffset age target op budget : Nat) : String :=
  let base := 100000
  let ttl := if ttlOffset = 0 then 0 else ttlOffset + base
  let now := base + age
  let a := DeliveryPolicy.reserve ttl base 7 false
  let lease := if target = 0 then a else DeliveryPolicy.extend ttl a ⟨7,base,base + target⟩
  let opened := Settlement.step budget false start (.check true)
  let success := (op == 0 || op == 3) && decide (now < lease.deadline)
  let elapsed := decide (¬DeliveryPolicy.Live ttl now)
  let done := if op == 2 && decide (now < lease.deadline) then opened
    else Settlement.step budget elapsed opened (.close true success)
  let due := match done.phase, DeliveryPolicy.failure (policy budget) ttl now 1 0 with
    | .idle, .waiting t => t
    | _, _ => 0
  let phase := match done.phase with
    | .idle => "waiting"
    | .active => "active"
    | .acked => "acked"
    | .held => "held"
    | .elapsed => "elapsed"
  let count := done.opened - done.closed
  s!"{lease.deadline} {phase} {due} {Settlement.watermark 0 done} {count}"

def retryGate (ttl shared : Nat) (paused : Bool) : String :=
  let p : Flow.Limits := ⟨0, 0⟩
  let later := Flow.step p Flow.initial (.reserve 9 shared 0)
  let f := if paused then Flow.step p later (.control true ⟨1,7,0,true⟩ shared) else later
  let due := match DeliveryPolicy.failure DeliveryPolicy.defaults ttl 0 1 0 with
    | .waiting t => t
    | _ => 0
  let (f', h) := Settlement.checkIdle p f 10 0 ttl due 5 1
  let state := match h.phase with
    | .elapsed => "elapsed"
    | .idle => "waiting"
    | _ => "unexpected"
  s!"{state} {h.opened} {Settlement.watermark 1 h} {f'.active.length}"

-- A resolved four-revision history. The continuation starts after
-- revision 1. A collector can interrupt any short scan, or run first
-- when expiry was observed before a clock rollback.
def continuation (observed count : Nat) : String :=
  let live := History.collect 100 observed [99] true
  let scanned := if live then [2,3,4].take count else []
  match History.page 1 4 2 scanned with
  | none => "stale"
  | some rows => s!"{rows.length} {rows.getLast!} {decide (rows.length < scanned.length)}"

-- The driver supplies the virtual ticks of successive guard decisions.
-- Uncontended reads are immediate. Rejected guards back off up to 128 ms.
def retryTick (n : Nat) : Nat :=
  ((List.range n).map (fun i => 2 ^ min i 7)).sum

-- One HTTP result, then guarded settlement.
open Settlement in
def pushCase (ttl status observed conflicts : Nat) (mode : String)
    (before tick : Nat) : String :=
  let lease := DeliveryPolicy.reserve ttl 0 7 true
  let o : PushObservation := ⟨lease, 42, 0, before, 10000, observed, before, status⟩
  let initial : PushRead := ⟨7, 42, true, false, observed, before, lease.deadline, .conflict⟩
  let reply : PushReply := match mode with
    | "lost" => .unknown true
    | "unknown" => .unknown false
    | "full" => .full
    | _ => .committed
  let last := { initial with
    reply := reply
    owner := if mode == "owner" then 43 else 42
    cancelled := mode == "cancel"
    clock := if mode == "deadline" then lease.deadline else observed
    elapsed := tick }
  let attempts := (List.range conflicts).map fun i =>
    { initial with elapsed := before + retryTick i }
  let run := pushTrace o (attempts ++ [last])
  let verdict := match run.stop with
    | .committed => "confirmed"
    | .unknown _ => "unknown"
    | .cancelled => "cancelled"
    | .stale => "stale"
    | .full => "full"
    | .pending => "pending"
  let h := pushHead 5 (step 5 false start (.check true)) o run.stop
  let phase := match h.phase with
    | .active => "active"
    | .idle => "waiting"
    | .acked => "acked"
    | _ => "unexpected"
  let cause := if h.closed = 0 then "none" else match o.reason with
    | .accepted => "ok"
    | .transport => "transport"
    | .rejected => "rejected"
  let input := s!"push {ttl} {status} {observed} {conflicts} {mode} {before} {tick}"
  let outcome := s!"{run.submissions.length} {verdict} {phase} {h.opened + h.closed}"
  s!"{input} {outcome} {watermark 0 h} {h.opened - h.closed} {cause}"

-- Wire adapter for real HTTP. Each step supplies one status and an
-- ordered list of raw marker values. Project durable state after restart.
open PushContinue in
def continueCase (chain : List (Nat × List String)) : IO Unit := do
  let mut s := Examples.start
  let mut inputs : Array String := #[]
  let mut states : Array String := #[]
  for (status, values) in chain do
    let now := max 1000 s.due
    let before := s
    s := Examples.deliver s now status (values.map String.toList)
    inputs := inputs.push s!"{status}/{String.intercalate "|" values}"
    let outcome := match s.phase with
      | .acked => "ack"
      | .held => "held"
      | .idle => if before.progress < s.progress then "continue" else "retry"
      | _ => "unexpected"
    let due := if s.phase == .idle then s.due else 0
    states := states.push s!"{outcome}/{s.attempt}/{s.progress}/{s.continued}/{s.failures}/{due}/{PushContinue.watermark s 0}"
  IO.println s!"continue {String.intercalate ";" inputs.toList} {String.intercalate ";" states.toList}"

def main : IO Unit := do
  let long := (List.range 33).map fun i => (409,[toString (i+1)])
  for pre in [[],[(500,[])],[(409,["2"])],[(500,[]),(409,["2"])],long] do
    for status in [202,204,409,500] do
      for vs in [[],["0"],["1"],["2"],["34"],["01"],["+1"],["1,2"],["1","2"],
          ["18446744073709551615"],["18446744073709551616"]] do
        continueCase (pre ++ [(status,vs)])
  for ttl in [0,1,500,29999,30000,30001,60000] do
    for age in [0,1,499,500,29999,30000,30001,60000] do
      for target in [0,29999,30001,60000,300000,300001] do
        for op in [0,1,2,3,4] do
          for budget in [1,5] do
            IO.println s!"settle {ttl} {age} {target} {op} {budget} {evaluate ttl age target op budget}"
  for ttl in [500,1000,1001,2000] do
    for shared in [499,500,999,1000,1001,2000] do
      for paused in [false,true] do
        IO.println s!"gate {ttl} {shared} {paused} {retryGate ttl shared paused}"
  for observed in [99,100,101] do
    for count in [0,1,2,3] do
      IO.println s!"page {observed} {count} {continuation observed count}"
  for elapsed in [14998,14999,15000,15001] do
    for conflict in [false,true] do
      let first := if conflict then Settlement.ApplyResult.conflict else .committed
      let sent := Settlement.pullSubmissions [(elapsed, first), (elapsed+1, .committed)]
      IO.println s!"poll {elapsed} {conflict} {sent.length} {decide (sent.length > conflict.toNat)}"
  for (ttl,status,observed) in [(0,204,0),(0,204,9999),(0,204,10000),(0,503,1),
      (0,0,1),(1500,204,0)] do
    for conflicts in [0,1,7,8,9,16] do
      for mode in ["commit","unknown","lost","full","delayed"] do
        IO.println (pushCase ttl status observed conflicts mode 0 (retryTick conflicts))
      if conflicts > 0 then
        for mode in ["cancel","owner","deadline"] do
          IO.println (pushCase ttl status observed conflicts mode 0 (retryTick conflicts))
  -- Elapsed time includes reservation confirmation. A response at service
  -- time +9999 after 2000 monotonic ms brings the cutoff to tick 22001.
  for (before,observed,tick) in [(29000,0,29999),(29000,0,30000),
      (2000,9999,22000),(2000,9999,22001)] do
    IO.println (pushCase 0 204 observed 1 "rollback" before tick)
  for (ttl,observed) in [(0,30000),(1500,1500)] do
    IO.println (pushCase ttl 204 observed 0 "commit" 0 0)
