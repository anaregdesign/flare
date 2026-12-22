import Scale
open Whistle.Scale

def main (args : List String) : IO Unit := do
  if args == ["partition"] then
    for p in [0,255,256,4095,4294967294,4294967295] do
      IO.println s!"{p} {validPartition p}"
    return
