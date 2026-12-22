"""Check the complete Push Continue contract against its reviewed vocabulary."""
from pathlib import Path
import re
import unicodedata

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs/push-continue.md"
MODEL = (ROOT / "formal/PushContinue.lean").read_text()

# Words in the 22 glossary definitions and the inherited W01–W15 contract.
# Sentence-initial capitals, common inflections and literal code have their
# own spelling. Update only after reviewing each new word in context.
PROSE = set("""
01 02 03 04 1 18446744073709551615 2 20 202 204 2xx 32 33 34 409 500 58 64-bit 65535 65567 68
A ACK ASCII Accepted After All Allocate An Apply Assumed At Authorized Both Broker C01 C02 C03
C04 C05 C06 C07 C08 C09 C10 C11 C12 C13 C14 C15 C16 C17 C18 C19 C20 C21 C22 Close Compare
Compatibility Continue DLQ Delivery Disabled Drain Durable Earlier Earliest Every Fail Fence
Field For Glossary Go HTTP HistoryRecord Hitch ID IDs Identity If Ignore In Independent Issue
Keep Keyspace Lean Maximum Meaning Message Multiplying Namespace Never No Node.js Number
Observed Older Omission On One Only Original POST Pause Permission Private Proven Pull Push
Reconcile Recovery Redrive Reject Rejected Require Requirement Requirements Restart Retry
Return Run Single Stop Store Subscription SubscriptionStatus Term Tested The These This
Unsigned Unverified Upgrade Use Verification Volatile W01 W03 W10 W11 W12 W13 W14 W15 WH-CONT
WH-CONT-01 WH-CONT-02 WH-CONT-03 WH-CONT-04 Whistle.PushContinue With Zero a abstracts accept
accepted acknowledge action active actual additional admission advance advances after again
against agree ahead aliases all allowed allowing alone already an and another application
arbitrary are areas arithmetic as ask assignment assumption at atomic atomically attempt
attempts authenticated authorized available backoff before behavior behind binaries binding
blocks bodies body both bound bounded bounds broker budget but by bytes caller can
cancellation cannot canonical capacity carrying case change charge charged charges check
checked checkpoint checkpoints checks clock close closed closures column comma commits
committed compare comparison completed concurrent configured confirm confirmed conflict
consumes consumption containing continuation contract count counter counts covers current
cutoff cutoffs cycle dead dead-letter deadline deadlines decimal decision definitions delay
delete delivery describe described digits disabled disables dispatch distinct draining dropped
due duplicate durability durable durably each effective effects enabled enabling enforces
entire entry equal error evaluate even every exact exactly examples executable exhausted
exhausts existing expiry expose extends fail failure failures fairness faults field fields
final finite first fixed floors flow follow followed for format fresh from further gives
glossary grants guarded has have head header held here hidden higher history idempotency
idempotently identity immutable in in-place include includes including inconclusive increases
increasing incremented increments independently index initially input inputs inspecting
integer invalid invocation is isolating issue it its keep lane last leading lease leave leaves
left letter letters lexicographically lie limit limits lists live load locally logical loop
lose loss lost lower manifest marker matching maximum may meanings means memory message
migration milliseconds missing model monotonic most must names native neither network new next
no non-2xx nonce nonces nor not nothing number numbered numbers observed occurs of offer
offset old older on one only open opens operation opts or orders ordinal ordinary origin
original other outcome outcomes over overflow own owner ownership pagination pair parsed
parses parsing partial partition path pause payload per perform permission permit permits
persist persistence physical pins policy possible prefix preserve preserves prevent priority
private process progress proof proxies proxy public publication publish queue queues race
range read readers reads reason receipt receive receivers reconcile record recorded recover
recovered refer reference rejected release remains removes reopen repeated replace replay
replicas replies reply replying report reported request requests require requirements requires
reservation reservations reserve resets resolve response responses restart result retain
retained retry return revision revisions right rollback rollout room rules same saved scope
scoped send sender separators sequence service setting settled settlement settles sides sign
single spacing spend spends stable stale starts state status stay still stop stopped storage
strictly submit subscriber subscriptions success sum support survives sustained switching
table takes tests that the then third-party this through time timely timeout timeouts to token
traces tracks trailers transaction transfer transport unavailability uncertain unchanged
uncommitted under unit unsettled unspecified until uses valid validation value values
verification verify volatile wait way when while winning with within without work worker
writers writes zero zeros
""".split())
LITERALS = set("""
`(cycle, attempt)`
`+1`
`01`
`Action.reply`
`Examples.cutoff`
`Examples.interleaved`
`Examples.long_run`
`Examples.lost_then_restart`
`Examples.protocol`
`Examples.uncertainty`
`Frame`
`Head.attempt`
`Head.canSettle`
`Head.cycle`
`Head.failures`
`Head.owner`
`Head.progress`
`Job`
`Nat`
`Outcome.more`
`Policy.limit`
`Policy.retry.attempts`
`PushObservation.current`
`PushObservation.reason`
`PushRead.active`
`PushRead.reply`
`STATE_CONTINUED`
`STATE_RETRY_WAITING`
`Settlement.Phase.acked`
`Whistle-Continue`
`Whistle-Progress`
`ack_requires_settlement`
`bounded_attempt`
`check`
`checkpoint`
`committed_more`
`conflict`
`continuation_count`
`continuation`
`continue-v1`
`disabled`
`dispatch_fence`
`duplicate`
`elapsed`
`exact_more`
`exhausted`
`failure_count`
`formal`
`fresh`
`initial`
`lake build`
`lake env lean -DwarningAsError=true Verify.lean`
`lake env leanchecker -v PushContinue`
`late`
`marker_bound`
`marker`
`max_attempts`
`max_continuations`
`no_blind_retry`
`no_retire`
`old_attempt`
`old_cycle`
`overflow`
`owns`
`paused`
`preserves`
`redrive`
`retry_at`
`scripts/check-differential.sh`
`scripts/check-hitch.sh`
`stalled`
`stays_fenced`
`success_iff`
`trace`
`uint64`
`uncertain_stop`
`unknown false`
`unknown true`
`watermark`
""".strip().splitlines())
TOKEN = re.compile(r'\]\([^)]+\)|`[^`]+`|\w+(?:[.-]\w+)*')


def check(text):
    if text != unicodedata.normalize("NFKC", text):
        raise ValueError("noncanonical Unicode")
    rows = re.findall(r'^\| (C\d+) \| (.+?) \| (.+?) \| (.+?) \|$', text, re.M)
    if [row[0] for row in rows] != [f"C{i:02}" for i in range(1, 23)]:
        raise ValueError("expected C01 through C22 in order")
    seen = set()
    body = text.split("## Requirements\n", 1)[1].replace("\n", " ")
    for key, term, meaning, uses in rows:
        folded = term.casefold()
        if folded in seen or not re.search(r'\b' + re.escape(term) + r's?\b', body, re.I):
            raise ValueError(f"{key} duplicate or unused term {term}")
        seen.add(folded)
        if not meaning.strip() or not uses.strip():
            raise ValueError(f"incomplete entry {key}")
    for i, line in enumerate(text.splitlines(), 1):
        for match in TOKEN.finditer(line):
            word = match[0]
            if word.startswith("]("):
                target = word[2:-1].split("#", 1)[0]
                if "://" in target or (DOC.parent / target).exists():
                    continue
            elif word in PROSE or word in LITERALS:
                continue
            raise ValueError(f"{DOC.name}:{i} unreviewed word, spelling or link {word}")
    table = text.split("## Verification", 1)[1].split("**Proven**", 1)[0]
    for claim in re.findall(r'`([\w.]+)`', table):
        if not re.search(r'^theorem ' + re.escape(claim.split(".")[-1]) + r'\b', MODEL, re.M):
            raise ValueError(f"missing theorem {claim}")


text = DOC.read_text()
check(text)
for old, new in [("checkpoint", "unlistedword"), ("Continue", "CONTINUE"),
                 ("| C05 | checkpoint |", "| C05 | attempt |"),
                 ("`Whistle-Progress`", "`whistle-progress`")]:
    try:
        check(text.replace(old, new, 1))
    except ValueError:
        continue
    raise SystemExit(f"Accepted unreviewed change {new}")
print("Checked Push Continue, 22 glossary entries and four negative cases")
