"""Audit the shared contract, including examples and the glossary itself."""
import re
import sys
import unicodedata
from pathlib import Path

DOC = Path(__file__).resolve().parents[1] / "sdks/go/contract.md"
HOST = DOC.parents[2] / "docs/hosting.md"
HANDOFF = HOST.with_name("handoff.md")
RECEIVER = HOST.with_name("receiver.md")
WORD = re.compile(r"[\w]+(?:-[\w]+)*")
FIXED = set("""API Flashlight Searchlight Whistle Go HTTP ID Lean Node SDK""".split())
LITERALS = {
    "*sdk.Client", "go.mod", "sdks/go", "sdks/go/direct", "direct.Open(ctx, config)",
    "Runtime.NewClient", "Runtime.Handler", "http.Handler", "Runtime.Close", "ClientParity",
    "boundary", "parity", "rejection", "accepted", "submissions", "reconcile", "knowledge",
    "checkRouteParity", "invalid_argument", "not_found", "ok",
}
# Ordinary prose and existing platform vocabulary. Domain terms are taken
# from the glossary. Only literal spellings in LITERALS are allowed in code.
PROSE = set("""
a absence abstract accept access acknowledged across adapter additional admission admitting
after again allowed alone an and another any application are as asserted assumes assumption
at audit authenticated authentication authorized automatically background be before behavior
between bind borrowed both bound by call calling calls can cancels cannot categories
category changes check checks choice claim classifies clean close code common competing
configuration configured connection construction constructors consumer context contract
conversion count coverage creating credential data decision defined definitions delegates
denied dependency describes determine distinguishes do document does drain durability each
effect either emits error every execution existing exists expected expiration explicit
explicitly exposes failed final finite fixed follow for formats fresh from generator
glossary has health here host hosting how identifier identities identity image
implementation imports in independent independently infer inference initialization inject
inputs instance instructions internal interpreting into invokes is it its itself leaves
lifecycle limits listener logical lost malformed manages matches matters meaning message
methods metrics missing model modeled mount mountable mounting name neither never no not
observations observed of on once one onto opening operations opposite or order ordered
outcomes outside over own owner passed path paths performing possible preserve preserves
procedure process product projects protocol prove public publication publish published
reached reaches read reads recovery refers reject rejects releasing replies reply request
required resolved resolving resources result results retain retains retries returns round
rules runs s same saved scope select separate separately sequence serves service shared
shutdown single six-step start started starting starts state stop storage stored
successfully supply supports switches tag takes task term test tests text that the their
then this those through to transport treat trip turn two untrusted unused use used uses
valid validation verify versioned via waits when whenever whose with without work write
writer writes package trust together closing binds
""".split())


# Technical vocabulary shared with the authentication, configuration,
# delivery and operations references linked from docs/specification.md.
HOST_NAMES = set("""CA TLS HTTP HTTPS JSON URI RPCs Topic Topics Push Pull Ack Publish
Gateway Keyspace Issue 1 2 3 4 16 32 500 503 Camp 350 ms 30-second W""".split())
HOST_TERMS = {
    "MR01": ["receiver"],
    "HO01": ["Assignment"], "WN03": ["histories"],
    "WN04": ["scopes", "Subscription", "flow", "lane", "leases"],
    "WH-NS-04": ["activation", "pool", "registrations", "registration", "tasks", "Task",
                 "Tasks", "Worker", "callbacks", "stream", "Step", "Steps", "frame",
                 "dispatch", "attempt", "attempts", "acknowledge", "prefixes",
                 "inspection", "takeover", "backoff", "autonomous"],
    "AT01": ["TLS", "certificate", "certificates", "certificate-free", "client", "CA"],
    "AT02": ["verified client leaf", "leaf", "chain"], "AT03": ["URI"],
    "AT04": ["identity"], "AT05": ["grants"],
    "CT02": ["product settings", "settings"], "CT03": ["lookup"], "CT04": ["optional"],
    "ENV07": ["seeds"], "ENV09": ["Keyspace"], "MT03": ["admission", "admitted"],
    "MT04": ["slot", "pools", "capacity"], "MT08": ["scrape", "metrics"],
    "MT09": ["drain"], "OPS-01": ["probe", "probes", "ping"],
    "WH-HOST-02": ["messaging policy", "coordinator", "broker", "cluster"],
    "WH-HOST-04": ["operator", "receipts", "unary"],
    "WH-HOST-05": ["deadline", "seconds", "timeout", "worker", "cancellation", "Cancellation"],
    "WH10": ["rows", "Scan", "due", "index", "indexes", "scan", "passes", "maintenance passes"],
    "WH11": ["confirmed", "transaction", "earliest", "hint", "hints", "wake", "Wake", "deadlines"],
    "WH12": ["Wait", "wait", "five seconds", "one second", "cutoff", "cutoffs"],
    "WH13": ["maintenance", "scans", "schedule"],
    "WH14": ["reservation", "permits", "refusal", "Refusal", "synchronous", "charged"],
    "WH15": ["settled-prefix", "reusable", "conflict-free", "read-only", "conflict",
             "remote-active", "Gets", "Get", "cache"],
    "WH16": ["Host-selected", "nonnil", "handler", "queue", "sampling", "Sampling"],
    "WH17": ["nonpositive"],
    "WH-HO-02": ["committed", "native", "ACK", "settled", "current", "token", "history", "roster"],
    "WH-HO-03": ["clock", "rollback", "fair", "scheduling", "head", "heads", "rotation"],
    "WH-HO-01": ["budget"],
    "WH-MANY-02": ["Ticks", "opted-in"],
    "WH08": ["RPC-only", "workers", "replica", "replicas"],
    "WH-EVT-01": ["scheduled", "retention"], "WH-EVT-03": ["settlement", "Keyspaces"],
    "WH-HOST-06": ["producer ID", "deduplication", "window", "restart", "join"],
}
HOST_LITERALS = {
    "ReleaseAssignments(ctx)", "Quiesce", "RunWorkers", "Load", "LoadServer", "Drain", "Close", "LookupPublish",
    "github.com/anaregdesign/whistle/server/hosting@v0.17.0", "StorageReady", "ClientCAFile", "Keyspaces",
    "Run", "RegisterWorkers(pool, workers)", "RegisterWorkers(pool, limits.Workers)",
    "pool.Run(ctx)", "RunWorkers(ctx)", "NewClient(callerURI, namespace)",
    "lease", "ttl", "retry", "schedule", "schedule-gc", "dedup-gc", "history-gc", "purge",
    "Metrics()", "Limits.Workers", "max(1, W-1)", "Next", "all",
    "Open", "Handler", "/whistle.v1.WhistleService/", "Metrics", "Ready", "NewClient",
}
HOST_PROSE = set("""
supplies change
always see absent accepted action active address against all allow also apply arrange available back binds
blocked bounded cancel canceled checked cleanup clients collisions combined command complete confer
connections connects considering credentials dedicated delivery diagnostics distinct down duplicate
durable during enabled end even event exact example exit expose fail fails field fields finish if
including inconsistent initialized install invocation joins keep keeps key later leave live loaded
local may messaging migration modes more most must needs new nil occupied only original other out
outbound owned owns partial passes pending permit policy prefix prepare private proof readers receives
rechecks record register releases reopen repeated report require requirements requires resolve
responsible restore retry return returned review roll roots run serve serving shows shut signals
simultaneous stable standalone startup still stops succeed successful supervise survive than three
time under unexpected verification versions which within writers
registered set derived discard unstarted authenticating ownership drains products leaving
control rotates opportunities while waiting consumes outlive so
about applications bounds checking deliver different early establish excluding extend failure future
least maximum missed open per progress recover release requests shorten skip there unauthorized updates written
acting adequate advance already among blocking capacities completion copies counts denoted dependencies
earlier eight equally exactly exclude first hold idle monotonic nonnil obtain obtained obtains observing
operation pass racing registering remote reset responsive retained reuse rotate rule selection send sequential
recheck reserving shares terminating thereafter these try uncertain uncertain-outcome unchanged visited
""".split())


HANDOFF_TERMS = {
    "WN02": ["Keyspace"], "WN04": ["scope", "partition", "lanes", "redrive"],
    "WN05": ["receipt"], "WH01": ["host"], "WH04": ["worker run"],
    "WH05": ["readiness"], "WH08": ["RPC-only"], "WH11": ["hint", "hints"],
    "WH-NS-04": ["Camp", "Step", "pool", "dispatch", "admission", "admitted", "registration", "task",
                 "stream", "Subscribe"],
    "WH-HOST-02": ["Hitch", "protected Group", "Group", "Topic", "principal", "generation", "incarnation"],
    "WH-HOST-06": ["shutdown", "drain", "drains", "cancellation", "timeout", "joins", "join"],
    "WH-HO-01": ["budget", "handoff", "cooperative", "I/O", "concurrency", "escalate", "seconds",
                 "seven", "nine", "idle", "replacement", "replica", "cleanup", "bounded"],
    "WH-HO-02": ["roster", "managed", "batch", "controls", "routing", "revision", "conditional", "stale", "protected", "static", "pinned", "cluster", "ambiguous",
                 "Attempt", "inspect", "settled", "fences", "fencing", "commits", "current",
                 "outstanding", "unconfirmed", "native", "Consumer", "lease", "token", "ACK",
                 "settled prefix", "commit", "committed", "inspection", "Inspect", "expiry", "offset",
                 "history"],
    "WH-HO-03": ["deadline", "delay", "capacity", "interruptible", "Store", "crash", "fair",
                 "scheduling", "head", "overflow", "64-bit", "recheck", "Recheck", "Rotate",
                 "authority", "wake", "backoff", "attempt", "recovery"],
    "WH-HO-04": ["acquisition", "boolean", "best effort", "fallback", "false", "frame", "guarded",
                 "source", "schedule", "reserved", "serial", "UTF-8", "canonical", "decimal", "bytes",
                 "unsigned", "positive", "Positive", "zero", "five-second", "producer", "receiver",
                 "Receivers", "late", "observation", "Tick", "periodic", "publication", "publisher",
                 "Publish", "Push", "Pull", "coalesced", "Coalesce", "signal", "signals", "metadata",
                 "UTC", "slots"],
}
HANDOFF_LITERALS = HOST_LITERALS | {
    "ExpectedAssignmentEpoch", "LeaseActive", "WaitForAssignment", "Unavailable", "tick_on_assignment", "tick_interval",
    "id", "whistle.tick.v1/assignment/7", "data", '{"assignment_epoch":7}',
    "source", "type", "content_type",
}
# Connective prose, examples and verbs that describe the named operations.
HANDOFF_PROSE = set("""
6 7 8 9 enabling ignore reopening substitute acquires advances allowing allows alters
avoid behalf builds change clears defaults delayed delays depends empty enable exactly
examples confirm followed confirms released expired present repeating twice 50 100 changed completes fenced repeat exclusive failures finishes handles healthy hide increments inside issues just
largest literal next normal nothing now number old older operation option optional ordinary
pass places preserving prompting receive refreshed rejected remaining remains rest right short
skipped stays stopped submit take temporary terminate tolerate top triggers unique unset up
values vocabulary yield
""".split())


RECEIVER_TERMS = {
    **HANDOFF_TERMS,
    "HO01": ["Assignment"], "HO02": ["epoch"], "HO04": ["release"],
    "MR01": ["SubscribeMany", "receiver", "Task", "receivers", "Keyspaces"],
    "MR02": ["member", "members"],
    "MR03": ["frame credit", "frame credits", "credit", "byte", "event", "frames"],
    "MR04": ["park", "resume", "bind", "binding", "replay", "ACK", "resumes", "acknowledges",
             "acknowledging", "attempts", "heads", "range", "ranges"],
    "WH-MANY-01": ["position", "assignment", "assigned", "watch", "Membership", "paged", "Physical", "allocation", "budgets", "destinations", "destination", "routes", "plan", "Route", "routing", "Registration",
                   "Subscription", "activation", "hosts", "scopes", "index", "indexes"],
    "WH-MANY-02": ["Event-driven", "backlog", "deadlines", "maintenance", "pin", "queue",
                   "renewal", "rotation", "sample", "sampling", "scan", "scheduled"],
    "WH-MANY-03": ["conflicts", "partitions", "MiB", "deliveries", "body", "function", "goroutine", "physical", "streams",
                   "timer", "slot", "events", "enforcement", "entries"],
    "WH-MANY-04": ["callback", "reconnect", "refreshing", "fenced", "Reinspect"],
}
RECEIVER_PROSE = set("""
admit create demand input pressure 194 multiple update cover resolves these reports visible invalid indefinitely feasibility accepting spare proceed queued bodies 048 100 192 250 256 30 328 576 8192 8193 eight limit reserve validate wait acquire awaiting
behind blocking closes confers confirm confirmed trigger contributes could discovers drop eligible extra fit former
four grow held interrupt list long-lived merge ninth none nonempty nor opens permits persistent
place produces prompt remain remote removed share suspending truncate unrelated using
""".split())


RECEIVER_LITERALS = {"InvalidArgument"}


def check(text, inventory=False, doc=DOC):
    host = doc in (HOST, HANDOFF, RECEIVER)
    receiver = doc == RECEIVER
    handoff = doc == HANDOFF
    prefix, count = ("WH", 17) if host else ("GT", 22)
    ids = [f"{'WH-HOST' if host else 'GO'}-{i:02}" for i in range(1, 7)]
    if host:
        ids += [f"WH-EVT-{i:02}" for i in range(1, 7)]
    pattern = r"^\*\*(WH-(?:HOST|EVT)-\d+)\*\* " if host else r"^## (GO-\d+) "
    if handoff:
        prefix, count = "HO", 5
        ids = [f"WH-HO-{i:02}" for i in range(1, 5)]
        pattern = r"^\*\*(WH-HO-\d+)\*\* "
    if receiver:
        prefix, count = "MR", 4
        ids = [f"WH-MANY-{i:02}" for i in range(1, 5)]
        pattern = r"^\*\*(WH-MANY-\d+)\*\* "
    sections = re.split(pattern, text, flags=re.M)
    if sections[1::2] != ids:
        raise ValueError(f"{doc}: missing, reordered or repeated requirements")
    bodies = dict(zip(sections[1::2], sections[2::2]))
    if host:
        bodies[ids[-1]] = bodies[ids[-1]].split("## Accepted" if handoff or receiver else "## Use", 1)[0]
    terms, keys, labels = {}, set(), {}
    for line in text.splitlines():
        if not line.startswith("| " + prefix):
            continue
        key, term, meaning, refs = (s.strip() for s in line.strip("|").split("|"))
        normal = re.sub(r"[-_\s]+", " ", unicodedata.normalize("NFKC", term).casefold())
        if not term or not meaning or normal in terms or key in keys:
            raise ValueError(f"Empty or duplicate definition {line}")
        keys.add(key)
        terms[normal] = key
        labels[term] = key
        for ref in refs.split(", "):
            if ref not in bodies or not re.search(r"(?<!\w)" + re.escape(term) + r"s?(?!\w)", bodies[ref]):
                raise ValueError(f"Missing use of {term} at {ref}")
    if keys != {f"{prefix}{i:02}" for i in range(1, count + 1)}:
        raise ValueError("Missing or unexpected glossary definition")
    if host:
        mapping = RECEIVER_TERMS if receiver else HANDOFF_TERMS if handoff else HOST_TERMS
        labels.update({term: key for key, words in mapping.items() for term in words})
        if handoff:
            labels["epochs"] = "HO02"
        for row in DOC.read_text().splitlines():
            if row.startswith("| GT"):
                key, term, *_ = (s.strip() for s in row.strip("|").split("|"))
                labels[term] = key
    # Namespace and delivery vocabulary are defined in linked product contracts.
    labels.update({"Namespace": "WN01", "Namespaces": "WN01", "settlement": "WH-NS-03",
                   "pagination": "WH-NS-03"})
    labels["statuses"] = labels["status"]
    labels.update({t + "s": labels[t] for t in ("route", "caller", "trace", "submission", "grant")})
    pattern = re.compile(r"(?<!\w)(?:" + "|".join(
        re.escape(t) for t in sorted(labels, key=len, reverse=True)) + r")(?!\w)")
    unknown = []
    for n, raw in enumerate(text.splitlines(), 1):
        # Targets are fixed references. All code spans must be reviewed.
        def record(m, category):
            if inventory:
                print(f"{doc}:{n}:{m.start()+1}\t{category}\t{m.group()}")
            return " " * len(m.group())

        refs = r"\]\([^)]+\)|#\d+|\b(?:GT\d+|GO-\d+)\b"
        if host:
            refs += r"|\b(?:WH\d+|WH-(?:HOST|EVT)-\d+|AUTH-\d+|OPS-\d+|168f167|23137a0|v0\.(?:[89]|10)\.0)\b"
        if handoff:
            refs += r"|\b(?:HO\d+|WH-HO-\d+)\b"
        if receiver:
            refs += r"|\b(?:MR\d+|WH-MANY-\d+)\b"
        line = re.sub(refs,
                      lambda m: record(m, "reference"), raw)
        for literal in re.findall(r"`([^`]+)`", raw):
            if literal not in (RECEIVER_LITERALS if receiver else HANDOFF_LITERALS if handoff else HOST_LITERALS if host else LITERALS):
                raise ValueError(f"{doc}:{n} unknown literal {literal!r}")
        line = re.sub(r"`[^`]+`", lambda m: record(m, "literal"), line)
        line = pattern.sub(lambda m: record(m, labels[m.group()]), line)
        for m in WORD.finditer(line):
            word = m.group()
            if word in FIXED or host and word in HOST_NAMES:
                record(m, "name")
            elif word.casefold() in PROSE or host and word.casefold() in HOST_PROSE or (handoff or receiver) and word.casefold() in HANDOFF_PROSE or receiver and word.casefold() in RECEIVER_PROSE:
                record(m, "prose")
            else:
                unknown.append(f"{doc}:{n}:{m.start()+1} unclassified {word!r}")
    if unknown:
        raise ValueError("\n".join(unknown))
    return len(terms)


if __name__ == "__main__":
    source = DOC.read_text()
    size = check(source, "--inventory" in sys.argv)
    for mutation in (source + "\nNewConcept", source.replace("| GT02 | Direct", "| GT02 | Remote"),
                     source.replace("supports Remote", "supports remote"), source.replace("`go.mod`", "`Go.Mod`")):
        try:
            check(mutation)
        except ValueError:
            continue
        raise SystemExit("Contract audit accepted invalid input")
    hosting = HOST.read_text()
    added = check(hosting, "--inventory" in sys.argv, HOST)
    for mutation in (hosting + "\nNewConcept", hosting.replace("**WH-EVT-01**", "**WH-EVT-02**"),
                     hosting.replace("WH02 | hosting package", "WH02 | host"),
                     hosting.replace("the worker run.", "the WorkerRun."), hosting.replace("`Drain`", "`drain`")):
        try:
            check(mutation, doc=HOST)
        except ValueError:
            continue
        raise SystemExit("Hosting audit accepted invalid input")
    handoff = HANDOFF.read_text()
    added += check(handoff, "--inventory" in sys.argv, HANDOFF)
    for mutation in (handoff + "\nNewConcept", handoff.replace("HO02 | epoch", "HO02 | Assignment"),
                     handoff.replace("acquisition Tick", "acquisition tick", 1),
                     handoff.replace("`WaitForAssignment`", "`waitForAssignment`")):
        try:
            check(mutation, doc=HANDOFF)
        except ValueError:
            continue
        raise SystemExit("Handoff audit accepted invalid input")
    receiver = RECEIVER.read_text()
    added += check(receiver, "--inventory" in sys.argv, RECEIVER)
    for mutation in (receiver + "\nNewConcept", receiver.replace("**WH-MANY-02**", "**WH-MANY-01**"),
                     receiver.replace("MR01 | receiver", "MR01 | member"),
                     receiver.replace("SubscribeMany", "subscribemany")):
        try:
            check(mutation, doc=RECEIVER)
        except ValueError:
            continue
        raise SystemExit("Receiver audit accepted invalid input")
    print(f"Verified {size + added} glossary entries and 23 requirements.")
