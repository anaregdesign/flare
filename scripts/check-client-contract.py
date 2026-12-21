"""Audit the shared contract, including examples and the glossary itself."""
import re
import sys
import unicodedata
from pathlib import Path

DOC = Path(__file__).resolve().parents[1] / "sdks/go/contract.md"
HOST = DOC.parents[2] / "docs/hosting.md"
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
Gateway Keyspace Issue 1 2 3 4 16 32 503 Camp 350 ms 30-second""".split())
HOST_TERMS = {
    "WN03": ["histories"], "WN04": ["scopes"],
    "WH-NS-04": ["activation", "pool", "registrations", "registration", "tasks", "Worker",
                 "callbacks", "stream", "assignment", "Step", "Steps", "frame", "dispatch", "attempts",
                 "acknowledge", "prefixes", "inspection", "takeover", "backoff"],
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
    "WH11": ["confirmed", "transaction", "earliest", "hint", "hints", "wake", "deadlines"],
    "WH12": ["Wait", "wait", "five seconds", "one second"],
    "WH08": ["RPC-only", "workers", "replica", "replicas"],
    "WH-EVT-01": ["scheduled", "retention"], "WH-EVT-03": ["settlement", "Keyspaces"],
    "WH-HOST-06": ["producer ID", "deduplication", "window", "restart"],
}
HOST_LITERALS = {
    "RunWorkers", "Load", "LoadServer", "Drain", "Close", "LookupPublish",
    "github.com/anaregdesign/whistle/server/hosting@v0.11.0", "StorageReady", "ClientCAFile", "Keyspaces",
    "Run", "RegisterWorkers(pool)", "pool.Run(ctx)", "RunWorkers(ctx)", "NewClient(callerURI, namespace)",
    "Open", "Handler", "/whistle.v1.WhistleService/", "Metrics", "Ready", "NewClient",
}
HOST_PROSE = set("""
absent accepted action active address against all allow also apply arrange available back binds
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
""".split())


def check(text, inventory=False, doc=DOC):
    host = doc == HOST
    prefix, count = ("WH", 12) if host else ("GT", 22)
    ids = [f"{'WH-HOST' if host else 'GO'}-{i:02}" for i in range(1, 7)]
    if host:
        ids += [f"WH-EVT-{i:02}" for i in range(1, 4)]
    pattern = r"^\*\*(WH-(?:HOST|EVT)-\d+)\*\* " if host else r"^## (GO-\d+) "
    sections = re.split(pattern, text, flags=re.M)
    if sections[1::2] != ids:
        raise ValueError(f"{doc}: missing, reordered or repeated requirements")
    bodies = dict(zip(sections[1::2], sections[2::2]))
    if host:
        bodies[ids[-1]] = bodies[ids[-1]].split("## Use", 1)[0]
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
        labels.update({term: key for key, words in HOST_TERMS.items() for term in words})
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
        line = re.sub(refs,
                      lambda m: record(m, "reference"), raw)
        for literal in re.findall(r"`([^`]+)`", raw):
            if literal not in (HOST_LITERALS if host else LITERALS):
                raise ValueError(f"{doc}:{n} unknown literal {literal!r}")
        line = re.sub(r"`[^`]+`", lambda m: record(m, "literal"), line)
        line = pattern.sub(lambda m: record(m, labels[m.group()]), line)
        for m in WORD.finditer(line):
            word = m.group()
            if word in FIXED or host and word in HOST_NAMES:
                record(m, "name")
            elif word.casefold() in PROSE or host and word.casefold() in HOST_PROSE:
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
    print(f"Verified {size + added} glossary entries and 15 requirements.")
