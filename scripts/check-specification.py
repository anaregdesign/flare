"""Check common navigation, requirement ownership and evidence in this checkout."""
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
README = "README.md"
SPEC = "docs/specification.md"
AUTH = "docs/authentication.md"
VERIFY = "docs/verification.md"
SECTIONS = {
    README: ["Overview", "Quick start", "SDKs", "Configuration", "Authentication",
             "Operations", "Specification", "Provisioning", "Product guide"],
    SPEC: ["Scope", "Common glossary", "Requirements", "Accepted and rejected examples",
           "Verification", "Provisioning", "Product contract"],
    AUTH: ["Scope", "Glossary", "Requirements", "Accepted and rejected examples",
           "Verification", "Provisioning"],
    VERIFY: ["Scope", "Requirements and evidence", "Verification commands",
             "Verification boundary", "Product evidence"],
}
# The reference must lead to the file defining each requirement in the range.
CONTRACTS = {
    "WH-CONT": (4, "docs/push-continue.md", r"^\*\*{}\*\* "),
    "WH-CAP": (3, "docs/scaling.md", r"^\*\*{}\*\* "),
    "WH-RUN": (3, "docs/scaling.md", r"^\*\*{}\*\* "),
    "WH-MANY": (4, "docs/receiver.md", r"^\*\*{}\*\* "),
    "WH-HO": (4, "docs/handoff.md", r"^\*\*{}\*\* "),
    "WH-NS": (5, "docs/namespace.md", r"^\*\*{}\*\* "),
    "WH-EVT": (3, "docs/hosting.md", r"^\*\*{}\*\* "),
    "WH-HOST": (6, "docs/hosting.md", r"^\*\*{}\*\* "),
    "GO": (6, "sdks/go/contract.md", r"^## {} "),
    "CFG": (7, "docs/environment.md", r"^\| {} \|"),
    "AUTH": (3, AUTH, r"^\*\*{}\*\* "),
    "MET": (4, "docs/prometheus.md", r"^\*\*{}\*\* "),
    "OPS": (2, "docs/prometheus.md", r"^\*\*{}\*\* "),
    "DOC": (3, VERIFY, r"^\| {} \|"),
}


def check(files):
    for path, expected in SECTIONS.items():
        text = files[path]
        headings = re.findall(r"^## (.+)$", text, re.M)
        if headings[:len(expected)] != expected:
            raise ValueError(f"{path}: expected {expected} in order")
        # The product guide may contain additional domain requirements.
        common = text.split("## " + expected[-1] + "\n", 1)[0] if path != AUTH else text
        if re.search(r"^## [^\n]+\n\s*(?=^## |\Z)", common, re.M):
            raise ValueError(f"{path}: empty section")
        for link in re.findall(r"\]\(([^)#]+)(?:#[^)]*)?\)", common):
            if "://" not in link and not (ROOT / path).parent.joinpath(link).exists():
                raise ValueError(f"{path}: missing {link}")
    for path in set(files) - {README} | {"docs/configuration.md"}:
        if f"]({path})" not in files[README]:
            raise ValueError(f"Missing README link to {path}")
    for prefix, (count, path, pattern) in CONTRACTS.items():
        relative = path.removeprefix("docs/") if path.startswith("docs/") else "../" + path
        if prefix == "OPS":
            relative += "#health-probes"
            if "## Health probes" not in files[path].splitlines():
                raise ValueError("Missing health probe section")
        label = f"| {prefix}-01 to {prefix}-{count:02} | "
        rows = [line for line in files[SPEC].splitlines() if line.startswith(label)]
        if len(rows) != 1 or not re.search(r"\]\(" + re.escape(relative) + r"\)", rows[0]):
            raise ValueError(f"{SPEC}: invalid reference for {prefix}")
        for n in range(1, count + 1):
            key = f"{prefix}-{n:02}"
            if len(re.findall(pattern.format(key), files[path], re.M)) != 1:
                raise ValueError(f"{path}: expected one definition of {key}")
    for word in ("Proven", "Tested", "Assumed", "Unverified"):
        if f"**{word}**" not in files[VERIFY].split("## Product evidence", 1)[0]:
            raise ValueError(f"{VERIFY}: missing {word}")


if __name__ == "__main__":
    paths = set(SECTIONS) | {path for _, path, _ in CONTRACTS.values()}
    files = {path: (ROOT / path).read_text() for path in paths}
    check(files)
    for path, old, new in [("docs/push-continue.md", "**WH-CONT-01**", "**WH-CONT-02**"),
                           ("docs/receiver.md", "**WH-MANY-01**", "**WH-MANY-02**"),
                           ("docs/handoff.md", "**WH-HO-02**", "**WH-HO-01**"),
                           ("docs/hosting.md", "**WH-HOST-02**", "**WH-HOST-01**"),
                           ("docs/hosting.md", "**WH-EVT-02**", "**WH-EVT-01**"),
                           (SPEC, "## Provisioning", "## Scope"),
                           (SPEC, "](authentication.md)", "](environment.md)"),
                           (SPEC, "#health-probes", "#unknown"),
                           (AUTH, "**AUTH-01**", "**AUTH-02**"),
                           (VERIFY, "**Assumed**", "**Proven**"),
                           (README, "## SDKs", "## SDK")]:
        changed = files[path].replace(old, new, 1)
        try:
            check(files | {path: changed})
        except ValueError:
            continue
        raise SystemExit(f"Accepted invalid {path} after replacing {old}")
    print("Checked README, service contract, 51 requirements and eleven negative cases")
