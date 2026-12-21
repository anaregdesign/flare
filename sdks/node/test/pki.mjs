import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

// Issue a fresh private CA and two leaves for local tests. Only the trust
// bundle and end-entity credentials survive in memory.
function credentials() {
  const dir = mkdtempSync(join(tmpdir(), "whistle-sdk-"));
  const read = name => readFileSync(join(dir, name));
  const openssl = (...args) => execFileSync("openssl", args, { cwd: dir, stdio: "pipe" });
  const key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"];
  try {
    openssl("req", "-x509", ...key, "-days", "1", "-subj", "/CN=Whistle-Test-CA",
      "-addext", "basicConstraints=critical,CA:TRUE", "-keyout", "ca.key", "-out", "ca.pem");
    function leaf(role, san) {
      openssl("req", "-new", ...key, "-subj", "/CN=" + role, "-keyout", role + ".key", "-out", "req");
      writeFileSync(join(dir, "ext"), `subjectAltName=${san}\nextendedKeyUsage=${role}Auth\n`);
      openssl("x509", "-req", "-in", "req", "-days", "1", "-extfile", "ext",
        "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-out", role + ".pem");
      return { ca: read("ca.pem"), cert: read(role + ".pem"), key: read(role + ".key") };
    }
    return { server: leaf("server", "IP:127.0.0.1"), client: leaf("client", "URI:spiffe://whistle.test/worker") };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

export const pki = credentials();
