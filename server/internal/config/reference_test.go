package config

import (
	"flag"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
)

var writeReference = flag.Bool("write-config-reference", false, "regenerate the environment reference")
var checkReference = flag.Bool("check-config-reference", false, "check the reference and deployment settings in a repository checkout")

func cell(value string) string {
	if value == "" {
		return "—"
	}
	return "`" + strings.ReplaceAll(value, "|", "\\|") + "`"
}

func TestConfigurationReference(t *testing.T) {
	byName := map[string]description{}
	var table strings.Builder
	fmt.Fprintln(&table, "\n<!-- Generated from server/internal/config/schema.go. Run go generate ./server/internal/config. -->")
	fmt.Fprintln(&table, "\n| Variable | Meaning | Scope | Requirement | Format | Default | Example | Sensitive |")
	fmt.Fprintln(&table, "| --- | --- | --- | --- | --- | --- | --- | --- |")
	for _, d := range catalog {
		_, duplicate := byName[d.name]
		if duplicate || !strings.HasPrefix(d.name, productPrefix) || d.format == "" || d.scope == "" || d.meaning == "" || d.rule == "" {
			t.Fatalf("duplicate or incomplete declaration %q", d.name)
		}
		if d.fallback != "" && (d.sensitive || d.rule != optional) {
			t.Fatalf("unexpected default for %s", d.name)
		}
		if d.sensitive && d.example != "" && !strings.HasSuffix(d.name, "_FILE") {
			d.example = "" // Never copy inline credentials into the reference.
		}
		byName[d.name] = d
		fmt.Fprintf(&table, "| %s | %s | %s | %s | %s | %s | %s | %t |\n", cell(d.name), d.meaning, d.scope, d.rule, d.format, cell(d.fallback), cell(d.example), d.sensitive)
	}
	for _, suffix := range []string{"HITCH_MODE", "HITCH_SEEDS", "HITCH_ENDPOINT", "HITCH_CERT_FILE", "HITCH_KEY_FILE", "HITCH_CA_FILE", "LISTEN_ADDR", "TLS_CERT_FILE", "TLS_KEY_FILE"} {
		if _, ok := byName[productPrefix+suffix]; !ok {
			t.Errorf("missing %s", suffix)
		}
	}
	if !*writeReference && !*checkReference {
		return
	} // A standalone module has no repository docs.
	const path = "../../../docs/configuration.md"
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const start = "<!-- schema:start -->"
	const end = "<!-- schema:end -->"
	before, rest, ok := strings.Cut(string(raw), start)
	_, after, closed := strings.Cut(rest, end)
	if !ok || !closed || strings.Count(string(raw), start) != 1 || strings.Count(string(raw), end) != 1 {
		t.Fatal("missing or duplicate reference markers")
	}
	want := before + start + "\n" + table.String() + "\n" + end + after
	if *writeReference {
		if err := os.WriteFile(path, []byte(want), 0644); err != nil {
			t.Fatal(err)
		}
	} else if string(raw) != want {
		t.Fatal("stale reference: go generate ./server/internal/config")
	}
	docker, err := os.ReadFile("../../../Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`(?m)(?:^|\s)(` + productPrefix + `[A-Z0-9_]+)=([^\s]+)`)
	for _, m := range re.FindAllStringSubmatch(string(docker), -1) {
		if d, ok := byName[m[1]]; !ok || d.fallback != m[2] {
			t.Errorf("Dockerfile overrides schema for %s", m[1])
		}
	}
	compose, err := os.ReadFile("../../../deploy/compose/compose.yaml")
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	keys := regexp.MustCompile(`(?m)^\s*(` + productPrefix + `[A-Z0-9_]+):`)
	for _, m := range keys.FindAllStringSubmatch(string(compose), -1) {
		if m[1] == "WHISTLE_INTEGRATION" {
			continue
		} // switch for the fixture binary only
		if _, ok := byName[m[1]]; !ok {
			t.Errorf("unknown Compose setting %s", m[1])
		}
	}
}
