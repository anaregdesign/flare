package connectapi

import (
	"bytes"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// Compare the public text format with the independent Lean vocabulary.
// job and instance are attached at scrape time by Prometheus.
func assertMetricContract(t *testing.T, body []byte) {
	t.Helper()
	const prefix = "whistle_"
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name := range families {
		if !strings.HasPrefix(name, prefix) && !strings.HasPrefix(name, "go_") && !strings.HasPrefix(name, "process_") {
			t.Errorf("unexpected metric namespace %q", name)
		}
	}
	rows, err := os.ReadFile("testdata/prometheus.tsv")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSuffix(string(rows), "\n"), "\n") {
		cols := strings.Split(line, "\t")
		if len(cols) != 3 || seen[cols[0]] {
			t.Fatalf("invalid contract row %q", line)
		}
		seen[cols[0]] = true
		name := prefix + cols[0]
		family := families[name]
		if family == nil || len(family.Metric) == 0 {
			t.Errorf("missing %s", name)
			continue
		}
		if got := family.GetType().String(); got != cols[1] {
			t.Errorf("%s type %s, want %s", name, got, cols[1])
		}
		for _, sample := range family.Metric {
			labels := make([]string, 0, len(sample.Label))
			for _, label := range sample.Label {
				if label.GetValue() == "" {
					t.Errorf("%s empty label %s", name, label.GetName())
				}
				labels = append(labels, label.GetName())
			}
			slices.Sort(labels)
			if strings.Join(labels, ",") != cols[2] {
				t.Errorf("%s labels %v, want %s", name, labels, cols[2])
			}
			if cols[1] == "HISTOGRAM" {
				var bounds []float64
				for _, bucket := range sample.GetHistogram().Bucket {
					if b := bucket.GetUpperBound(); !math.IsInf(b, 1) {
						bounds = append(bounds, b)
					}
				}
				want := []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 15, 20, 25, 30, 60, 120}
				if !slices.Equal(bounds, want) {
					t.Errorf("%s bucket boundaries %v, want %v", name, bounds, want)
				}
			}
		}
	}
	if len(seen) != 6 {
		t.Fatalf("expected six shared families, got %d", len(seen))
	}
}
