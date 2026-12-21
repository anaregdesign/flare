package integration

import (
	"net/http"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func (f *fixture) metrics() map[string]*dto.MetricFamily {
	f.t.Helper()
	base := address
	if f.embedded {
		base = f.direct.server.URL
	}
	req, err := http.NewRequestWithContext(f.t.Context(), http.MethodGet, base+"/metrics", nil)
	if err != nil {
		f.t.Fatal(err)
	}
	res, err := f.scraper.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		f.t.Fatalf("scrape returned %s", res.Status)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(res.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return families
}

type operationStats struct {
	Calls   uint64
	Seconds float64
}

type serverStats struct {
	Storage         map[string]operationStats
	StorageNonOK    map[string]uint64
	Push            map[string]operationStats
	Mutations       map[string]uint64
	PullWaitSeconds float64
	PullWaits       uint64
}

func (f *fixture) serverDelta(before serverStats) serverStats {
	families := f.metrics()
	// The benchmark drives flint only. Do not mix in the separate preview
	// Namespace's background work or overwrite an identically labelled sample.
	samplesFor := func(name string) []*dto.Metric {
		var samples []*dto.Metric
		for _, m := range families[name].GetMetric() {
			if label(m, "namespace") == "flint" {
				samples = append(samples, m)
			}
		}
		return samples
	}
	result := serverStats{
		Storage: map[string]operationStats{}, Mutations: map[string]uint64{},
		StorageNonOK: map[string]uint64{}, Push: map[string]operationStats{},
	}
	for _, m := range samplesFor("whistle_storage_operations_total") {
		status := label(m, "result")
		if status == "ok" {
			continue
		}
		key := label(m, "source") + "." + label(m, "operation") + "." + status
		f.counterDelta(m, key, before.StorageNonOK, result.StorageNonOK)
	}
	for _, m := range samplesFor("whistle_push_duration_seconds") {
		// The fixture has one Push subscription.
		key := label(m, "result")
		f.histogramDelta(m, key, before.Push, result.Push)
	}
	for _, m := range samplesFor("whistle_storage_mutations_total") {
		f.counterDelta(m, label(m, "source"), before.Mutations, result.Mutations)
	}
	counter := func(name string) float64 {
		samples := samplesFor(name)
		if len(samples) != 1 {
			f.t.Fatalf("missing counter %s", name)
		}
		return samples[0].GetCounter().GetValue()
	}
	result.PullWaitSeconds = counter("whistle_pull_wait_seconds_total") - before.PullWaitSeconds
	result.PullWaits = uint64(counter("whistle_pull_waits_total")) - before.PullWaits
	for _, m := range samplesFor("whistle_storage_operation_duration_seconds") {
		source, op := label(m, "source"), label(m, "operation")
		if source == "" || op == "" {
			f.t.Fatal("missing storage labels")
		}
		f.histogramDelta(m, source+"."+op, before.Storage, result.Storage)
	}
	return result
}

func label(m *dto.Metric, key string) string {
	for _, l := range m.Label {
		if l.GetName() == key {
			return l.GetValue()
		}
	}
	return ""
}

func (f *fixture) counterDelta(m *dto.Metric, key string, before, result map[string]uint64) {
	n := uint64(m.GetCounter().GetValue())
	if key == "" || m.GetCounter() == nil || n < before[key] {
		f.t.Fatalf("invalid counter %s", key)
	}
	if n > before[key] {
		result[key] = n - before[key]
	}
}

func (f *fixture) histogramDelta(m *dto.Metric, key string, before, result map[string]operationStats) {
	h := m.GetHistogram()
	if key == "" || h == nil || h.GetSampleCount() < before[key].Calls {
		f.t.Fatalf("invalid histogram %s", key)
	}
	if count := h.GetSampleCount() - before[key].Calls; count > 0 {
		result[key] = operationStats{count, h.GetSampleSum() - before[key].Seconds}
	}
}
