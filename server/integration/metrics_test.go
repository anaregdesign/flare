package integration

import (
	"net/http"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func (f *fixture) metrics() map[string]*dto.MetricFamily {
	f.t.Helper()
	req, err := http.NewRequestWithContext(f.t.Context(), http.MethodGet, address+"/metrics", nil)
	if err != nil {
		f.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+f.metricsToken)
	res, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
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

type storageStats struct {
	Calls   uint64
	Seconds float64
}

type serverStats struct {
	Storage         map[string]storageStats
	Mutations       map[string]uint64
	PullWaitSeconds float64
	PullWaits       uint64
}

func (f *fixture) serverDelta(before serverStats) serverStats {
	families := f.metrics()
	result := serverStats{Storage: map[string]storageStats{}, Mutations: map[string]uint64{}}
	for _, m := range families["whistle_storage_mutations_total"].GetMetric() {
		for _, l := range m.Label {
			if l.GetName() == "source" {
				if n := uint64(m.GetCounter().GetValue()) - before.Mutations[l.GetValue()]; n > 0 {
					result.Mutations[l.GetValue()] = n
				}
			}
		}
	}
	counter := func(name string) float64 {
		samples := families[name].GetMetric()
		if len(samples) != 1 {
			f.t.Fatalf("missing counter %s", name)
		}
		return samples[0].GetCounter().GetValue()
	}
	result.PullWaitSeconds = counter("whistle_pull_wait_seconds_total") - before.PullWaitSeconds
	result.PullWaits = uint64(counter("whistle_pull_waits_total")) - before.PullWaits
	for _, m := range families["whistle_storage_operation_duration_seconds"].GetMetric() {
		var source, op string
		for _, label := range m.Label {
			switch label.GetName() {
			case "source":
				source = label.GetValue()
			case "operation":
				op = label.GetValue()
			}
		}
		key := source + "." + op
		h := m.GetHistogram()
		if source == "" || op == "" || h == nil || h.GetSampleCount() < before.Storage[key].Calls {
			f.t.Fatal("invalid storage histogram")
		}
		if count := h.GetSampleCount() - before.Storage[key].Calls; count > 0 {
			result.Storage[key] = storageStats{count, h.GetSampleSum() - before.Storage[key].Seconds}
		}
	}
	return result
}
