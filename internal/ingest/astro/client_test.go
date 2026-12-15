package astro_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redhat-data-and-ai/inorbit/internal/domain"
	"github.com/redhat-data-and-ai/inorbit/internal/engine"
	"github.com/redhat-data-and-ai/inorbit/internal/ingest/astro"
	"github.com/redhat-data-and-ai/inorbit/internal/store"
)

func TestMatchPrefersLongerProductName(t *testing.T) {
	products := []domain.DataProduct{
		{ID: "orders", Name: "orders"},
		{ID: "ordersmaster", Name: "ordersmaster"},
	}
	got, ok := astro.Match("ordersmaster_daily", nil, products, nil)
	if !ok || got.ID != "ordersmaster" {
		t.Fatalf("got %+v ok=%v", got, ok)
	}
}

func TestMatchUsesTag(t *testing.T) {
	products := []domain.DataProduct{{ID: "catalog", Name: "catalog"}}
	got, ok := astro.Match("warehouse_refresh", []string{"catalog", "is_primary_dag"}, products, nil)
	if !ok || got.ID != "catalog" {
		t.Fatalf("got %+v ok=%v", got, ok)
	}
}

func TestFetchForProductsFromMockAirflow(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/dags", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_entries": 6,
			"dags": []map[string]any{
				{
					"dag_id": "catalog_hourly", "is_paused": false,
					"tags": []map[string]any{
						{"name": "catalog"},
						{"name": "is_primary_dag"},
						{"name": "sla:interval_mins:60"},
						{"name": "sla:threshold_mins:30"},
					},
					"next_dagrun": time.Now().UTC().Add(20 * time.Minute).Format(time.RFC3339),
				},
				{
					"dag_id": "ordersmaster_daily", "is_paused": false,
					"tags": []map[string]any{
						{"name": "ordersmaster"},
						{"name": "is_primary_dag"},
						{"name": "sla:interval_mins:1440"},
					},
					"next_dagrun": time.Now().UTC().Add(12 * time.Hour).Format(time.RFC3339),
				},
				{
					"dag_id": "catalog_never_ran", "is_paused": false,
					"tags": []map[string]any{{"name": "catalog"}},
				},
				{
					"dag_id": "legacy_load", "is_paused": true, "is_stale": true,
					"tags": []string{"catalog", "is_custom_dag"},
				},
				{
					"dag_id": "untagged_custom", "is_paused": true, "tags": nil,
				},
				{"dag_id": "unrelated_other", "is_paused": true, "tags": []map[string]any{}},
			},
		})
	})
	mux.HandleFunc("/dags/catalog_hourly/dagRuns", func(w http.ResponseWriter, r *http.Request) {
		end := time.Now().UTC().Add(-10 * time.Minute)
		start := end.Add(-8 * time.Minute)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"dag_runs": []map[string]any{{
				"dag_run_id": "manual__catalog", "state": "success",
				"start_date": start.Format(time.RFC3339),
				"end_date":   end.Format(time.RFC3339),
			}},
		})
	})
	mux.HandleFunc("/dags/untagged_custom", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"dag_id": "untagged_custom", "is_paused": true,
			"tags": []map[string]any{{"name": "catalog"}, {"name": "is_custom_dag"}},
		})
	})
	mux.HandleFunc("/dags/untagged_custom/dagRuns", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"dag_runs": []map[string]any{}})
	})
	mux.HandleFunc("/dags/catalog_never_ran/dagRuns", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"dag_runs": []map[string]any{}})
	})
	mux.HandleFunc("/dags/legacy_load/dagRuns", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"dag_runs": []map[string]any{}})
	})
	mux.HandleFunc("/dags/ordersmaster_daily/dagRuns", func(w http.ResponseWriter, r *http.Request) {
		end := time.Now().UTC().Add(-2 * time.Hour)
		start := end.Add(-25 * time.Minute)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"dag_runs": []map[string]any{{
				"dag_run_id": "scheduled__orders", "state": "success",
				"start_date": start.Format(time.RFC3339),
				"end_date":   end.Format(time.RFC3339),
			}},
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	client := &astro.Client{
		HTTP: srv.Client(),
		Deployments: []astro.Deployment{{
			Name: "prod", ID: "prod", AirflowAPIURL: srv.URL,
		}},
	}
	products := []domain.DataProduct{
		{ID: "catalog", Name: "catalog"},
		{ID: "ordersmaster", Name: "ordersmaster"},
	}
	dags, err := client.FetchForProducts(context.Background(), products, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(dags) != 3 {
		t.Fatalf("want 3 matched DAGs, got %d", len(dags))
	}

	st := store.New()
	for _, p := range products {
		st.UpsertProduct(p)
	}
	eng := engine.New(st)
	astro.Apply(st, dags)
	eng.Recompute(time.Now().UTC())

	snap, ok := st.Snapshot("catalog")
	if !ok {
		t.Fatal("missing catalog snapshot")
	}
	if len(snap.Pipeline) != 2 {
		t.Fatalf("catalog pipeline want 2 DAGs, got %+v", snap.Pipeline)
	}
	var hourlyOK bool
	var customPaused int
	for _, d := range snap.Pipeline {
		if d.DAGID == "catalog_hourly" && d.Status == "SUCCESS" && d.IsPrimary {
			hourlyOK = true
		}
		if d.DAGID == "untagged_custom" && d.IsPaused && d.IsCustom {
			customPaused++
		}
	}
	if !hourlyOK || customPaused != 1 {
		t.Fatalf("catalog pipeline: %+v", snap.Pipeline)
	}
	wantURL := srv.URL + "/prod/dags/catalog_hourly"
	foundURL := false
	for _, d := range snap.Pipeline {
		if d.DAGID == "catalog_hourly" {
			if d.AstroURL != wantURL {
				t.Fatalf("astro_url %q want %q", d.AstroURL, wantURL)
			}
			foundURL = true
		}
	}
	if !foundURL {
		t.Fatal("missing catalog_hourly astro_url")
	}
	for _, d := range snap.Pipeline {
		if d.DAGID == "catalog_hourly" {
			if d.TriggerType != "MANUAL" || d.FrequencyDisplay != "Every 1 hour" {
				t.Fatalf("hourly display %+v", d.DAG)
			}
			if d.Reliability7d == nil || *d.Reliability7d != 100 {
				t.Fatalf("hourly reliability %+v", d.DAG)
			}
		}
	}
	if !strings.EqualFold(string(snap.Freshness.FreshnessStatus), "GREEN") && snap.Freshness.FreshnessStatus != domain.FreshnessYellow {
		if snap.Freshness.FreshnessStatus != domain.FreshnessGreen {
			t.Fatalf("catalog freshness %s", snap.Freshness.FreshnessStatus)
		}
	}

	snap, ok = st.Snapshot("ordersmaster")
	if !ok || len(snap.Pipeline) != 1 {
		t.Fatalf("ordersmaster snapshot ok=%v pipe=%d", ok, len(snap.Pipeline))
	}
}

func TestFetchForProductsParallelDeployments(t *testing.T) {
	var inFlight, maxFlight atomic.Int32
	handler := func(w http.ResponseWriter, _ *http.Request) {
		n := inFlight.Add(1)
		for {
			old := maxFlight.Load()
			if n <= old || maxFlight.CompareAndSwap(old, n) {
				break
			}
		}
		time.Sleep(80 * time.Millisecond)
		inFlight.Add(-1)
		_ = json.NewEncoder(w).Encode(map[string]any{"total_entries": 0, "dags": []any{}})
	}
	a := httptest.NewServer(http.HandlerFunc(handler))
	b := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(a.Close)
	t.Cleanup(b.Close)

	client := &astro.Client{
		HTTP: http.DefaultClient,
		Deployments: []astro.Deployment{
			{Name: "prod", ID: "prod", AirflowAPIURL: a.URL},
			{Name: "stage", ID: "stage", AirflowAPIURL: b.URL},
		},
	}
	start := time.Now()
	if _, err := client.FetchForProducts(context.Background(), []domain.DataProduct{{ID: "catalog", Name: "catalog"}}, nil); err != nil {
		t.Fatal(err)
	}
	if maxFlight.Load() < 2 {
		t.Fatalf("expected overlapping deployment fetches, max in-flight %d", maxFlight.Load())
	}
	if time.Since(start) > 400*time.Millisecond {
		t.Fatalf("parallel fetch still looked serial: %s", time.Since(start))
	}
}

func TestFetchForProductsDagRunTimeout(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/dags", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_entries": 1,
			"dags": []map[string]any{{
				"dag_id": "catalog_hourly", "is_paused": false,
				"tags":        []map[string]any{{"name": "catalog"}, {"name": "is_primary_dag"}},
				"next_dagrun": time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
			}},
		})
	})
	mux.HandleFunc("/dags/catalog_hourly/dagRuns", func(http.ResponseWriter, *http.Request) {
		time.Sleep(2 * time.Second)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	client := &astro.Client{
		HTTP:          srv.Client(),
		DAGRunTimeout: 80 * time.Millisecond,
		Deployments:   []astro.Deployment{{Name: "prod", ID: "prod", AirflowAPIURL: srv.URL}},
	}
	start := time.Now()
	dags, err := client.FetchForProducts(context.Background(), []domain.DataProduct{{ID: "catalog", Name: "catalog"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("hung dagRuns should time out quickly, took %s", time.Since(start))
	}
	if len(dags) != 1 || dags[0].DAGID != "catalog_hourly" {
		t.Fatalf("want catalog_hourly kept after run timeout, got %+v", dags)
	}
}
