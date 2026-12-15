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
	"github.com/redhat-data-and-ai/inorbit/internal/ingest/astro"
)

func TestRefreshDueMartRunReplacesStaleSuccess(t *testing.T) {
	var hits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/dep1/dags/dbt_example_daily/dagRuns", func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"dag_runs": []map[string]any{{
				"dag_run_id": "scheduled__2026-10-09T10:00:00+00:00",
				"state":      "running",
				"start_date": "2026-10-09T10:00:01Z",
			}},
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	now := time.Date(2026, 10, 9, 10, 14, 0, 0, time.UTC)
	done := now.Add(-106 * time.Minute)
	next := time.Date(2026, 10, 9, 10, 0, 0, 0, time.UTC)
	interval := 120.0
	mart := domain.DAG{
		DataProductID:  "example",
		DAGID:          "dbt_example_daily",
		DeploymentName: "other",
		Status:         "SUCCESS",
		RunID:          "scheduled__2026-10-09T08:00:00+00:00",
		StartedAt:      ptrTime(done.Add(-26 * time.Minute)),
		CompletedAt:    &done,
		LastSuccessAt:  &done,
		NextExpectedAt: &next,
		IntervalMins:   &interval,
		AstroURL:       srv.URL + "/dep1/dags/dbt_example_daily/runs/scheduled__old",
		PipelineType:   domain.PipelineTypeDAG,
	}
	client := &astro.Client{HTTP: srv.Client(), Token: "test"}
	got := client.RefreshDueMartRuns(context.Background(), []domain.DAG{mart}, nil, now)
	if hits.Load() == 0 {
		t.Fatal("expected an airflow refresh")
	}
	if got[0].Status != "RUNNING" {
		t.Fatalf("status %s", got[0].Status)
	}
	if got[0].CompletedAt != nil {
		t.Fatal("running run should not keep the previous end time")
	}
	if got[0].RunID != "scheduled__2026-10-09T10:00:00+00:00" {
		t.Fatalf("run %s", got[0].RunID)
	}
	if got[0].NextExpectedAt == nil || !got[0].NextExpectedAt.After(now) {
		t.Fatalf("next %+v", got[0].NextExpectedAt)
	}
	if strings.Contains(got[0].AstroURL, "/runs/") {
		t.Fatalf("link should be the dag page, got %s", got[0].AstroURL)
	}
}

func TestRefreshSkipsRunThatIsNotDue(t *testing.T) {
	var hits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	now := time.Date(2026, 10, 9, 10, 14, 0, 0, time.UTC)
	next := now.Add(time.Hour)
	mart := domain.DAG{
		DAGID:          "dbt_example_daily",
		Status:         "SUCCESS",
		NextExpectedAt: &next,
		AstroURL:       srv.URL + "/dep1/dags/dbt_example_daily",
	}
	client := &astro.Client{HTTP: srv.Client(), Token: "test"}
	got := client.RefreshDueMartRuns(context.Background(), []domain.DAG{mart}, nil, now)
	if hits.Load() != 0 {
		t.Fatalf("hits %d", hits.Load())
	}
	if got[0].Status != "SUCCESS" {
		t.Fatalf("status %s", got[0].Status)
	}
}

func TestRefreshSkipsDeploymentAlreadyPolled(t *testing.T) {
	var hits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	now := time.Date(2026, 10, 9, 10, 14, 0, 0, time.UTC)
	next := now.Add(-time.Minute)
	dag := domain.DAG{
		DataProductID:  "example",
		DAGID:          "dbt_example_daily",
		Status:         "SUCCESS",
		NextExpectedAt: &next,
		AstroURL:       srv.URL + "/dep1/dags/dbt_example_daily",
	}
	client := &astro.Client{HTTP: srv.Client(), Token: "test"}
	got := client.RefreshDueMartRuns(context.Background(), []domain.DAG{dag}, []domain.DAG{dag}, now)
	if hits.Load() != 0 {
		t.Fatalf("hits %d", hits.Load())
	}
	if got[0].Status != "SUCCESS" {
		t.Fatalf("status %s", got[0].Status)
	}
}

func ptrTime(t time.Time) *time.Time { return &t }
