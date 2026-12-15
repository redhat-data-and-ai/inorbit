package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/redhat-data-and-ai/inorbit/internal/alert"
	"github.com/redhat-data-and-ai/inorbit/internal/api"
	"github.com/redhat-data-and-ai/inorbit/internal/demo"
	"github.com/redhat-data-and-ai/inorbit/internal/domain"
	"github.com/redhat-data-and-ai/inorbit/internal/engine"
	"github.com/redhat-data-and-ai/inorbit/internal/ingest/quality"
	"github.com/redhat-data-and-ai/inorbit/internal/store"
)

func setup(t *testing.T) (http.Handler, []domain.DataProduct, []domain.DAG) {
	t.Helper()
	st := store.New()
	eng := engine.New(st)
	now := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)
	products, dags, checks, lineageRows, conns, err := demo.Load(now)
	if err != nil {
		t.Fatal(err)
	}
	byD := map[string][]domain.DAG{}
	for _, d := range dags {
		byD[d.DataProductID] = append(byD[d.DataProductID], d)
	}
	byC := map[string][]domain.Check{}
	for _, c := range checks {
		byC[c.DataProductID] = append(byC[c.DataProductID], c)
	}
	byL := map[string]domain.Lineage{}
	for _, lin := range lineageRows {
		byL[lin.DataProductID] = lin
	}
	byConn := map[string][]domain.Connector{}
	for _, c := range conns {
		byConn[c.DataProductID] = append(byConn[c.DataProductID], c)
	}
	for _, p := range products {
		st.UpsertProduct(p)
		st.SetDAGs(p.ID, byD[p.ID])
		st.SetChecks(p.ID, byC[p.ID])
		st.SetQualitySources(p.ID, quality.ConfigSources(p))
		st.SetLineage(p.ID, byL[p.ID])
		st.SetConnectors(p.ID, byConn[p.ID])
	}
	eng.Recompute(now)
	return (&api.Server{Store: st, Alerts: alert.New(st, nil)}).Handler(), products, dags
}

func TestSnapshotsAndDemoFreshness(t *testing.T) {
	h, products, dags := setup(t)
	if len(products) != 2 {
		t.Fatalf("want 2 DPs from demo catalog, got %d", len(products))
	}
	atRisk, healthy := products[0], products[1]

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/snapshots", nil))
	if rec.Code != 200 {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
	var snaps []domain.Snapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snaps); err != nil {
		t.Fatal(err)
	}
	if len(snaps) != 2 {
		t.Fatalf("want 2 DPs, got %d", len(snaps))
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/data-products/"+atRisk.ID+"/freshness", nil))
	var fr domain.FreshnessSLA
	_ = json.Unmarshal(rec.Body.Bytes(), &fr)
	if fr.FreshnessStatus != domain.FreshnessRed {
		t.Fatalf("%s should be RED in demo catalog, got %s", atRisk.ID, fr.FreshnessStatus)
	}

	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/subscriptions", strings.NewReader(
		`{"data_product_id":"`+atRisk.ID+`","audience":"developer","slack_channel":"`+atRisk.SlackChannel+`"}`,
	))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("subscribe %d %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/data-products/"+atRisk.ID+"/health-trend", nil))
	if rec.Code != 200 {
		t.Fatalf("health-trend %d %s", rec.Code, rec.Body.String())
	}
	var pts []domain.HealthPoint
	if err := json.Unmarshal(rec.Body.Bytes(), &pts); err != nil {
		t.Fatal(err)
	}
	if len(pts) < 1 {
		t.Fatal("expected at least one health trend sample")
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/meta", nil))
	if rec.Code != 200 {
		t.Fatalf("meta %d %s", rec.Code, rec.Body.String())
	}
	var meta domain.PollMeta
	if err := json.Unmarshal(rec.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Scale.TargetDataProducts != domain.ScaleTargetDataProducts || meta.Scale.EstimatedRSSBytesAtTarget <= 0 {
		t.Fatalf("scale %+v", meta.Scale)
	}

	var atRiskDAG, healthyDAG domain.DAG
	for _, d := range dags {
		if d.DataProductID == atRisk.ID && d.IsPrimary {
			atRiskDAG = d
		}
		if d.DataProductID == healthy.ID && d.IsPrimary {
			healthyDAG = d
		}
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/data-products/"+atRisk.ID+"/pipeline", nil))
	if rec.Code != 200 {
		t.Fatalf("pipeline %d %s", rec.Code, rec.Body.String())
	}
	var pipe []domain.PipelineStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &pipe); err != nil {
		t.Fatal(err)
	}
	if len(pipe) == 0 {
		t.Fatal("alpha pipeline empty")
	}
	var sawURL bool
	for _, row := range pipe {
		if row.AstroURL == atRiskDAG.AstroURL {
			sawURL = true
		}
	}
	if !sawURL {
		t.Fatalf("astro_url %+v want %q", pipe, atRiskDAG.AstroURL)
	}
	if pipe[0].FrequencyDisplay != "Every 1 hour" || pipe[0].PipelineType != "DAG" {
		t.Fatalf("display %+v", pipe[0])
	}
	var sawCustom bool
	for _, row := range pipe {
		if row.IsCustom {
			sawCustom = true
		}
	}
	if !sawCustom {
		t.Fatal("demo alpha should include a custom DAG")
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/data-products/"+healthy.ID+"/pipeline", nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &pipe); err != nil {
		t.Fatal(err)
	}
	if len(pipe) == 0 || pipe[0].FrequencyDisplay != "Every 1 day" || pipe[0].Reliability7d == nil || *pipe[0].Reliability7d != 100 {
		t.Fatalf("%s pipeline %+v", healthy.ID, pipe)
	}
	if pipe[0].AstroURL != healthyDAG.AstroURL {
		t.Fatalf("healthy astro_url %q want %q", pipe[0].AstroURL, healthyDAG.AstroURL)
	}
	for _, row := range pipe {
		if row.PipelineType == domain.PipelineTypeFivetran {
			t.Fatal("Fivetran connectors should not be pipeline rows")
		}
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/data-products/"+healthy.ID, nil))
	if rec.Code != 200 {
		t.Fatalf("product %d %s", rec.Code, rec.Body.String())
	}
	var snap domain.Snapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Connectors) < 2 {
		t.Fatalf("demo beta connectors %+v", snap.Connectors)
	}
	var sawSheets, sawPaused, sawSnowpipe bool
	for _, n := range snap.Lineage.UpstreamSources {
		if n.Type == "snowpipe_db" {
			sawSnowpipe = true
			if n.ConnectorService != "" {
				t.Fatalf("snowpipe should stay generic %+v", n)
			}
		}
		if n.ConnectorType == "Google Sheets" && n.ConnectionCount >= 3 {
			sawSheets = true
		}
		if n.PausedCount > 0 && n.ConnectorService != "" {
			sawPaused = true
		}
	}
	if !sawSheets || !sawPaused || !sawSnowpipe {
		t.Fatalf("demo beta lineage chips %+v", snap.Lineage.UpstreamSources)
	}
	var sawDash bool
	for _, n := range snap.Lineage.UpstreamSources {
		if n.DashboardURL != "" {
			sawDash = true
			break
		}
	}
	if !sawDash {
		t.Fatal("demo beta lineage missing Fivetran dashboard_url")
	}
	var designProd, designStage int
	for _, n := range snap.Lineage.UpstreamSources {
		if n.Schema != "orders_design" || n.ConnectorType != "Google Sheets" {
			continue
		}
		if n.GroupName == "prod" {
			designProd = n.ConnectionCount
		}
		if n.GroupName == "stage" {
			designStage = n.ConnectionCount
		}
	}
	if designProd != 5 || designStage != 1 {
		t.Fatalf("orders_design should split by env, prod=%d stage=%d %+v", designProd, designStage, snap.Lineage.UpstreamSources)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/data-products/"+atRisk.ID+"/lineage", nil))
	if rec.Code != 200 {
		t.Fatalf("lineage %d %s", rec.Code, rec.Body.String())
	}
	var lin domain.Lineage
	if err := json.Unmarshal(rec.Body.Bytes(), &lin); err != nil {
		t.Fatal(err)
	}
	if lin.DataProductID != atRisk.ID || len(lin.UpstreamSources) < 1 {
		t.Fatalf("demo lineage %+v", lin)
	}
}
