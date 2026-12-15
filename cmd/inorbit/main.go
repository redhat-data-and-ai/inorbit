package main

import (
	"context"
	"flag"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/redhat-data-and-ai/inorbit/internal/alert"
	"github.com/redhat-data-and-ai/inorbit/internal/api"
	"github.com/redhat-data-and-ai/inorbit/internal/config"
	"github.com/redhat-data-and-ai/inorbit/internal/demo"
	"github.com/redhat-data-and-ai/inorbit/internal/domain"
	"github.com/redhat-data-and-ai/inorbit/internal/engine"
	"github.com/redhat-data-and-ai/inorbit/internal/ingest/astro"
	"github.com/redhat-data-and-ai/inorbit/internal/ingest/fivetran"
	"github.com/redhat-data-and-ai/inorbit/internal/ingest/healthsnap"
	"github.com/redhat-data-and-ai/inorbit/internal/ingest/lineage"
	"github.com/redhat-data-and-ai/inorbit/internal/ingest/quality"
	"github.com/redhat-data-and-ai/inorbit/internal/store"
	"github.com/redhat-data-and-ai/inorbit/internal/web"
)

type intervals struct {
	clock    time.Duration
	astro    time.Duration
	fivetran time.Duration
	tags     time.Duration
	quality  time.Duration
}

type liveAirflow struct {
	client    *astro.Client
	fivetran  *fivetran.Client
	quality   *quality.Snowflake
	lineage   domain.QualityTable
	pipeline  domain.QualityTable
	health    domain.QualityTable
	products  []domain.DataProduct
	extra     map[string]string
	ftExtra   map[string]string
	airflowMu sync.Mutex
	ftMu      sync.Mutex
	pipeMu    sync.Mutex
}

func main() {
	loadDotEnv()
	addr := flag.String("addr", env("INORBIT_HTTP_ADDR", ":8080"), "HTTP listen address")
	mode := flag.String("mode", env("INORBIT_MODE", "demo"), "demo (catalog JSON) or live (Airflow API)")
	configPath := flag.String("config", env("INORBIT_CONFIG", ""), "JSON config path (demo catalog or live overlay)")
	clockSec := flag.Int("clock-seconds", envPositive("INORBIT_CLOCK_SECONDS", 15), "SLA clock tick (no I/O)")
	astroSec := flag.Int("astro-run-seconds", envPositive("INORBIT_ASTRO_RUN_SECONDS", 90), "Airflow latest-run poll")
	ftSec := flag.Int("fivetran-seconds", envInt("INORBIT_FIVETRAN_SECONDS", 0), "Fivetran poll; 0 uses the Airflow run interval")
	tagSec := flag.Int("astro-tag-seconds", envPositive("INORBIT_ASTRO_TAG_SECONDS", 600), "Airflow DAG-tag poll")
	qualitySec := flag.Int("quality-seconds", envPositive("INORBIT_QUALITY_SECONDS", 300), "validation, Elementary, lineage, pipeline mart, and health snapshot poll")
	flag.Parse()

	lg := log.New(os.Stdout, "inorbit ", log.LstdFlags)
	boot := time.Now()
	st := store.New()
	st.SetMeta(func(m *domain.PollMeta) {
		m.Mode = *mode
		m.ClockIntervalSeconds = *clockSec
		m.AstroRunPollSeconds = *astroSec
		m.FivetranPollSeconds = fivetranEvery(*ftSec, *astroSec)
		m.AstroTagPollSeconds = *tagSec
		m.QualityPollSeconds = *qualitySec
	})
	eng := engine.New(st)
	alerts := alert.New(st, lg)
	alerts.Notifier = alert.NotifierFromEnv(lg)
	lg.Printf("alerts: delivering via %s", alerts.Notifier.Name())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var live *liveAirflow
	now := time.Now().UTC()
	if *mode == "demo" {
		ids := loadDemo(lg, st, eng, now, *configPath)
		lg.Printf("demo catalog loaded: %d product(s) [%s]", len(ids), strings.Join(ids, ", "))
	} else {
		live = mustLive(lg, st, eng, *configPath)
		eng.Recompute(now)
		lg.Printf("live catalog loaded: %d product(s); HTTP listen starts before Airflow/quality ingest", len(live.products))
	}

	srv := &api.Server{Store: st, Alerts: alerts}
	httpSrv := &http.Server{Addr: *addr, Handler: web.Mount(srv.Handler())}

	iv := intervals{
		clock:    time.Duration(*clockSec) * time.Second,
		astro:    time.Duration(*astroSec) * time.Second,
		fivetran: time.Duration(fivetranEvery(*ftSec, *astroSec)) * time.Second,
		tags:     time.Duration(*tagSec) * time.Second,
		quality:  time.Duration(*qualitySec) * time.Second,
	}

	go runWorkers(ctx, lg, st, eng, alerts, iv, *mode, live)

	go func() {
		lg.Printf("listening on %s mode=%s clock=%s astro=%s tags=%s quality=%s",
			*addr, *mode, iv.clock, iv.astro, iv.tags, iv.quality)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			lg.Fatal(err)
		}
	}()

	if live != nil {
		go runLiveStartup(ctx, lg, st, eng, live, boot)
	}

	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdown)
	if live != nil && live.quality != nil {
		_ = live.quality.Close()
	}
}

func mustLive(lg *log.Logger, st *store.Memory, eng *engine.Engine, configPath string) *liveAirflow {
	if configPath == "" {
		if _, err := os.Stat("configs/live.json"); err == nil {
			configPath = "configs/live.json"
		} else {
			configPath = "configs/live.example.json"
		}
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		lg.Fatalf("load config %s: %v", configPath, err)
	}
	eng.Score = cfg.Score.Apply(eng.Score)
	products := cfg.Products()
	if len(products) == 0 {
		lg.Fatalf("config %s: no data_products", configPath)
	}
	for _, p := range products {
		st.UpsertProduct(p)
	}
	deps := cfg.Deployments()
	token := cfg.Token()
	if token == "" {
		lg.Printf("warning: %s is empty; Airflow calls will 401", cfg.Astro.TokenEnv)
	}
	if len(deps) == 0 {
		lg.Printf("warning: no deployment URL; set ASTRO_ORG_URL + INORBIT_ASTRO_DEPLOYMENT_ID (or INORBIT_AIRFLOW_API_URL)")
	} else {
		lg.Printf("live config %s: %d data product(s), %d deployment(s)", configPath, len(products), len(deps))
		for _, d := range deps {
			if d.ID == "" {
				lg.Printf("warning: deployment %s has empty id; set INORBIT_ASTRO_DEPLOYMENT_ID", d.Name)
			}
			lg.Printf("airflow candidates %s: %v", d.Name, astro.AirflowAPIBases(d))
		}
	}
	sc := cfg.SnowflakeConn()
	sf, err := quality.Open(quality.ConnConfig{
		Account:       sc.Account,
		User:          sc.User,
		Role:          sc.Role,
		Warehouse:     sc.Warehouse,
		Database:      sc.Database,
		Authenticator: sc.Authenticator,
	})
	if err != nil {
		lg.Printf("warning: snowflake quality ingest disabled: %v", err)
	} else {
		lg.Printf("snowflake quality ingest enabled account=%s role=%s warehouse=%s (one SSO session, reused until exit)", sc.Account, sc.Role, sc.Warehouse)
		for _, p := range products {
			lg.Printf("quality sources %s: validation=%s dbt=%s", p.ID, describeTable(p.Validation), describeTable(p.DBTLogs))
		}
	}
	var warns []string
	if token == "" {
		warns = append(warns, "ASTRO_TOKEN is empty, so Airflow returns 401 and every product stays at 0 DAGs with no health score. Put the token in .env (gitignored) or export ASTRO_TOKEN, then restart.")
	}
	if len(deps) == 0 {
		warns = append(warns, "No Airflow deployment URL. Set ASTRO_ORG_URL and astro.deployments[].id in the live config or .env.")
	}
	if sf == nil {
		warns = append(warns, "Snowflake quality ingest is off, so validation/Elementary scores are missing. Set SNOWFLAKE_USER (SSO) and restart.")
	}
	ftKey := cfg.FivetranKey()
	ftSecret := cfg.FivetranSecret()
	var ft *fivetran.Client
	if ftKey == "" || ftSecret == "" {
		lg.Printf("warning: Fivetran API key/secret empty; source-aligned products will not poll Fivetran. Set FIVETRAN_API_KEY and FIVETRAN_API_SECRET (gitignored .env) and restart.")
		warns = append(warns, "Fivetran API credentials are empty, so source-aligned products will not show live connectors. Put FIVETRAN_API_KEY and FIVETRAN_API_SECRET in .env (gitignored) or export them, then restart.")
	} else {
		ft = &fivetran.Client{
			APIKey:       ftKey,
			APISecret:    ftSecret,
			BaseURL:      cfg.Fivetran.BaseURL,
			DashboardURL: cfg.Fivetran.DashboardURL,
			GroupIDs:     cfg.Fivetran.GroupIDs,
			Log:          lg,
		}
		lg.Printf("fivetran ingest enabled for source-aligned products")
	}
	if len(warns) > 0 {
		st.SetMeta(func(m *domain.PollMeta) { m.Warnings = warns })
	}
	return &liveAirflow{
		client:   &astro.Client{Token: token, Deployments: deps, Log: lg},
		fivetran: ft,
		quality:  sf,
		lineage:  cfg.LineageTable(),
		pipeline: cfg.PipelineTable(),
		health:   cfg.HealthSnapshotTable(),
		products: products,
		extra:    cfg.DAGMap(),
		ftExtra:  cfg.FivetranMap(),
	}
}

func logMem(lg *log.Logger, label string) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	lg.Printf("memory %s heap_alloc=%dKiB heap_sys=%dKiB sys=%dKiB num_gc=%d goroutines=%d",
		label, ms.HeapAlloc/1024, ms.HeapSys/1024, ms.Sys/1024, ms.NumGC, runtime.NumGoroutine())
}

func runLiveStartup(ctx context.Context, lg *log.Logger, st *store.Memory, eng *engine.Engine, live *liveAirflow, boot time.Time) {
	now := time.Now().UTC()
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		phase := time.Now()
		n, err := pollAirflow(ctx, lg, st, eng, live, now)
		if err != nil {
			lg.Printf("startup airflow ingest failed: %v (took %s)", err, time.Since(phase).Round(time.Millisecond))
			return
		}
		lg.Printf("startup airflow ingest: %d dag(s) took=%s", n, time.Since(phase).Round(time.Millisecond))
	}()
	go func() {
		defer wg.Done()
		phase := time.Now()
		n, err := pollFivetran(ctx, lg, st, eng, live, now)
		if err != nil {
			lg.Printf("startup fivetran ingest failed: %v (took %s)", err, time.Since(phase).Round(time.Millisecond))
			return
		}
		if live.fivetran != nil {
			lg.Printf("startup fivetran ingest: %d connector(s) took=%s", n, time.Since(phase).Round(time.Millisecond))
		}
	}()
	go func() {
		defer wg.Done()
		phase := time.Now()
		if qn, qerr := pollQuality(ctx, lg, st, eng, live, now); qerr != nil {
			lg.Printf("startup quality ingest: %v (took %s)", qerr, time.Since(phase).Round(time.Millisecond))
		} else if live.quality != nil {
			lg.Printf("startup quality ingest: %d check(s) took=%s", qn, time.Since(phase).Round(time.Millisecond))
		}
		phase = time.Now()
		if ln, lerr := pollLineage(ctx, lg, st, eng, live, now); lerr != nil {
			lg.Printf("startup lineage ingest: %v (took %s)", lerr, time.Since(phase).Round(time.Millisecond))
		} else if live.lineage.Enabled {
			lg.Printf("startup lineage ingest: %d product(s) from warehouse mart took=%s", ln, time.Since(phase).Round(time.Millisecond))
		}
		phase = time.Now()
		if pn, perr := pollPipelineMart(ctx, lg, st, eng, live, now); perr != nil {
			lg.Printf("startup pipeline mart ingest: %v (took %s)", perr, time.Since(phase).Round(time.Millisecond))
		} else if live.quality != nil && live.pipeline.Enabled {
			lg.Printf("startup pipeline mart ingest: %d dag(s) took=%s", pn, time.Since(phase).Round(time.Millisecond))
		}
		phase = time.Now()
		if hn, herr := pollHealthSnapshot(ctx, lg, st, eng, live, now); herr != nil {
			lg.Printf("startup health snapshot ingest: %v (took %s)", herr, time.Since(phase).Round(time.Millisecond))
		} else if live.quality != nil && live.health.Enabled {
			lg.Printf("startup health snapshot ingest: %d product(s) took=%s", hn, time.Since(phase).Round(time.Millisecond))
		}
	}()
	wg.Wait()
	sc := st.Meta().Scale
	lg.Printf("scale: %d product(s) snapshot JSON %dB → %d products ~%dB JSON / ~%dB RSS",
		sc.CurrentDataProducts, sc.SnapshotJSONBytes, sc.TargetDataProducts,
		sc.EstimatedSnapshotJSONBytesAtTarget, sc.EstimatedRSSBytesAtTarget)
	logMem(lg, "startup")
	lg.Printf("startup ingest done in %s", time.Since(boot).Round(time.Millisecond))
}

func pollAirflow(ctx context.Context, lg *log.Logger, st *store.Memory, eng *engine.Engine, live *liveAirflow, now time.Time) (int, error) {
	if live == nil || live.client == nil {
		return 0, nil
	}
	live.airflowMu.Lock()
	defer live.airflowMu.Unlock()
	dags, err := live.client.FetchForProducts(ctx, live.products, live.extra)
	if err != nil {
		return 0, err
	}
	st.SetLivePipeline(dags)
	applyMergedPipeline(ctx, st, eng, live, now)
	st.TouchAstroRuns(time.Now().UTC())
	n := 0
	for _, p := range live.products {
		got := len(st.DAGs(p.ID))
		lg.Printf("airflow ingest %s: %d dag(s)", p.ID, got)
		n += got
	}
	return n, nil
}

func pollQuality(ctx context.Context, lg *log.Logger, st *store.Memory, eng *engine.Engine, live *liveAirflow, now time.Time) (int, error) {
	if live == nil || live.quality == nil {
		return 0, nil
	}
	checks, sources, err := live.quality.LatestChecks(ctx, live.products)
	if len(sources) > 0 || len(checks) > 0 {
		quality.Apply(st, eng, checks, sources, now)
		st.TouchQuality(time.Now().UTC())
		by := map[string]int{}
		for _, c := range checks {
			by[c.DataProductID]++
		}
		for id, src := range sources {
			lg.Printf("quality ingest %s: %d check(s) validation=%s dbt=%s", id, by[id], src.Validation.Status, src.DBT.Status)
		}
	}
	return len(checks), err
}

func pollLineage(ctx context.Context, lg *log.Logger, st *store.Memory, eng *engine.Engine, live *liveAirflow, now time.Time) (int, error) {
	if live == nil || live.quality == nil || !live.lineage.Enabled {
		return 0, nil
	}
	rows, err := live.quality.LineageRows(ctx, live.lineage)
	if err != nil {
		return 0, err
	}
	mapped := lineage.Map(rows, live.products)
	lineage.Apply(st, eng, mapped, now)
	st.TouchLineage(time.Now().UTC())
	n := 0
	for _, lin := range mapped {
		if lin.UpstreamCount+lin.DirectDownstreamCount > 0 {
			n++
		}
	}
	lg.Printf("lineage ingest %s: %d of %d product(s) have edges (warehouse mart, not live)", describeTable(live.lineage), n, len(mapped))
	return len(mapped), nil
}

func pollPipelineMart(ctx context.Context, lg *log.Logger, st *store.Memory, eng *engine.Engine, live *liveAirflow, now time.Time) (int, error) {
	if live == nil || live.quality == nil || !live.pipeline.Enabled {
		return 0, nil
	}
	rows, err := live.quality.PipelineRows(ctx, live.pipeline)
	if err != nil {
		return 0, err
	}
	mapped := astro.MapMart(rows, live.products)
	st.SetMartPipeline(mapped)
	applyMergedPipeline(ctx, st, eng, live, now)
	nProd := map[string]struct{}{}
	for _, d := range mapped {
		nProd[d.DataProductID] = struct{}{}
	}
	lg.Printf("pipeline mart ingest %s: %d dag(s) for %d catalog product(s); live Airflow rows win on the same dag_id", describeTable(live.pipeline), len(mapped), len(nProd))
	return len(mapped), nil
}

func pollHealthSnapshot(ctx context.Context, lg *log.Logger, st *store.Memory, eng *engine.Engine, live *liveAirflow, now time.Time) (int, error) {
	if live == nil || live.quality == nil || !live.health.Enabled {
		return 0, nil
	}
	rows, err := live.quality.HealthSnapshotRows(ctx, live.health)
	if err != nil {
		return 0, err
	}
	mapped := healthsnap.Map(rows, live.products)
	st.SetMartHealth(mapped)
	eng.Recompute(now)
	lg.Printf("health snapshot ingest %s: %d product(s) with daily scores (warehouse mart)", describeTable(live.health), len(mapped))
	return len(mapped), nil
}

func pollFivetran(ctx context.Context, lg *log.Logger, st *store.Memory, eng *engine.Engine, live *liveAirflow, now time.Time) (int, error) {
	if live == nil || live.fivetran == nil {
		return 0, nil
	}
	live.ftMu.Lock()
	conns, err := live.fivetran.FetchForProducts(ctx, live.products, live.ftExtra)
	live.ftMu.Unlock()
	if err != nil {
		return 0, err
	}
	by := map[string][]domain.Connector{}
	for _, c := range conns {
		by[c.DataProductID] = append(by[c.DataProductID], c)
	}
	for _, p := range live.products {
		st.SetConnectors(p.ID, by[p.ID])
	}
	eng.Recompute(now)
	st.TouchFivetran(time.Now().UTC())
	for _, p := range live.products {
		if n := len(by[p.ID]); n > 0 {
			lg.Printf("fivetran ingest %s: %d connector(s)", p.ID, n)
		}
	}
	return len(conns), nil
}

func applyMergedPipeline(ctx context.Context, st *store.Memory, eng *engine.Engine, live *liveAirflow, now time.Time) {
	if live != nil {
		live.pipeMu.Lock()
		defer live.pipeMu.Unlock()
	}
	liveRows := st.LivePipeline()
	merged := astro.MergeLiveAndMart(liveRows, st.MartPipeline())
	if live != nil && live.client != nil {
		merged = live.client.RefreshDueMartRuns(ctx, merged, liveRows, now)
	}
	astro.Apply(st, merged)
	eng.Recompute(now)
}

func loadDemo(lg *log.Logger, st *store.Memory, eng *engine.Engine, now time.Time, configPath string) []string {
	path, err := demo.Resolve(configPath)
	if err != nil {
		lg.Fatalf("%v", err)
	}
	products, dags, checks, lineageRows, conns, err := demo.LoadFile(path, now)
	if err != nil {
		lg.Fatalf("demo catalog %s: %v", path, err)
	}
	byDP := map[string][]domain.DAG{}
	for _, d := range dags {
		byDP[d.DataProductID] = append(byDP[d.DataProductID], d)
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
	ids := make([]string, 0, len(products))
	for _, p := range products {
		st.UpsertProduct(p)
		st.SetDAGs(p.ID, byDP[p.ID])
		st.SetChecks(p.ID, byC[p.ID])
		st.SetQualitySources(p.ID, quality.ConfigSources(p))
		st.SetLineage(p.ID, byL[p.ID])
		st.SetConnectors(p.ID, byConn[p.ID])
		ids = append(ids, p.ID)
	}
	if cfg, err := config.Load(path); err == nil {
		eng.Score = cfg.Score.Apply(eng.Score)
	}
	eng.Recompute(now)
	seedDemoTrend(st, now)
	st.TouchAstroRuns(now)
	st.TouchQuality(now)
	st.TouchLineage(now)
	st.TouchFivetran(now)
	lg.Printf("demo catalog %s", path)
	return ids
}

func runWorkers(ctx context.Context, lg *log.Logger, st *store.Memory, eng *engine.Engine, alerts *alert.Router, iv intervals, mode string, live *liveAirflow) {
	clock := time.NewTicker(iv.clock)
	astroTick := time.NewTicker(iv.astro)
	tags := time.NewTicker(iv.tags)
	qualityTick := time.NewTicker(iv.quality)
	defer clock.Stop()
	defer astroTick.Stop()
	defer tags.Stop()
	defer qualityTick.Stop()
	var ftC <-chan time.Time
	if iv.fivetran != iv.astro {
		ftTick := time.NewTicker(iv.fivetran)
		defer ftTick.Stop()
		ftC = ftTick.C
	}

	for {
		select {
		case <-ctx.Done():
			return
		case t := <-clock.C:
			eng.Recompute(t)
			n := alerts.Scan(t)
			if len(n) > 0 {
				lg.Printf("clock tick: %d alert event(s)", len(n))
			}
		case t := <-astroTick.C:
			if mode == "demo" {
				st.TouchAstroRuns(t)
				if iv.fivetran == iv.astro {
					st.TouchFivetran(t)
				}
				lg.Printf("astro run poll (demo): snapshot already in memory, no HTTP")
				continue
			}
			if _, err := pollAirflow(ctx, lg, st, eng, live, t); err != nil {
				lg.Printf("astro run poll (live): %v", err)
			}
			if iv.fivetran == iv.astro {
				if _, err := pollFivetran(ctx, lg, st, eng, live, t); err != nil {
					lg.Printf("fivetran poll (live): %v", err)
				}
			}
		case t := <-ftC:
			if mode == "demo" {
				st.TouchFivetran(t)
				continue
			}
			if _, err := pollFivetran(ctx, lg, st, eng, live, t); err != nil {
				lg.Printf("fivetran poll (live): %v", err)
			}
		case t := <-tags.C:
			st.TouchAstroTags(t)
			if mode == "demo" {
				lg.Printf("astro tag poll (demo): SLA tags already in the catalog")
				continue
			}
			if _, err := pollAirflow(ctx, lg, st, eng, live, t); err != nil {
				lg.Printf("astro tag poll (live): %v", err)
			}
		case t := <-qualityTick.C:
			if mode == "demo" {
				st.TouchQuality(t)
				st.TouchLineage(t)
				lg.Printf("quality poll (demo): validation/dbt/lineage/pipeline-mart/health-snapshot rows already in the catalog")
				continue
			}
			if _, err := pollQuality(ctx, lg, st, eng, live, t); err != nil {
				lg.Printf("quality poll (live): %v", err)
			}
			if _, err := pollLineage(ctx, lg, st, eng, live, t); err != nil {
				lg.Printf("lineage poll (live): %v", err)
			}
			if _, err := pollPipelineMart(ctx, lg, st, eng, live, t); err != nil {
				lg.Printf("pipeline mart poll (live): %v", err)
			}
			if _, err := pollHealthSnapshot(ctx, lg, st, eng, live, t); err != nil {
				lg.Printf("health snapshot poll (live): %v", err)
			}
		}
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func envPositive(k string, def int) int {
	n := envInt(k, def)
	if n <= 0 {
		return def
	}
	return n
}

func fivetranEvery(set, astro int) int {
	if set <= 0 {
		return astro
	}
	return set
}

func seedDemoTrend(st *store.Memory, now time.Time) {
	by := map[string][]domain.HealthPoint{}
	for _, s := range st.AllSnapshots() {
		sc := s.Health.HealthScore
		if s.Health.TotalChecks == 0 && sc == 0 {
			continue
		}
		pts := make([]domain.HealthPoint, 0, 90)
		for d := 90; d >= 1; d-- {
			v := sc + 1.6*math.Sin(float64(d)/6.5)
			if v > 100 {
				v = 100
			}
			if v < 0 {
				v = 0
			}
			label := domain.HealthAtRisk
			if v >= 80 {
				label = domain.HealthTrusted
			} else if v >= 60 {
				label = domain.HealthCaution
			}
			pts = append(pts, domain.HealthPoint{
				At:     now.AddDate(0, 0, -d).UTC(),
				Score:  v,
				Status: label,
			})
		}
		by[s.DataProduct.ID] = pts
	}
	st.SetMartHealth(by)
}

func loadDotEnv() {
	for _, name := range []string{".env", ".env.local"} {
		raw, err := os.ReadFile(name)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(raw), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			k, v, ok := cutEq(line)
			if !ok || k == "" {
				continue
			}
			if os.Getenv(k) == "" {
				_ = os.Setenv(k, v)
			}
		}
	}
}

func cutEq(line string) (string, string, bool) {
	i := strings.IndexByte(line, '=')
	if i <= 0 {
		return "", "", false
	}
	k := strings.TrimSpace(line[:i])
	if strings.HasPrefix(k, "export ") {
		k = strings.TrimSpace(strings.TrimPrefix(k, "export "))
	}
	v := strings.TrimSpace(line[i+1:])
	if len(v) >= 2 {
		if q := v[0]; (q == '"' || q == '\'') && v[len(v)-1] == q {
			v = v[1 : len(v)-1]
		}
	}
	return k, v, true
}

func describeTable(t domain.QualityTable) string {
	if !t.Enabled {
		return "disabled"
	}
	return t.Database + "." + t.Schema + "." + t.Table
}
