package astro

import (
	"context"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/redhat-data-and-ai/inorbit/internal/domain"
)

// RefreshDueMartRuns replaces a lagged warehouse row with the latest Airflow
// run when that run is already due and this process did not poll the
// deployment. Otherwise the previous success stays on screen while the next
// run is in progress.
func (c *Client) RefreshDueMartRuns(ctx context.Context, merged, live []domain.DAG, now time.Time) []domain.DAG {
	if c == nil || strings.TrimSpace(c.Token) == "" || len(merged) == 0 {
		return merged
	}
	now = now.UTC()
	seen := map[string]struct{}{}
	for _, d := range live {
		seen[pipelineIdentity(d)] = struct{}{}
	}
	out := append([]domain.DAG(nil), merged...)
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i := range out {
		if _, ok := seen[pipelineIdentity(out[i])]; ok {
			continue
		}
		if !dueForAirflowRefresh(out[i], now) {
			continue
		}
		dep, ok := deploymentFromAstroURL(out[i].AstroURL)
		if !ok {
			continue
		}
		wg.Add(1)
		go func(i int, d domain.DAG, dep Deployment) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			runs, err := c.latestRuns(ctx, dep, d.DAGID)
			if err != nil || len(runs) == 0 {
				return
			}
			var lastOK *dagRunAPI
			for ri := range runs {
				if strings.EqualFold(runs[ri].State, "success") {
					lastOK = &runs[ri]
					break
				}
			}
			updated := d
			if !applyFresherRun(&updated, dep, &runs[0], lastOK) {
				return
			}
			c.logf("airflow refresh %s %s: %s -> %s", d.DataProductID, d.DAGID, d.Status, updated.Status)
			out[i] = updated
		}(i, out[i], dep)
	}
	wg.Wait()
	return out
}

func dueForAirflowRefresh(d domain.DAG, now time.Time) bool {
	if d.IsCustom || strings.TrimSpace(d.DAGID) == "" || strings.TrimSpace(d.AstroURL) == "" {
		return false
	}
	if strings.EqualFold(d.PipelineType, domain.PipelineTypeFivetran) {
		return false
	}
	switch strings.ToUpper(strings.TrimSpace(d.Status)) {
	case "RUNNING", "QUEUED", "SCHEDULED":
		return false
	}
	if d.NextExpectedAt == nil {
		return false
	}
	return !now.Before(d.NextExpectedAt.UTC())
}

func deploymentFromAstroURL(raw string) (Deployment, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return Deployment{}, false
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" || strings.EqualFold(parts[0], "dags") {
		return Deployment{}, false
	}
	id := parts[0]
	org := u.Scheme + "://" + u.Host
	return Deployment{
		Name:          id,
		ID:            id,
		OrgURL:        org,
		AirflowAPIURL: org + "/" + id,
	}, true
}

func (c *Client) latestRuns(ctx context.Context, dep Deployment, dagID string) ([]dagRunAPI, error) {
	if v, ok := c.resolved.Load(dep.Name); ok {
		if base, _ := v.(string); base != "" {
			trial := dep
			trial.AirflowAPIURL = base
			return c.listRuns(ctx, trial, dagID, "", 5, 1)
		}
	}
	var last error
	for _, base := range AirflowAPIBases(dep) {
		trial := dep
		trial.AirflowAPIURL = base
		runs, err := c.listRuns(ctx, trial, dagID, "", 5, 1)
		if err == nil {
			c.resolved.Store(dep.Name, base)
			return runs, nil
		}
		last = err
	}
	return nil, last
}

func applyFresherRun(d *domain.DAG, dep Deployment, run, lastSuccess *dagRunAPI) bool {
	if d == nil || run == nil {
		return false
	}
	start := parseTS(run.StartDate)
	if start == nil || !start.After(dagTime(*d)) {
		return false
	}
	d.RunID = run.DAGRunID
	d.Status = strings.ToUpper(strings.TrimSpace(run.State))
	d.ErrorMessage = run.Note
	d.TriggerType = ""
	d.StartedAt = start
	d.CompletedAt = nil
	d.DurationSeconds = 0
	if end := parseTS(run.EndDate); end != nil && !activeRun(d.Status) {
		d.CompletedAt = end
		d.DurationSeconds = end.Sub(*start).Seconds()
	}
	if lastSuccess != nil {
		if t := parseTS(lastSuccess.EndDate); t != nil {
			d.LastSuccessAt = t
		}
	}
	if d.IntervalMins != nil {
		anchor := *start
		if d.CompletedAt != nil {
			anchor = *d.CompletedAt
		}
		next := anchor.Add(time.Duration(*d.IntervalMins) * time.Minute)
		d.NextExpectedAt = &next
	}
	if overview := GridURL(dep, d.DAGID); overview != "" {
		d.AstroURL = overview
	}
	return true
}

func activeRun(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "RUNNING", "QUEUED", "SCHEDULED", "UP_FOR_RETRY", "UP_FOR_RESCHEDULE":
		return true
	default:
		return false
	}
}
