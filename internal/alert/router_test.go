package alert

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redhat-data-and-ai/inorbit/internal/domain"
	"github.com/redhat-data-and-ai/inorbit/internal/store"
)

type recorder struct {
	mu     sync.Mutex
	events []Event
}

func (r *recorder) Name() string { return "test" }
func (r *recorder) Send(_ context.Context, ev Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
	return nil
}
func (r *recorder) kinds() []EventKind {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []EventKind
	for _, e := range r.events {
		out = append(out, e.Kind)
	}
	return out
}

func atRisk(dp domain.DataProduct, score float64) domain.Snapshot {
	return domain.Snapshot{
		DataProduct: dp,
		Health:      domain.HealthStatus{DataProductID: dp.ID, Status: domain.HealthAtRisk, HealthScore: score},
	}
}

func TestRouterOpenRemindResolve(t *testing.T) {
	st := store.New()
	dp := domain.DataProduct{ID: "orders", Name: "orders", OwnerTeam: "sales", SlackChannel: "#dp-orders"}
	st.UpsertProduct(dp)
	st.PutSnapshot(atRisk(dp, 42))

	rec := &recorder{}
	r := New(st, nil)
	r.Notifier = rec
	t0 := time.Date(2026, 1, 1, 2, 0, 0, 0, time.UTC)

	if got := r.Scan(t0); len(got) != 1 {
		t.Fatalf("first scan: want 1 open from the config channel, got %v", got)
	}
	if got := r.Scan(t0.Add(15 * time.Second)); len(got) != 0 {
		t.Fatalf("second scan within reminder window should be quiet, got %v", got)
	}
	if got := r.Scan(t0.Add(25 * time.Hour)); len(got) != 1 || !strings.HasPrefix(got[0], "remind:") {
		t.Fatalf("after 24h want one reminder, got %v", got)
	}

	healthy := atRisk(dp, 95)
	healthy.Health.Status = domain.HealthTrusted
	st.PutSnapshot(healthy)
	if got := r.Scan(t0.Add(26 * time.Hour)); len(got) != 1 || !strings.HasPrefix(got[0], "resolved:") {
		t.Fatalf("want resolved, got %v", got)
	}
	r.Wait()

	kinds := rec.kinds()
	want := []EventKind{EventOpen, EventRemind, EventResolved}
	if len(kinds) != len(want) {
		t.Fatalf("events %v, want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("events %v, want %v", kinds, want)
		}
	}
	last := rec.events[2]
	if last.Channel != "#dp-orders" || last.Owner != "sales" || last.OpenedAt != t0 {
		t.Fatalf("resolved event lost context: %+v", last)
	}
}

func TestRouterEverySubscriberGetsTheOpenAlert(t *testing.T) {
	st := store.New()
	dp := domain.DataProduct{ID: "orders", Name: "orders"}
	st.UpsertProduct(dp)
	st.PutSnapshot(atRisk(dp, 30))
	st.AddSub(domain.Subscription{ID: "a", DataProductID: "orders", Audience: domain.AudienceBusiness, SlackChannel: "#biz"})
	st.AddSub(domain.Subscription{ID: "b", DataProductID: "orders", Audience: domain.AudienceDeveloper, SlackChannel: "#dev"})

	rec := &recorder{}
	r := New(st, nil)
	r.Notifier = rec
	if got := r.Scan(time.Now()); len(got) != 2 {
		t.Fatalf("want one open per channel, got %v", got)
	}
	r.Wait()
}

func TestBusinessAudienceSkipsPipelineFacts(t *testing.T) {
	st := store.New()
	dp := domain.DataProduct{ID: "orders", Name: "orders"}
	st.UpsertProduct(dp)
	st.PutSnapshot(domain.Snapshot{
		DataProduct: dp,
		Health:      domain.HealthStatus{Status: domain.HealthTrusted, HealthScore: 90},
		Pipeline:    []domain.PipelineStatus{{DAG: domain.DAG{DAGID: "dbt_orders"}, DAGOverallStatus: domain.OverallFailed}},
	})
	st.AddSub(domain.Subscription{ID: "a", DataProductID: "orders", Audience: domain.AudienceBusiness, SlackChannel: "#biz"})

	r := New(st, nil)
	r.Notifier = &recorder{}
	if got := r.Scan(time.Now()); len(got) != 0 {
		t.Fatalf("business channel should not hear a DAG failure, got %v", got)
	}
}

func TestSlackWebhookPayload(t *testing.T) {
	var body map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	n := &SlackNotifier{WebhookURL: srv.URL, PublicURL: "https://inorbit.example.com/"}
	ev := Event{Kind: EventOpen, DataProductID: "orders", DataProduct: "orders", Owner: "sales",
		Channel: "#dp-orders", Audience: "developer", Summary: "Health AT_RISK, score 42"}
	if err := n.Send(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	text := body["text"]
	for _, want := range []string{"orders needs attention", "score 42", "Owner: sales", "#dp-orders",
		"<https://inorbit.example.com/#/data-product/orders|Open in InOrbit>"} {
		if !strings.Contains(text, want) {
			t.Fatalf("payload %q missing %q", text, want)
		}
	}
}

func TestSlackBotPostsToSubscribedChannel(t *testing.T) {
	var got struct {
		Channel string `json:"channel"`
		Text    string `json:"text"`
	}
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&got)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	n := &SlackNotifier{BotToken: "xoxb-test", APIBase: srv.URL}
	ev := Event{Kind: EventResolved, DataProduct: "orders", Channel: "#dp-orders", Summary: "Cleared",
		OpenedAt: time.Unix(0, 0), At: time.Unix(0, 0).Add(160 * time.Minute)}
	if err := n.Send(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if auth != "Bearer xoxb-test" || got.Channel != "dp-orders" {
		t.Fatalf("auth=%q channel=%q", auth, got.Channel)
	}
	if !strings.Contains(got.Text, "Recovered: orders") || !strings.Contains(got.Text, "2h 40m") {
		t.Fatalf("text %q", got.Text)
	}
}

func TestSlackBotSurfacesAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":false,"error":"channel_not_found"}`))
	}))
	defer srv.Close()
	n := &SlackNotifier{BotToken: "xoxb-test", APIBase: srv.URL}
	err := n.Send(context.Background(), Event{Kind: EventOpen, Channel: "#nope"})
	if err == nil || !strings.Contains(err.Error(), "channel_not_found") {
		t.Fatalf("want channel_not_found, got %v", err)
	}
}
