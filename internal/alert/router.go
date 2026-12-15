package alert

import (
	"context"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/redhat-data-and-ai/inorbit/internal/domain"
	"github.com/redhat-data-and-ai/inorbit/internal/store"
)

type incident struct {
	Key        string
	OpenedAt   time.Time
	LastSentAt time.Time
	Summary    string
	Event      Event // last event sent, reused for the resolved message
}

// Router turns snapshot facts into incidents and sends them to subscribed channels.
// One incident per (fact, channel, audience): alert once, remind every remindAfter,
// resolve when the fact clears.
type Router struct {
	Store       *store.Memory
	Log         *log.Logger
	Notifier    Notifier
	open        map[string]incident
	remindAfter time.Duration

	startOnce sync.Once
	queue     chan Event
	pending   sync.WaitGroup
}

// queueSize bounds memory if Slack is down. Events beyond it are dropped and logged.
const queueSize = 512

func New(st *store.Memory, lg *log.Logger) *Router {
	return &Router{
		Store:       st,
		Log:         lg,
		Notifier:    LogNotifier{Log: lg},
		open:        map[string]incident{},
		remindAfter: 24 * time.Hour,
	}
}

// Scan evaluates the current snapshot and sends open, remind, and resolved events.
// It returns a short line per event, for logs and tests.
func (r *Router) Scan(now time.Time) []string {
	now = now.UTC()
	var sent []string
	active := map[string]struct{}{}
	for _, snap := range r.Store.AllSnapshots() {
		facts := factsFor(snap)
		if len(facts) == 0 {
			continue
		}
		subs := subscriptionsFor(snap.DataProduct, r.Store.SubsFor(snap.DataProduct.ID))
		for _, f := range facts {
			for _, sub := range subs {
				if !matches(sub.Audience, f.kind) {
					continue
				}
				key := f.key + "|" + sub.SlackChannel + "|" + string(sub.Audience)
				active[key] = struct{}{}
				ev := Event{
					DataProductID: snap.DataProduct.ID,
					DataProduct:   snap.DataProduct.Name,
					Owner:         snap.DataProduct.OwnerTeam,
					Channel:       sub.SlackChannel,
					Audience:      string(sub.Audience),
					Summary:       f.summary,
					At:            now,
				}
				prev, exists := r.open[key]
				if !exists {
					ev.Kind, ev.OpenedAt = EventOpen, now
					r.open[key] = incident{Key: key, OpenedAt: now, LastSentAt: now, Summary: f.summary, Event: ev}
					r.send(ev)
					sent = append(sent, "open:"+key)
					continue
				}
				if now.Sub(prev.LastSentAt) >= r.remindAfter {
					ev.Kind, ev.OpenedAt = EventRemind, prev.OpenedAt
					prev.LastSentAt, prev.Event = now, ev
					r.open[key] = prev
					r.send(ev)
					sent = append(sent, "remind:"+key)
				}
			}
		}
	}
	for k, inc := range r.open {
		if _, ok := active[k]; ok {
			continue
		}
		delete(r.open, k)
		ev := inc.Event
		ev.Kind, ev.OpenedAt, ev.At = EventResolved, inc.OpenedAt, now
		ev.Summary = "Cleared: " + inc.Summary
		r.send(ev)
		sent = append(sent, "resolved:"+k)
	}
	return sent
}

// Wait blocks until every queued event has been delivered. Tests use it.
func (r *Router) Wait() { r.pending.Wait() }

// send queues an event for the single delivery worker. One worker keeps events
// in order (open before resolved), and the queue keeps a slow Slack call from
// stalling the clock tick.
func (r *Router) send(ev Event) {
	r.startOnce.Do(func() {
		r.queue = make(chan Event, queueSize)
		go r.deliver()
	})
	r.pending.Add(1)
	select {
	case r.queue <- ev:
	default:
		r.pending.Done()
		r.logf("alert queue full, dropped %s for %s → %s", ev.Kind, ev.DataProductID, ev.Channel)
	}
}

func (r *Router) deliver() {
	for ev := range r.queue {
		n := r.Notifier
		if n == nil {
			n = LogNotifier{Log: r.Log}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		if err := n.Send(ctx, ev); err != nil {
			r.logf("alert %s via %s failed for %s → %s: %v", ev.Kind, n.Name(), ev.DataProductID, ev.Channel, err)
		}
		cancel()
		r.pending.Done()
	}
}

// subscriptionsFor adds the product's own slack_channel from config as a
// developer subscription, so a catalog entry alone is enough to get alerts.
func subscriptionsFor(dp domain.DataProduct, subs []domain.Subscription) []domain.Subscription {
	if dp.SlackChannel == "" {
		return subs
	}
	for _, s := range subs {
		if s.SlackChannel == dp.SlackChannel && s.Audience == domain.AudienceDeveloper {
			return subs
		}
	}
	return append(subs, domain.Subscription{
		ID:            dp.ID + ":config",
		DataProductID: dp.ID,
		Audience:      domain.AudienceDeveloper,
		SlackChannel:  dp.SlackChannel,
	})
}

type fact struct {
	key     string
	kind    string
	summary string
}

func factsFor(s domain.Snapshot) []fact {
	var out []fact
	if s.Health.Status == domain.HealthAtRisk {
		out = append(out, fact{
			key:     s.DataProduct.ID + ":health",
			kind:    "business",
			summary: "Health " + string(s.Health.Status) + ", score " + trim(s.Health.HealthScore),
		})
	}
	if s.Freshness.FreshnessStatus == domain.FreshnessRed {
		summary := "Freshness RED"
		if s.Freshness.StatusReason != "" {
			summary += ": " + s.Freshness.StatusReason
		}
		out = append(out, fact{
			key:     s.DataProduct.ID + ":freshness",
			kind:    "business",
			summary: summary,
		})
	}
	for _, p := range s.Pipeline {
		if p.DAGOverallStatus == domain.OverallFailed || p.DAGOverallStatus == domain.OverallDelayed {
			out = append(out, fact{
				key:     s.DataProduct.ID + ":dag:" + p.DAGID,
				kind:    "developer",
				summary: "Pipeline " + p.DAGID + " " + string(p.DAGOverallStatus),
			})
		}
	}
	return out
}

func matches(aud domain.Audience, kind string) bool {
	if aud == domain.AudienceBusiness {
		return kind == "business"
	}
	return true
}

func trim(v float64) string {
	return strconv.FormatFloat(v, 'f', 0, 64)
}

func (r *Router) logf(format string, args ...any) {
	if r.Log != nil {
		r.Log.Printf(format, args...)
		return
	}
	log.Printf(format, args...)
}
