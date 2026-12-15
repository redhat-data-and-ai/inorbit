package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// EventKind is the lifecycle step of an incident.
type EventKind string

const (
	EventOpen     EventKind = "open"
	EventRemind   EventKind = "remind"
	EventResolved EventKind = "resolved"
)

// Event is one message for one subscribed channel.
type Event struct {
	Kind          EventKind
	DataProductID string
	DataProduct   string
	Owner         string
	Channel       string
	Audience      string
	Summary       string
	OpenedAt      time.Time
	At            time.Time
}

// Notifier delivers alert events. The default writes to the log.
type Notifier interface {
	Name() string
	Send(ctx context.Context, ev Event) error
}

// LogNotifier prints events. It is the default when no Slack env var is set.
type LogNotifier struct{ Log *log.Logger }

func (LogNotifier) Name() string { return "log" }

func (n LogNotifier) Send(_ context.Context, ev Event) error {
	line := fmt.Sprintf("ALERT %s: %s → %s (%s)", ev.Kind, ev.Summary, ev.Channel, ev.Audience)
	if n.Log != nil {
		n.Log.Print(line)
	} else {
		log.Print(line)
	}
	return nil
}

// SlackNotifier posts to Slack.
//
// With BotToken it calls chat.postMessage and posts to each subscription's channel.
// With only WebhookURL every alert goes to the webhook's channel, and the
// subscribed channel is named in the message.
type SlackNotifier struct {
	WebhookURL string
	BotToken   string
	PublicURL  string // optional InOrbit URL, adds an "Open in InOrbit" link
	APIBase    string // tests override; default https://slack.com/api
	Client     *http.Client
}

func (s *SlackNotifier) Name() string {
	if s.BotToken != "" {
		return "slack-bot"
	}
	return "slack-webhook"
}

func (s *SlackNotifier) Send(ctx context.Context, ev Event) error {
	text := FormatSlack(ev, s.PublicURL, s.BotToken == "")
	if s.BotToken != "" {
		return s.postBot(ctx, ev.Channel, text)
	}
	return s.post(ctx, s.WebhookURL, "", map[string]any{"text": text})
}

func (s *SlackNotifier) postBot(ctx context.Context, channel, text string) error {
	base := s.APIBase
	if base == "" {
		base = "https://slack.com/api"
	}
	body := map[string]any{"channel": strings.TrimPrefix(channel, "#"), "text": text}
	return s.post(ctx, strings.TrimRight(base, "/")+"/chat.postMessage", s.BotToken, body)
}

func (s *SlackNotifier) post(ctx context.Context, endpoint, token string, body map[string]any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := s.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("slack: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(payload)))
	}
	if token != "" {
		// chat.postMessage returns 200 with {"ok":false,"error":"..."} on failure.
		var r struct {
			OK    bool   `json:"ok"`
			Error string `json:"error"`
		}
		if json.Unmarshal(payload, &r) == nil && !r.OK {
			return fmt.Errorf("slack: %s", r.Error)
		}
	}
	return nil
}

// FormatSlack renders one event as Slack mrkdwn.
func FormatSlack(ev Event, publicURL string, nameChannel bool) string {
	var b strings.Builder
	switch ev.Kind {
	case EventResolved:
		fmt.Fprintf(&b, ":large_green_circle: *Recovered: %s*\n%s", ev.DataProduct, ev.Summary)
		if !ev.OpenedAt.IsZero() && ev.At.After(ev.OpenedAt) {
			fmt.Fprintf(&b, "\nOpen for %s", humanDuration(ev.At.Sub(ev.OpenedAt)))
		}
	case EventRemind:
		fmt.Fprintf(&b, ":repeat: *Still open: %s*\n%s", ev.DataProduct, ev.Summary)
		if !ev.OpenedAt.IsZero() {
			fmt.Fprintf(&b, "\nOpen for %s", humanDuration(ev.At.Sub(ev.OpenedAt)))
		}
	default:
		fmt.Fprintf(&b, ":red_circle: *%s needs attention*\n%s", ev.DataProduct, ev.Summary)
	}
	if ev.Owner != "" {
		fmt.Fprintf(&b, "\nOwner: %s", ev.Owner)
	}
	if nameChannel && ev.Channel != "" {
		fmt.Fprintf(&b, "\nFor: %s (%s)", ev.Channel, ev.Audience)
	}
	if publicURL != "" && ev.DataProductID != "" {
		link := strings.TrimRight(publicURL, "/") + "/#/data-product/" + url.PathEscape(ev.DataProductID)
		fmt.Fprintf(&b, "\n<%s|Open in InOrbit>", link)
	}
	return b.String()
}

func humanDuration(d time.Duration) string {
	if d < time.Minute {
		return "under a minute"
	}
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	switch {
	case h >= 48:
		return fmt.Sprintf("%dd %dh", h/24, h%24)
	case h > 0:
		return fmt.Sprintf("%dh %dm", h, m)
	default:
		return fmt.Sprintf("%dm", m)
	}
}

// NotifierFromEnv picks Slack when SLACK_BOT_TOKEN or SLACK_WEBHOOK_URL is set,
// otherwise the log.
func NotifierFromEnv(lg *log.Logger) Notifier {
	token := strings.TrimSpace(os.Getenv("SLACK_BOT_TOKEN"))
	hook := strings.TrimSpace(os.Getenv("SLACK_WEBHOOK_URL"))
	if token == "" && hook == "" {
		return LogNotifier{Log: lg}
	}
	return &SlackNotifier{
		WebhookURL: hook,
		BotToken:   token,
		PublicURL:  strings.TrimSpace(os.Getenv("INORBIT_PUBLIC_URL")),
	}
}
