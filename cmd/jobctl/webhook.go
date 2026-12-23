package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/outbox"
)

// webhook manages the tenant's webhook endpoints through the API.
func (c *client) webhook(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("webhook: expected create, list, get, enable, disable, delete, deliveries or redrive")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "create":
		fs := newFlags("webhook create")
		url := fs.String("url", "", "https URL that receives the events (required)")
		events := fs.String("events", "", "comma-separated event types (job.succeeded, job.failed, job.dead, job.cancelled); empty = all")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if *url == "" {
			return errors.New("webhook create: -url is required")
		}
		body := map[string]any{"url": *url}
		if *events != "" {
			body["events"] = strings.Split(*events, ",")
		}
		res, err := c.do(ctx, "POST", "/webhooks", body)
		if err != nil {
			return err
		}
		fmt.Fprintln(c.out, "# The signing secret is shown only now. Store it.")
		return c.print(res)
	case "list":
		res, err := c.do(ctx, "GET", "/webhooks", nil)
		if err != nil {
			return err
		}
		return c.print(res)
	case "get", "enable", "disable", "delete", "redrive":
		if len(rest) != 1 {
			return fmt.Errorf("webhook %s: expected a webhook id", sub)
		}
		path := "/webhooks/" + rest[0]
		switch sub {
		case "get":
			return c.doPrint(ctx, "GET", path, nil)
		case "delete":
			if _, err := c.do(ctx, "DELETE", path, nil); err != nil {
				return err
			}
			fmt.Fprintln(c.out, "deleted")
			return nil
		case "redrive":
			return c.doPrint(ctx, "POST", path+"/redrive", nil)
		default:
			return c.doPrint(ctx, "PATCH", path, map[string]any{"enabled": sub == "enable"})
		}
	case "deliveries":
		fs := newFlags("webhook deliveries")
		status := fs.String("status", "", "pending | delivered | dead")
		limit := fs.Int("limit", 0, "most rows (1-200)")
		// The id may come before or after the flags (the flag package stops at the first non-flag argument).
		var id string
		if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
			id, rest = rest[0], rest[1:]
		}
		if err := fs.Parse(rest); err != nil {
			return err
		}
		extra := fs.Args()
		if id == "" && len(extra) == 1 {
			id, extra = extra[0], nil
		}
		if id == "" || len(extra) > 0 {
			return errors.New("webhook deliveries: expected a webhook id")
		}
		q := "?"
		if *status != "" {
			q += "status=" + *status + "&"
		}
		if *limit != 0 {
			q += fmt.Sprintf("limit=%d&", *limit)
		}
		return c.doPrint(ctx, "GET", "/webhooks/"+id+"/deliveries"+strings.TrimSuffix(strings.TrimSuffix(q, "&"), "?"), nil)
	}
	return fmt.Errorf("webhook: unknown subcommand %q", sub)
}

func (c *client) doPrint(ctx context.Context, method, path string, body any) error {
	res, err := c.do(ctx, method, path, body)
	if err != nil {
		return err
	}
	return c.print(res)
}

// cmdWebhookSink runs a receiver that verifies signatures and counts events: a stand-in for a tenant's server in demos,
// the smoke test and the chaos run. SINK_SECRET is the endpoint's signing secret.
func cmdWebhookSink(ctx context.Context, args []string, out io.Writer, getenv func(string) string) error {
	fs := newFlags("webhook-sink")
	addr := fs.String("addr", ":9090", "listen address")
	failRate := fs.Float64("fail-rate", 0, "answer 503 to this fraction of deliveries (0 to 1), to exercise retries")
	delay := fs.Duration("delay", 0, "hold every delivery this long before answering (env SINK_DELAY sets the default)")
	if v := getenv("SINK_DELAY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("webhook-sink: SINK_DELAY: %w", err)
		}
		*delay = d
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *failRate < 0 || *failRate > 1 {
		return errors.New("webhook-sink: -fail-rate must be between 0 and 1")
	}
	sink := &outbox.Sink{Secret: getenv("SINK_SECRET"), FailRate: *failRate, Delay: *delay}
	srv := &http.Server{Addr: *addr, Handler: sink.Handler(), ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	fmt.Fprintf(out, "webhook sink listening on %s (signatures %s); GET /stats, GET /ids\n", *addr,
		map[bool]string{true: "verified", false: "NOT verified: set SINK_SECRET"}[sink.Secret != ""])
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return srv.Shutdown(sctx)
	}
}
