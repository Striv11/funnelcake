// Package ingest implements the HTTP ingest API: POST /v1/events.
package ingest

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Striv11/funnelcake/columnar"
)

// Limits applied to every request.
const (
	MaxBodyBytes  = 1 << 20
	MaxBatch      = 500
	MaxNameLen    = 64
	MaxUserLen    = 128
	MaxProps      = 20
	MaxPropKeyLen = 32
	MaxPropValLen = 256
)

var nameRe = regexp.MustCompile(`^[A-Za-z0-9_.:\- ]+$`)

// Sink receives validated events.
type Sink interface{ Append([]columnar.Event) error }

// Config tunes the handler. Zero values get sensible defaults.
type Config struct {
	Now       func() time.Time
	Rate      float64       // tokens per second per IP
	Burst     float64       // bucket size
	MaxFuture time.Duration // allowed clock skew into the future
	MaxAge    time.Duration // oldest accepted event
}

type inEvent struct {
	Time  *int64            `json:"time"`
	Name  string            `json:"name"`
	User  string            `json:"user"`
	Props map[string]string `json:"props"`
}

// Handler returns the ingest handler.
func Handler(sink Sink, cfg Config) http.Handler {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Rate == 0 {
		cfg.Rate = 20
	}
	if cfg.Burst == 0 {
		cfg.Burst = 40
	}
	if cfg.MaxFuture == 0 {
		cfg.MaxFuture = 5 * time.Minute
	}
	if cfg.MaxAge == 0 {
		cfg.MaxAge = 365 * 24 * time.Hour
	}
	lim := newLimiter(cfg.Rate, cfg.Burst, cfg.Now)
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/events", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			writeJSON(w, 405, map[string]any{"error": "method not allowed"})
			return
		}
		if !lim.allow(clientIP(r)) {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, 429, map[string]any{"error": "rate limit exceeded"})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
		var body struct {
			Events []inEvent `json:"events"`
		}
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&body); err != nil {
			var mbe *http.MaxBytesError
			if errors.As(err, &mbe) {
				writeJSON(w, 413, map[string]any{"error": "body too large"})
				return
			}
			writeJSON(w, 400, map[string]any{"error": "invalid JSON: " + err.Error()})
			return
		}
		evs, problems := validate(body.Events, cfg)
		if len(problems) > 0 {
			writeJSON(w, 400, map[string]any{"error": "validation failed", "problems": problems})
			return
		}
		if err := sink.Append(evs); err != nil {
			writeJSON(w, 500, map[string]any{"error": "storage failure"})
			return
		}
		writeJSON(w, 202, map[string]any{"accepted": len(evs)})
	})
	return mux
}

func validate(in []inEvent, cfg Config) ([]columnar.Event, []string) {
	var problems []string
	add := func(i int, f string, a ...any) {
		if len(problems) < 20 {
			problems = append(problems, fmt.Sprintf("events[%d]: ", i)+fmt.Sprintf(f, a...))
		}
	}
	if len(in) == 0 {
		return nil, []string{"events must be a non-empty array"}
	}
	if len(in) > MaxBatch {
		return nil, []string{fmt.Sprintf("batch of %d exceeds maximum of %d", len(in), MaxBatch)}
	}
	now := cfg.Now()
	hi := now.Add(cfg.MaxFuture).UnixMilli()
	lo := now.Add(-cfg.MaxAge).UnixMilli()
	out := make([]columnar.Event, 0, len(in))
	for i, e := range in {
		switch {
		case e.Name == "":
			add(i, "name is required")
		case len(e.Name) > MaxNameLen:
			add(i, "name longer than %d bytes", MaxNameLen)
		case !nameRe.MatchString(e.Name):
			add(i, "name may only contain letters, digits and _ . : - space")
		}
		switch {
		case e.User == "":
			add(i, "user is required")
		case len(e.User) > MaxUserLen || !utf8.ValidString(e.User):
			add(i, "user must be valid UTF-8 of at most %d bytes", MaxUserLen)
		}
		t := now.UnixMilli()
		if e.Time != nil {
			t = *e.Time
			if t > hi {
				add(i, "time is too far in the future")
			} else if t < lo {
				add(i, "time is too old")
			}
		}
		if len(e.Props) > MaxProps {
			add(i, "more than %d props", MaxProps)
		}
		for k, v := range e.Props {
			if k == "" || len(k) > MaxPropKeyLen || !nameRe.MatchString(k) {
				add(i, "invalid prop key %q", k)
			}
			if len(v) > MaxPropValLen || !utf8.ValidString(v) {
				add(i, "prop %q value invalid or longer than %d bytes", k, MaxPropValLen)
			}
		}
		out = append(out, columnar.Event{Time: t, Name: e.Name, User: e.User, Props: e.Props})
	}
	return out, problems
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

type bucket struct {
	tokens float64
	last   time.Time
}

type limiter struct {
	mu          sync.Mutex
	rate, burst float64
	now         func() time.Time
	m           map[string]*bucket
}

func newLimiter(rate, burst float64, now func() time.Time) *limiter {
	return &limiter{rate: rate, burst: burst, now: now, m: map[string]*bucket{}}
}

func (l *limiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	t := l.now()
	b, ok := l.m[key]
	if !ok {
		if len(l.m) > 10000 { // bound memory: drop buckets that have refilled
			for k, v := range l.m {
				if t.Sub(v.last).Seconds()*l.rate >= l.burst {
					delete(l.m, k)
				}
			}
		}
		b = &bucket{tokens: l.burst, last: t}
		l.m[key] = b
	}
	b.tokens += t.Sub(b.last).Seconds() * l.rate
	if b.tokens > l.burst {
		b.tokens = l.burst
	}
	b.last = t
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
