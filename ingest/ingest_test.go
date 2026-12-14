package ingest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Striv11/funnelcake/columnar"
	"github.com/Striv11/funnelcake/store"
)

type memSink struct{ evs []columnar.Event }

func (m *memSink) Append(e []columnar.Event) error { m.evs = append(m.evs, e...); return nil }

var t0 = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

func post(h http.Handler, body, ip string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/events", strings.NewReader(body))
	r.RemoteAddr = ip + ":1234"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestAccepts(t *testing.T) {
	s := &memSink{}
	h := Handler(s, Config{Now: func() time.Time { return t0 }})
	w := post(h, `{"events":[{"name":"signup","user":"u1","props":{"plan":"pro"}},{"name":"view","user":"u2","time":1790000000000}]}`, "1.1.1.1")
	if w.Code != 202 || len(s.evs) != 2 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body)
	}
	if s.evs[0].Time != t0.UnixMilli() || s.evs[1].Time != 1790000000000 {
		t.Fatalf("times: %+v", s.evs)
	}
}

func TestValidation(t *testing.T) {
	long := strings.Repeat("a", 65)
	future := t0.Add(time.Hour).UnixMilli()
	old := t0.Add(-2 * 365 * 24 * time.Hour).UnixMilli()
	cases := map[string]string{
		"empty":      `{"events":[]}`,
		"badjson":    `{"events":`,
		"noname":     `{"events":[{"user":"u"}]}`,
		"badname":    `{"events":[{"name":"a/b","user":"u"}]}`,
		"longname":   fmt.Sprintf(`{"events":[{"name":"%s","user":"u"}]}`, long),
		"nouser":     `{"events":[{"name":"x"}]}`,
		"future":     fmt.Sprintf(`{"events":[{"name":"x","user":"u","time":%d}]}`, future),
		"old":        fmt.Sprintf(`{"events":[{"name":"x","user":"u","time":%d}]}`, old),
		"badpropkey": `{"events":[{"name":"x","user":"u","props":{"":"v"}}]}`,
		"bigprop":    fmt.Sprintf(`{"events":[{"name":"x","user":"u","props":{"k":"%s"}}]}`, strings.Repeat("v", 300)),
	}
	for name, body := range cases {
		s := &memSink{}
		h := Handler(s, Config{Now: func() time.Time { return t0 }})
		w := post(h, body, "1.1.1.1")
		if w.Code != 400 || len(s.evs) != 0 {
			t.Errorf("%s: code=%d stored=%d", name, w.Code, len(s.evs))
		}
		if !strings.Contains(w.Body.String(), "error") {
			t.Errorf("%s: no reason in body", name)
		}
	}
}

func TestBatchAndBodyLimits(t *testing.T) {
	h := Handler(&memSink{}, Config{Now: func() time.Time { return t0 }})
	var sb strings.Builder
	sb.WriteString(`{"events":[`)
	for i := 0; i <= MaxBatch; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(`{"name":"x","user":"u"}`)
	}
	sb.WriteString(`]}`)
	if w := post(h, sb.String(), "1.1.1.1"); w.Code != 400 {
		t.Errorf("batch: %d", w.Code)
	}
	huge := `{"events":[{"name":"x","user":"` + strings.Repeat("u", MaxBodyBytes) + `"}]}`
	if w := post(h, huge, "1.1.1.1"); w.Code != 413 {
		t.Errorf("body: %d", w.Code)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	h := Handler(&memSink{}, Config{})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/v1/events", nil))
	if w.Code != 405 {
		t.Fatal(w.Code)
	}
}

func TestRateLimit(t *testing.T) {
	now := t0
	h := Handler(&memSink{}, Config{Now: func() time.Time { return now }, Rate: 1, Burst: 3})
	body := `{"events":[{"name":"x","user":"u"}]}`
	for i := 0; i < 3; i++ {
		if w := post(h, body, "9.9.9.9"); w.Code != 202 {
			t.Fatalf("req %d: %d", i, w.Code)
		}
	}
	if w := post(h, body, "9.9.9.9"); w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 429, got %d", w.Code)
	}
	if w := post(h, body, "8.8.8.8"); w.Code != 202 {
		t.Fatal("other IP should not be limited")
	}
	now = now.Add(2 * time.Second)
	if w := post(h, body, "9.9.9.9"); w.Code != 202 {
		t.Fatalf("bucket should refill: %d", w.Code)
	}
}

func TestEndToEndWithStoreSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir, 1000)
	if err != nil {
		t.Fatal(err)
	}
	h := Handler(st, Config{})
	if w := post(h, `{"events":[{"name":"a","user":"u1"},{"name":"b","user":"u1"}]}`, "1.1.1.1"); w.Code != 202 {
		t.Fatal(w.Code, w.Body)
	}
	// "kill -9": reopen without closing
	st2, err := store.Open(dir, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(st2.Buffered()); n != 2 {
		t.Fatalf("lost events: %d", n)
	}
}
