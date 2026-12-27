package main

import (
	"slices"
	"testing"
	"time"
)

func TestSummarizeHitsMissesAndErrors(t *testing.T) {
	samples := []sample{
		{read: true, status: 404, d: time.Second},
		{read: true, status: 200, d: 2 * time.Millisecond},
		{read: true, status: 200, d: 4 * time.Millisecond},
		{read: true, status: 503, d: time.Second},
		{read: true, status: 0, d: time.Second},
		{status: 404, d: time.Second},
		{status: 200, d: 10 * time.Millisecond},
	}
	r := summarize(1, "read", samples, 2*time.Second)
	if r.OK != 2 || r.Misses != 1 || r.Errors != 2 || r.ErrKinds["503"] != 1 || r.ErrKinds["transport"] != 1 {
		t.Fatalf("read counts: %+v", r)
	}
	if r.PerSec != 1 || r.MeanMs != 3 || r.MaxMs != 4 || r.P99Ms != 4 {
		t.Fatalf("misses or errors skewed hit metrics: %+v", r)
	}
	w := summarize(1, "write", samples, 2*time.Second)
	if w.OK != 1 || w.Misses != 0 || w.Errors != 1 || w.ErrKinds["404"] != 1 || w.MeanMs != 10 {
		t.Fatalf("write metrics: %+v", w)
	}
	m := summarize(1, "read", samples[:1], time.Second)
	if m.Misses != 1 || m.OK != 0 || m.Errors != 0 || m.PerSec != 0 || m.MeanMs != 0 {
		t.Fatalf("all misses: %+v", m)
	}
}

func TestParseNodes(t *testing.T) {
	want := []string{"http://localhost:8001", "https://[::1]:8002"}
	if got, err := parseNodes("http://localhost:8001/, https://[::1]:8002"); err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %v, %v", got, err)
	}
	for _, bad := range []string{"", "localhost:8001", "ftp://n1", "http://:8001", "http://n1:bad", "http://n1,", "http://n1?key=x", "http://n1/%zz"} {
		if _, err := parseNodes(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
