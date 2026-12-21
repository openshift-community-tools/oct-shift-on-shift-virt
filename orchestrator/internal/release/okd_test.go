package release

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeQuay serves Quay's tag API for okd/scos-release, two pages per minor.
func fakeQuay(t *testing.T, calls *int) *httptest.Server {
	t.Helper()
	tags := []quayTag{
		{"5.0.0-okd-scos.9", "sha256:09", false}, {"5.0.0-okd-scos.10", "sha256:10", false},
		{"5.0.0-okd-scos.ec.4", "sha256:e4", false}, {"5.0.0-okd-scos.2", "sha256:02", false},
		{"4.22.0-okd-scos.10", "sha256:422", false}, {"4.22.0-okd-scos.8", "sha256:multi", true},
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*calls++
		if r.URL.Path != "/repository/okd/scos-release/tag/" {
			http.NotFound(w, r)
			return
		}
		prefix := strings.TrimPrefix(r.URL.Query().Get("filter_tag_name"), "like:")
		var match []quayTag
		for _, tg := range tags {
			if strings.HasPrefix(tg.Name, prefix) {
				match = append(match, tg)
			}
		}
		page := r.URL.Query().Get("page")
		half := len(match) / 2
		body := map[string]any{"tags": match[:half], "has_additional": true}
		if page == "2" {
			body = map[string]any{"tags": match[half:], "has_additional": false}
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
}

func okdResolver(srv *httptest.Server) *Resolver {
	return &Resolver{HTTP: srv.Client(), TTL: time.Minute, OKDRepo: DefaultOKDRepo, QuayAPI: srv.URL}
}

func TestResolveOKDMinorPicksNewestGAAcrossPages(t *testing.T) {
	calls := 0
	srv := fakeQuay(t, &calls)
	defer srv.Close()
	r := okdResolver(srv)
	rel, err := r.ResolveFor(context.Background(), OKD, "5.0")
	if err != nil {
		t.Fatal(err)
	}
	// .10 beats .9 numerically; the early candidate ec.4 is never picked.
	if rel.Version != "5.0.0-okd-scos.10" || rel.Image != "quay.io/okd/scos-release@sha256:10" {
		t.Fatalf("got %+v", rel)
	}
	if calls != 2 {
		t.Fatalf("want 2 pages fetched, got %d", calls)
	}
	if _, err := r.ResolveFor(context.Background(), OKD, "5.0.0-okd-scos.2"); err != nil || calls != 2 {
		t.Fatalf("second lookup of the minor must come from the cache (err %v, calls %d)", err, calls)
	}
}

func TestResolveOKDExactAndMissing(t *testing.T) {
	calls := 0
	srv := fakeQuay(t, &calls)
	defer srv.Close()
	r := okdResolver(srv)
	rel, err := r.ResolveFor(context.Background(), OKD, "4.22.0-okd-scos.10")
	if err != nil || rel.Image != "quay.io/okd/scos-release@sha256:422" {
		t.Fatalf("got %+v, %v", rel, err)
	}
	if _, err := r.ResolveFor(context.Background(), OKD, "4.22.0-okd-scos.99"); err == nil || !strings.Contains(err.Error(), "not a published release") {
		t.Fatalf("want not published, got %v", err)
	}
}

func TestResolveOKDRefusesNonQuayRepo(t *testing.T) {
	r := &Resolver{HTTP: http.DefaultClient, TTL: time.Minute, OKDRepo: "registry.example.com/okd/scos-release", QuayAPI: "http://127.0.0.1:1"}
	if _, err := r.ResolveFor(context.Background(), OKD, "5.0"); err == nil || !strings.Contains(err.Error(), "quay.io") {
		t.Fatalf("want quay.io error, got %v", err)
	}
}

func TestSupportedFor(t *testing.T) {
	for _, c := range []struct {
		d  Distribution
		v  string
		ok bool
	}{
		{OpenShift, "4.22", true},
		{OpenShift, "4.22.14", true},
		{OpenShift, "5.0.0-okd-scos.10", false}, // an OKD release under OpenShift
		{OKD, "5.0", true},
		{OKD, "4.22.0-okd-scos.10", true},
		{OKD, "5.1.0-okd-scos.ec.4", false}, // 5.1 not supported
		{OKD, "4.22.14", false},             // an OpenShift release name under OKD
		{OKD, "4.21", false},
	} {
		err := SupportedFor(c.d, c.v)
		if (err == nil) != c.ok {
			t.Errorf("SupportedFor(%s, %q) = %v, want ok=%v", c.d, c.v, err, c.ok)
		}
	}
}

func TestParseDistribution(t *testing.T) {
	for in, want := range map[string]Distribution{"": OpenShift, "OpenShift": OpenShift, "OKD": OKD, " OKD ": OKD} {
		got, err := ParseDistribution(in)
		if err != nil || got != want {
			t.Errorf("ParseDistribution(%q) = %q, %v", in, got, err)
		}
	}
	if _, err := ParseDistribution("okd"); err == nil {
		t.Error("lowercase okd must be refused (the CRD enum is case-sensitive)")
	}
}

// Older OKD 4.22 tags are multi-arch manifest lists: refused when asked for
// by name, never picked for a minor.
func TestResolveOKDRefusesManifestLists(t *testing.T) {
	calls := 0
	srv := fakeQuay(t, &calls)
	defer srv.Close()
	r := okdResolver(srv)
	if _, err := r.ResolveFor(context.Background(), OKD, "4.22.0-okd-scos.8"); err == nil || !strings.Contains(err.Error(), "multi-architecture") {
		t.Fatalf("want multi-architecture refusal, got %v", err)
	}
	if rel, err := r.ResolveFor(context.Background(), OKD, "4.22"); err != nil || rel.Version != "4.22.0-okd-scos.10" {
		t.Fatalf("minor must pick the single-arch .10, got %+v %v", rel, err)
	}
}
