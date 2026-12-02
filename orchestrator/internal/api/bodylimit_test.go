package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Request bodies are bounded: an oversized one is refused with 413 before it
// is read into memory, on every route that takes a body.
func TestOversizedBodiesRefused(t *testing.T) {
	srv, _, _ := hostNetworkServer(t)
	huge := `{"installConfigOverrides":"` + strings.Repeat("a", maxRequestBody) + `"}`
	for _, path := range []string{"/api/v1/clusters", "/api/v1/clusters/preview-config", "/api/v1/quick-clusters"} {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(huge)))
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%s: got %d %s, want 413", path, rec.Code, rec.Body.String())
		}
	}
}

// A large but legitimate body (install-config overrides with a CA bundle,
// pull secret, SSH keys) is still accepted.
func TestLargeLegitimateBodyAccepted(t *testing.T) {
	srv, _, _ := hostNetworkServer(t)
	body := `{"clusterName":"c1","installConfigOverrides":"` + strings.Repeat("a", 256<<10) + `"}`
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/clusters/preview-config", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d %s", rec.Code, rec.Body.String())
	}
}
