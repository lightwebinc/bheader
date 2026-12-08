package source

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// What a source failed with is shown to every caller of /v1/sources: it
// names the source's host and nothing else of its URL.
func TestAnErrorNeverCarriesTheURL(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	secret := "s3cret-token"
	at := strings.Replace(srv.URL, "http://", "http://user:"+secret+"@", 1) + "/" + secret + "/tip?key=" + secret
	c := &http.Client{Timeout: 2 * time.Second}

	_, err := get(context.Background(), c, at, 1024)
	if err == nil || strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "status 404") {
		t.Fatalf("a refused request: %v", err)
	}
	srv.Close()
	_, err = get(context.Background(), c, at, 1024)
	if err == nil || strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), strings.TrimPrefix(srv.URL, "http://")) {
		t.Fatalf("a failed request names the host and nothing else: %v", err)
	}
	if host("::not a url") != "the source" {
		t.Fatal("a URL that does not parse names nothing")
	}
}
