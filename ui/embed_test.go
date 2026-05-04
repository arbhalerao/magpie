package ui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHandlerServesPageOrBuildHint(t *testing.T) {
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	body := rec.Body.String()
	switch rec.Code {
	case http.StatusOK:
		if !strings.Contains(body, `<div id="root">`) {
			t.Fatalf("built page has no root element")
		}
	case http.StatusNotFound:
		if !strings.Contains(body, "make ui") {
			t.Fatalf("missing build hint: %q", body)
		}
	default:
		t.Fatalf("status = %d", rec.Code)
	}
}
