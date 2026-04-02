package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arbhalerao/magpie/swim"
	"github.com/arbhalerao/magpie/transport"
)

func TestMembersEndpoint(t *testing.T) {
	tr, err := transport.NewNetwork(1).Listen("10.0.0.1:7946")
	if err != nil {
		t.Fatal(err)
	}
	node := swim.New(swim.DefaultConfig("n1"), tr)

	rec := httptest.NewRecorder()
	api(node).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/members", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var got []memberView
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != "n1" || got[0].Addr != "10.0.0.1:7946" || got[0].State != "alive" {
		t.Fatalf("members = %+v", got)
	}
}

func TestDefaultAdvertiseKeepsExplicitHost(t *testing.T) {
	got, err := defaultAdvertise("10.0.0.5:7946")
	if err != nil || got != "10.0.0.5:7946" {
		t.Fatalf("got %q, %v", got, err)
	}
}
