package omniclient

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestScanResponse(t *testing.T) {
	const empty = `{"success":true,"data":[],"error":null}`
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		wantError bool
	}{
		{"empty", 200, empty, false},
		{"too large", 422, `{"success":false,"data":null,"error":"scan response too large"}`, true},
		{"status contradicts success", 500, empty, true},
		{"partial content", 206, empty, true},
		{"missing rows", 200, `{"success":true,"data":null}`, true},
		{"contradictory envelope", 200, `{"success":true,"data":[],"error":"failed"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.RequestURI != "/scan?start=a%26b&end=z%2B%23&limit=0" {
					t.Errorf("unexpected scan URL %q", r.RequestURI)
				}
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			rows, err := New(server.URL).Scan(context.Background(), "a&b", "z+#", 0)
			if (err != nil) != tc.wantError || (!tc.wantError && rows == nil) {
				t.Fatalf("rows = %v, error = %v", rows, err)
			}
		})
	}
}
