package demo

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestRateLimiterDemoEngine(t *testing.T) {
	eng := NewEngine()
	raw := eng.DispatchJSON(`{"action":"boundary_demo","algorithm":"sliding-counter","limit":4,"window_ms":1000}`)
	var res Response
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if res.Metrics.RejectedTotal == 0 {
		t.Fatalf("expected sliding-counter boundary burst rejections, got %+v", res.Metrics)
	}

	var buf bytes.Buffer
	if err := RunCLI(&buf); err != nil {
		t.Fatalf("RunCLI: %v", err)
	}
	if !strings.Contains(buf.String(), "Sliding Window Counter Boundary Defense") {
		t.Fatalf("unexpected CLI output")
	}
}
