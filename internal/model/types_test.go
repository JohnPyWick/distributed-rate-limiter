package model

import "testing"

func TestRuleUpsertRequestValidateAppliesDefaults(t *testing.T) {
	req := RuleUpsertRequest{
		Name:          "demo",
		TenantID:      "tenant-a",
		RouteKey:      "GET:/demo",
		Algorithm:     AlgorithmGCRA,
		Limit:         10,
		WindowSeconds: 60,
		Enabled:       true,
	}

	if err := req.Validate(); err != nil {
		t.Fatalf("Validate() returned error: %v", err)
	}

	if req.Burst != 10 {
		t.Fatalf("expected burst to default to limit, got %d", req.Burst)
	}
	if req.SegmentSeconds != 30 {
		t.Fatalf("expected segment_seconds default, got %d", req.SegmentSeconds)
	}
	if req.RouteClass != RouteClassStrict {
		t.Fatalf("expected strict route class, got %s", req.RouteClass)
	}
	if req.FailureMode != FailureModeFailClosed {
		t.Fatalf("expected fail-closed default, got %s", req.FailureMode)
	}
	if req.AsyncTopic != "rate-limit.throttled" {
		t.Fatalf("unexpected async topic default: %s", req.AsyncTopic)
	}
}
