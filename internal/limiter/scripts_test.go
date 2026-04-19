package limiter

import (
	"strings"
	"testing"

	"github.com/wick/showcase-rate-limiter/internal/model"
)

func TestEmbeddedScriptsExistForAllAlgorithms(t *testing.T) {
	scripts := map[model.Algorithm]string{
		model.AlgorithmFixedWindow:        fixedWindowLua,
		model.AlgorithmSlidingWindowLog:   slidingWindowLogLua,
		model.AlgorithmSlidingWindowCount: slidingWindowCounterLua,
		model.AlgorithmTokenBucket:        tokenBucketLua,
		model.AlgorithmGCRA:               gcraLua,
	}

	for algorithm, script := range scripts {
		if strings.TrimSpace(script) == "" {
			t.Fatalf("script missing for %s", algorithm)
		}
		if !strings.Contains(script, "TIME") {
			t.Fatalf("script for %s does not use Redis TIME", algorithm)
		}
	}
}
