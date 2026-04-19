package limiter

import _ "embed"

var (
	//go:embed lua/fixed_window.lua
	fixedWindowLua string

	//go:embed lua/sliding_window_log.lua
	slidingWindowLogLua string

	//go:embed lua/sliding_window_counter.lua
	slidingWindowCounterLua string

	//go:embed lua/token_bucket.lua
	tokenBucketLua string

	//go:embed lua/gcra.lua
	gcraLua string
)
