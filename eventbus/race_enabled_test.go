//go:build race

package eventbus

// raceEnabled reports whether the race detector instruments this test binary.
// It changes allocation counts, so allocation budgets are skipped under it.
const raceEnabled = true
