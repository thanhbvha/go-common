package main

import (
	"fmt"
	"io"
	"slices"

	utilslice "github.com/thanhbvha/go-common/v2/utils/slice"
)

func runSliceExample(w io.Writer) {
	fmt.Fprintln(w, "\n--- Slices ---")
	unique := utilslice.Unique([]int{1, 2, 2, 3, 4, 4, 5})
	even := utilslice.Filter(unique, func(value int) bool { return value%2 == 0 })
	labels := utilslice.Map(even, func(value int) string { return fmt.Sprintf("Num-%d", value) })
	// Contains, Index, Sort and similar helpers come from the standard library `slices` package.
	fmt.Fprintf(w, "Unique: %v; contains 3: %v; even: %v; labels: %v\n", unique, slices.Contains(unique, 3), even, labels)

	// Each helper returns a new slice and leaves the input unchanged. A nil input gives a nil result.
	var none []int
	fmt.Fprintf(w, "Nil input: Unique=%v Filter=%v Map=%v\n",
		utilslice.Unique(none) == nil,
		utilslice.Filter(none, func(int) bool { return true }) == nil,
		utilslice.Map(none, func(v int) int { return v }) == nil)

	// A non-nil empty input stays empty but non-nil.
	filtered := utilslice.Filter([]string{"a", "b"}, func(string) bool { return false })
	fmt.Fprintf(w, "Filter with no match: len=%d nil=%v\n", len(filtered), filtered == nil)
}
