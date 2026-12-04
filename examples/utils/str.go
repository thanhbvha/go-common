package main

import (
	"errors"
	"fmt"
	"io"

	"github.com/thanhbvha/go-common/v2/utils/str"
)

func runStringExample(w io.Writer) error {
	fmt.Fprintln(w, "\n--- Strings ---")
	id, err := str.Random(16)
	if err != nil {
		return fmt.Errorf("generate reference ID: %w", err)
	}
	empty, err := str.Random(0)
	if err != nil {
		return fmt.Errorf("generate empty string: %w", err)
	}
	if _, err := str.Random(-1); !errors.Is(err, str.ErrInvalidLength) {
		return fmt.Errorf("negative length must be rejected, got %v", err)
	}
	fmt.Fprintf(w, "Random reference ID: %s (%d chars, alphanumeric, crypto/rand)\n", id, len(id))
	fmt.Fprintf(w, "Random(0) = %q; Random(-1) returns ErrInvalidLength\n", empty)
	fmt.Fprintf(w, "Slug: %s\n", str.Slugify("Xin chào Việt Nam 2026!"))
	return nil
}
