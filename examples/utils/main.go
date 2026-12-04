package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
)

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}

// run executes every example in order. The last one waits for SIGINT, SIGTERM
// or ctx cancellation, so tests pass an already canceled context.
func run(ctx context.Context, w io.Writer) error {
	fmt.Fprintln(w, "=== Utils Module Examples ===")
	if err := runCryptExample(w); err != nil {
		return err
	}
	if err := runStringExample(w); err != nil {
		return err
	}
	runContextExample(w)
	runSliceExample(w)
	return runGracefulExample(ctx, w)
}
