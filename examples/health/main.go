package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"
)

const usage = "stacks, checkers, diagnostics, or probes"

func main() {
	demo := flag.String("demo", "stacks", "demo to run: "+usage)
	stack := flag.String("stack", "nethttp", "HTTP stack for -demo=stacks: nethttp, fiber, gin, or echo")
	addr := flag.String("addr", "127.0.0.1:3000", "listen address for server demos")
	adminAddr := flag.String("admin-addr", "127.0.0.1:3001", "loopback listen address for the -demo=diagnostics admin endpoint")
	stopAfter := flag.Duration("stop-after", 0, "stop a server demo after this duration; zero waits for a signal")
	flag.Parse()

	if *stopAfter < 0 {
		fail(fmt.Errorf("stop-after must not be negative"))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if *stopAfter > 0 {
		timer := time.AfterFunc(*stopAfter, cancel)
		defer timer.Stop()
	}

	var err error
	switch *demo {
	case "stacks":
		err = runStacks(ctx, *stack, *addr)
	case "checkers":
		_, _, err = runCheckers(ctx, os.Stdout)
	case "diagnostics":
		err = runDiagnostics(ctx, *addr, *adminAddr)
	case "probes":
		_, err = runProbes(ctx, os.Stdout)
	default:
		err = fmt.Errorf("unknown demo %q (use %s)", *demo, usage)
	}
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	_, _ = fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
