package main

import (
	"context"
	"fmt"
	"os"

	examples "github.com/binkynz/pgsim/examples/go"
)

func main() {
	cfg, err := examples.ParseArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(2)
	}

	if err := examples.RunScenario(context.Background(), cfg, os.Getenv("PGSIM_EXAMPLE_SCHEMA")); err != nil {
		fmt.Fprintf(os.Stderr, "%s (%s) failed: %v\n", cfg.Scenario, cfg.Mode, err)
		os.Exit(1)
	}
}
