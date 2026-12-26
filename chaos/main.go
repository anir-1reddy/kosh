package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	seed := flag.Int64("seed", 1, "first seed to run")
	count := flag.Int("seeds", 1, "number of consecutive seeds")
	flag.Parse()
	if *count < 1 {
		fmt.Fprintln(os.Stderr, "seeds must be positive")
		os.Exit(2)
	}
	passed := 0
	for i := 0; i < *count; i++ {
		current := *seed + int64(i)
		events, err := run(current)
		if err != nil {
			fmt.Printf("FAIL seed=%d: %v\n", current, err)
			for _, event := range events {
				fmt.Println(" ", event)
			}
			fmt.Printf("Summary: %d/%d passed\n", passed, i+1)
			os.Exit(1)
		}
		passed++
		fmt.Printf("PASS seed=%d\n", current)
	}
	fmt.Printf("Summary: %d/%d passed\n", passed, *count)
}
