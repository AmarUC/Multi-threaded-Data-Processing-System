// Command dataproc demonstrates a channel-based parallel data-processing pipeline.
package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

type result struct {
	worker int
	input  string
	value  string
}

func worker(id int, tasks <-chan string, results chan<- result, wg *sync.WaitGroup) {
	defer wg.Done()
	log.Printf("worker %d started", id)
	for task := range tasks {
		time.Sleep(120 * time.Millisecond) // Simulated work.
		value := strings.ToUpper(task)
		results <- result{worker: id, input: task, value: value}
		log.Printf("worker %d completed: %s -> %s", id, task, value)
	}
	log.Printf("worker %d stopped", id)
}

func run(outputPath string) error {
	inputs := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel"}
	const workerCount = 3
	file, err := os.Create(outputPath)
	if err != nil {
		return fmt.Errorf("create output file %q: %w", outputPath, err)
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			log.Printf("close output file: %v", closeErr)
		}
	}()

	tasks := make(chan string)
	results := make(chan result)
	var wg sync.WaitGroup

	for id := 1; id <= workerCount; id++ {
		wg.Add(1)
		go worker(id, tasks, results, &wg)
	}
	go func() {
		defer close(tasks)
		for _, task := range inputs {
			tasks <- task
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	writer := bufio.NewWriter(file)
	completed := 0
	var writeErr error
	for item := range results {
		completed++
		if writeErr == nil {
			if _, err := fmt.Fprintln(writer, item.value); err != nil {
				writeErr = fmt.Errorf("write result for %q: %w", item.input, err)
			}
		}
	}
	if writeErr != nil {
		return writeErr
	}
	if err := writer.Flush(); err != nil {
		return fmt.Errorf("flush output file: %w", err)
	}
	if completed != len(inputs) {
		return fmt.Errorf("processed %d tasks; expected %d", completed, len(inputs))
	}
	log.Printf("completed %d tasks; results saved to %s", completed, outputPath)
	return nil
}

func main() {
	outputPath := "results-go.txt"
	if len(os.Args) > 1 {
		outputPath = os.Args[1]
	}
	if err := run(outputPath); err != nil {
		log.Printf("processing failed: %v", err)
		os.Exit(1)
	}
}
