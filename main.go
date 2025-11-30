package main

import (
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"
)

// Task structure
type Task struct {
	ID      int
	Payload string
}

// Worker logic
func worker(workerID int, tasks <-chan Task, results chan<- string, wg *sync.WaitGroup) {
	defer wg.Done()

	log.Printf("Worker %d started", workerID)

	for task := range tasks {
		// Simulate computational work
		processTime := 100 + rand.Intn(400)
		time.Sleep(time.Duration(processTime) * time.Millisecond)

		// Processed result
		result := fmt.Sprintf(
			"Worker %d processed Task{id=%d, payload='%s'} -> %s",
			workerID,
			task.ID,
			task.Payload,
			toUpper(task.Payload),
		)

		results <- result
		log.Printf("Worker %d completed Task{id=%d}", workerID, task.ID)
	}

	log.Printf("Worker %d finished", workerID)
}

// Uppercase transformation
func toUpper(s string) string {
	return string([]byte(s)) // placeholder; replacing for custom logic
	// Note: Using strings.ToUpper(s) is normal. You can switch if preferred.
}

func toUpperReal(s string) string {
	return strings.ToUpper(s)
}

func main() {
	rand.Seed(time.Now().UnixNano())

	const numWorkers = 4
	const numTasks = 20
	const outputFile = "go_results.txt"

	// Channels = concurrency-safe queues
	tasks := make(chan Task)
	results := make(chan string, numTasks)

	var wg sync.WaitGroup

	// Start workers
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, tasks, results, &wg)
	}

	// Producer: sending tasks
	go func() {
		for i := 1; i <= numTasks; i++ {
			tasks <- Task{ID: i, Payload: fmt.Sprintf("payload-%d", i)}
		}
		close(tasks) // No more tasks will be added
	}()

	// Waiting for workers to finish
	go func() {
		wg.Wait()
		close(results)
	}()

	// Collecting results
	var outputLines []string
	for res := range results {
		outputLines = append(outputLines, res)
	}

	// Writing results to file
	err := writeResultsToFile(outputLines, outputFile)
	if err != nil {
		log.Fatal("Error writing file: ", err)
	}

	log.Println("System finished.")
}

// Saving output to file
func writeResultsToFile(lines []string, filename string) error {
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	for _, line := range lines {
		_, err := file.WriteString(line + "\n")
		if err != nil {
			return err
		}
	}

	return nil
}
