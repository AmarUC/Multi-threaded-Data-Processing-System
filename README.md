# Multi-threaded-Data-Processing-System

# Parallel Data Processing (Java and Go)

Two small worker-pool implementations process a shared set of tasks, uppercase each value, and write one result per task to a file. Both programs use three workers and eight inputs. Work is simulated with a short delay.

## Requirements

- Java 17 or later
- Go 1.20 or later

## Run

```powershell
go run ./go
```

```powershell
javac -d java/out java/src/main/java/edu/parallel/DataProcessor.java
java -cp java/out edu.parallel.DataProcessor
```

Pass an optional output path as the first argument. Each run creates or replaces the selected output file in the current directory. The programs log worker lifecycle events and verify the number of completed tasks.

## Design

- Java: `LinkedBlockingQueue.take()` blocks safely instead of racing on an empty queue. A fixed `ExecutorService` runs workers, poison pills end the workers, and a lock protects writes to the shared `BufferedWriter` and result list. Interrupts are restored and I/O failures are logged.
- Go: a task channel distributes work to goroutines; a `sync.WaitGroup` closes the results channel once all workers finish. One collector owns the output file, avoiding concurrent writes. Errors are returned and logged, and `defer` closes the file.

The included report explains the concurrency and error-handling choices and includes sample-run and source-code screenshots.
