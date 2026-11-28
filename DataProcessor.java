package edu.parallel;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/** A bounded worker pool that consumes tasks and writes one result per task. */
public final class DataProcessor {
    private static final Logger LOG = Logger.getLogger(DataProcessor.class.getName());
    private static final String STOP = "__STOP__";

    private DataProcessor() { }

    /** LinkedBlockingQueue provides the synchronization and blocking semantics for queue access. */
    static final class TaskQueue {
        private final BlockingQueue<String> tasks = new LinkedBlockingQueue<>();
        void addTask(String task) { tasks.add(task); }
        String getTask() throws InterruptedException { return tasks.take(); }
    }

    private static String process(String task) throws InterruptedException {
        Thread.sleep(120); // Simulated CPU or I/O work.
        return task.toUpperCase(java.util.Locale.ROOT);
    }

    private static final class Worker implements Runnable {
        private final int id;
        private final TaskQueue queue;
        private final BufferedWriter writer;
        private final Object writerLock;
        private final List<String> results;

        Worker(int id, TaskQueue queue, BufferedWriter writer, Object writerLock, List<String> results) {
            this.id = id;
            this.queue = queue;
            this.writer = writer;
            this.writerLock = writerLock;
            this.results = results;
        }

        @Override public void run() {
            LOG.info(() -> "Worker " + id + " started");
            try {
                while (true) {
                    String task = queue.getTask();
                    if (STOP.equals(task)) break;
                    String result = process(task);
                    synchronized (writerLock) {
                        writer.write(result);
                        writer.newLine();
                        writer.flush();
                        results.add(result);
                    }
                    LOG.info(() -> "Worker " + id + " completed: " + task + " -> " + result);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOG.log(Level.WARNING, "Worker " + id + " interrupted; shutting down", e);
            } catch (IOException e) {
                LOG.log(Level.SEVERE, "Worker " + id + " could not write a result", e);
            } catch (RuntimeException e) {
                LOG.log(Level.SEVERE, "Worker " + id + " failed while accessing the task queue", e);
            }
            LOG.info(() -> "Worker " + id + " stopped");
        }
    }

    public static void main(String[] args) {
        int workerCount = 3;
        List<String> input = List.of("alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel");
        Path output = Path.of(args.length == 0 ? "results-java.txt" : args[0]);
        TaskQueue queue = new TaskQueue();
        input.forEach(queue::addTask);
        for (int i = 0; i < workerCount; i++) queue.addTask(STOP);

        List<String> results = new ArrayList<>();
        Object writerLock = new Object();
        ExecutorService pool = Executors.newFixedThreadPool(workerCount);
        try (BufferedWriter writer = Files.newBufferedWriter(output, StandardCharsets.UTF_8)) {
            for (int i = 1; i <= workerCount; i++)
                pool.submit(new Worker(i, queue, writer, writerLock, results));
            pool.shutdown();
            if (!pool.awaitTermination(30, TimeUnit.SECONDS)) {
                LOG.severe("Workers did not finish before the timeout");
                pool.shutdownNow();
            }
            if (results.size() != input.size())
                LOG.severe("Expected " + input.size() + " results but wrote " + results.size());
            else
                LOG.info("Completed " + results.size() + " tasks; results saved to " + output.toAbsolutePath());
        } catch (IOException e) {
            LOG.log(Level.SEVERE, "Could not open or close output file " + output, e);
            pool.shutdownNow();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.log(Level.SEVERE, "Main thread interrupted while awaiting workers", e);
            pool.shutdownNow();
        }
    }
}
