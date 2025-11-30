import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;
import java.util.logging.*;

// Task representation
class Task {
    private final int id;
    private final String payload;

    public Task(int id, String payload) {
        this.id = id;
        this.payload = payload;
    }

    public int getId() { return id; }
    public String getPayload() { return payload; }

    @Override
    public String toString() {
        return "Task{id=" + id + ", payload='" + payload + "'}";
    }
}

// Thread-safe queue for workers
class TaskQueue {
    private final Queue<Task> queue = new LinkedList<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private boolean finishedProducing = false;

    public void addTask(Task task) {
        lock.lock();
        try {
            queue.add(task);
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    // Returns null when no more tasks will ever come
    public Task getTask() throws InterruptedException {
        lock.lock();
        try {
            while (queue.isEmpty() && !finishedProducing) {
                notEmpty.await();
            }
            if (queue.isEmpty() && finishedProducing) {
                return null;
            }
            return queue.poll();
        } finally {
            lock.unlock();
        }
    }

    public void setFinishedProducing() {
        lock.lock();
        try {
            finishedProducing = true;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }
}

// Worker thread logic
class Worker implements Runnable {
    private static final Random RANDOM = new Random();
    private final int workerId;
    private final TaskQueue queue;
    private final List<String> results;
    private final Logger logger;

    public Worker(int workerId, TaskQueue queue, List<String> results, Logger logger) {
        this.workerId = workerId;
        this.queue = queue;
        this.results = results;
        this.logger = logger;
    }

    @Override
    public void run() {
        logger.info("Worker " + workerId + " started.");

        try {
            while (true) {
                Task task = queue.getTask();
                if (task == null) break;

                simulateWork();

                String output = "Worker " + workerId + " processed "
                        + task + " -> " + task.getPayload().toUpperCase();

                results.add(output);

                logger.info("Worker " + workerId + " completed " + task);
            }
        } catch (InterruptedException e) {
            logger.warning("Worker " + workerId + " interrupted.");
            Thread.currentThread().interrupt();
        }

        logger.info("Worker " + workerId + " finished.");
    }

    private void simulateWork() {
        try {
            Thread.sleep(100 + RANDOM.nextInt(400));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Worker interrupted during work.", e);
        }
    }
}

// Main app controlling the whole system
public class DataProcessingApp {

    private static final int NUM_WORKERS = 4;
    private static final int NUM_TASKS = 20;
    private static final String OUTPUT_FILE = "results.txt";

    public static void main(String[] args) {

        Logger logger = setupLogger();
        TaskQueue queue = new TaskQueue();
        List<String> results = Collections.synchronizedList(new ArrayList<>());
        ExecutorService executor = Executors.newFixedThreadPool(NUM_WORKERS);

        for (int i = 1; i <= NUM_WORKERS; i++) {
            executor.submit(new Worker(i, queue, results, logger));
        }

        for (int i = 1; i <= NUM_TASKS; i++) {
            queue.addTask(new Task(i, "payload-" + i));
        }
        queue.setFinishedProducing();

        executor.shutdown();
        try { executor.awaitTermination(60, TimeUnit.SECONDS); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }

        writeResults(results, OUTPUT_FILE, logger);

        logger.info("System finished.");
    }

    private static Logger setupLogger() {
        Logger logger = Logger.getLogger("DataSystem");
        logger.setUseParentHandlers(false);
        logger.setLevel(Level.INFO);

        ConsoleHandler handler = new ConsoleHandler();
        handler.setLevel(Level.INFO);
        logger.addHandler(handler);
        return logger;
    }

    private static void writeResults(List<String> results, String filename, Logger logger) {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(filename))) {
            for (String line : results) {
                writer.write(line);
                writer.newLine();
            }
        } catch (IOException e) {
            logger.log(Level.SEVERE, "Error writing results file.", e);
        }
    }
}
