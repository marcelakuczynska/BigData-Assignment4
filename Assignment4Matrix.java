import java.io.BufferedWriter;
import java.io.Serializable;
import java.lang.management.ManagementFactory;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.rmi.Remote;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class Assignment4Matrix {
    static final int[] SIZES = {128, 256, 384, 512, 768};
    static final int[] WORKERS = {1, 2, 4};
    static final int PARALLEL_THREADS = 4;
    static final int WARMUPS = 2;
    static final int REPETITIONS = 5;
    static final long BASE_SEED = 20261128L;
    static final long ARRAY_BUDGET = 256L * 1024 * 1024;
    static final double MAX_RUN_MS = 30000;
    static volatile long consumed;

    public interface Worker extends Remote {
        Answer multiply(long[][] rowsA, long[][] b) throws RemoteException;
        void stop() throws RemoteException;
    }

    public static class Answer implements Serializable {
        private static final long serialVersionUID = 1L;
        public long[][] rows;
        public long computeNs;
        public long heapUsedBytes;

        Answer(long[][] rows, long computeNs, long heapUsedBytes) {
            this.rows = rows;
            this.computeNs = computeNs;
            this.heapUsedBytes = heapUsedBytes;
        }
    }

    public static class WorkerImpl extends UnicastRemoteObject implements Worker {
        private static final long serialVersionUID = 1L;

        WorkerImpl() throws RemoteException {
            super(0);
        }

        @Override
        public Answer multiply(long[][] rowsA, long[][] b) {
            long start = System.nanoTime();
            long[][] result = multiplyRows(rowsA, b);
            long elapsed = System.nanoTime() - start;
            long heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
            return new Answer(result, elapsed, heap);
        }

        @Override
        public void stop() {
            new Thread(() -> System.exit(0), "exit-worker").start();
        }
    }

    static long[][] generate(int n, Random random) {
        long[][] a = new long[n][n];
        for (int i = 0; i < n; i++) {
            for (int j = 0; j < n; j++) {
                a[i][j] = random.nextInt(10);
            }
        }
        return a;
    }

    static long[][] basicSequential(long[][] a, long[][] b) {
        int n = a.length;
        long[][] c = new long[n][n];
        for (int i = 0; i < n; i++) {
            for (int j = 0; j < n; j++) {
                for (int k = 0; k < n; k++) {
                    c[i][j] += a[i][k] * b[k][j];
                }
            }
        }
        return c;
    }

    static void calculateRows(long[][] a, long[][] b, long[][] c, int from, int to) {
        int n = a.length;
        for (int i = from; i < to; i++) {
            for (int k = 0; k < n; k++) {
                long x = a[i][k];
                for (int j = 0; j < n; j++) {
                    c[i][j] += x * b[k][j];
                }
            }
        }
    }

    static long[][] multiplyRows(long[][] rowsA, long[][] b) {
        int n = b.length;
        long[][] result = new long[rowsA.length][n];
        for (int i = 0; i < rowsA.length; i++) {
            for (int k = 0; k < n; k++) {
                long x = rowsA[i][k];
                for (int j = 0; j < n; j++) {
                    result[i][j] += x * b[k][j];
                }
            }
        }
        return result;
    }

    static long[][] parallel(long[][] a, long[][] b, ThreadPoolExecutor pool) throws Exception {
        int n = a.length;
        long[][] c = new long[n][n];
        List<Future<?>> tasks = new ArrayList<>();
        for (int t = 0; t < PARALLEL_THREADS; t++) {
            int from = t * n / PARALLEL_THREADS;
            int to = (t + 1) * n / PARALLEL_THREADS;
            tasks.add(pool.submit(() -> calculateRows(a, b, c, from, to)));
        }
        for (Future<?> task : tasks) {
            task.get();
        }
        return c;
    }

    static class WorkerData {
        int workerId;
        int rowCount;
        double computeMs;
        double heapMiB;
        long payloadSent;
        long payloadReturned;
    }

    static class Calculation {
        long[][] c;
        List<WorkerData> workerData = new ArrayList<>();
        double maxComputeMs = Double.NaN;
        long payloadSent;
        long payloadReturned;

        Calculation(long[][] c) {
            this.c = c;
        }
    }

    static Calculation distributed(long[][] a, long[][] b, int numberOfWorkers, Worker[] workers,
                                   ExecutorService callers) throws Exception {
        int n = a.length;
        List<Future<WorkerDataResult>> tasks = new ArrayList<>();
        for (int t = 0; t < numberOfWorkers; t++) {
            final int workerId = t;
            final int from = t * n / numberOfWorkers;
            final int to = (t + 1) * n / numberOfWorkers;
            tasks.add(callers.submit(() -> {
                long[][] portion = Arrays.copyOfRange(a, from, to);
                Answer answer = workers[workerId].multiply(portion, b);
                if (answer.rows.length != to - from) throw new IllegalStateException("Wrong remote row count");
                WorkerData data = new WorkerData();
                data.workerId = workerId;
                data.rowCount = to - from;
                data.computeMs = answer.computeNs / 1e6;
                data.heapMiB = answer.heapUsedBytes / 1048576.0;
                data.payloadSent = 8L * ((long)(to - from) * n + (long)n * n);
                data.payloadReturned = 8L * (to - from) * n;
                return new WorkerDataResult(from, answer.rows, data);
            }));
        }
        Calculation result = new Calculation(new long[n][n]);
        result.maxComputeMs = 0;
        for (Future<WorkerDataResult> f : tasks) {
            WorkerDataResult part = f.get();
            for (int i = 0; i < part.rows.length; i++) {
                result.c[part.from + i] = part.rows[i];
            }
            result.workerData.add(part.data);
            result.maxComputeMs = Math.max(result.maxComputeMs, part.data.computeMs);
            result.payloadSent += part.data.payloadSent;
            result.payloadReturned += part.data.payloadReturned;
        }
        return result;
    }

    static class WorkerDataResult {
        int from;
        long[][] rows;
        WorkerData data;

        WorkerDataResult(int from, long[][] rows, WorkerData data) {
            this.from = from;
            this.rows = rows;
            this.data = data;
        }
    }

    static class Method {
        String name;
        int count;
        List<Double> time = new ArrayList<>();
        List<Double> heap = new ArrayList<>();
        List<Double> workMax = new ArrayList<>();
        List<Double> workerHeapMax = new ArrayList<>();
        Method(String name, int count) { this.name = name; this.count = count; }
    }

    static Calculation calculate(Method method, long[][] a, long[][] b, ThreadPoolExecutor pool,
                                 Worker[] workers, ExecutorService callers) throws Exception {
        if (method.name.equals("BasicSequential")) return new Calculation(basicSequential(a, b));
        if (method.name.equals("Parallel4")) return new Calculation(parallel(a, b, pool));
        return distributed(a, b, method.count, workers, callers);
    }

    static void equal(long[][] wanted, long[][] got) {
        if (wanted.length != got.length) throw new AssertionError("Different result size");
        for (int i = 0; i < wanted.length; i++) {
            if (!Arrays.equals(wanted[i], got[i])) throw new AssertionError("Wrong result at row " + i);
        }
    }

    static long checksum(long[][] a) {
        int n = a.length;
        return a[0][0] + a[n/2][n/2] + a[n-1][n-1];
    }

    static double quantile(List<Double> values, double q) {
        List<Double> s = new ArrayList<>(values);
        Collections.sort(s);
        double x = (s.size() - 1) * q;
        int lo = (int)Math.floor(x), hi = (int)Math.ceil(x);
        return s.get(lo) + (x - lo) * (s.get(hi) - s.get(lo));
    }

    static double median(List<Double> values) { return quantile(values, 0.5); }
    static double iqr(List<Double> values) { return quantile(values, 0.75) - quantile(values, 0.25); }

    static double heapMiB() {
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed() / 1048576.0;
    }

    static Method[] methods(boolean quick) {
        if (quick) return new Method[]{new Method("BasicSequential", 0), new Method("Parallel4", 4),
                new Method("Distributed1", 1), new Method("Distributed2", 2)};
        return new Method[]{new Method("BasicSequential", 0), new Method("Parallel4", 4),
                new Method("Distributed1", 1), new Method("Distributed2", 2), new Method("Distributed4", 4)};
    }

    static void smallTests(Method[] methods, ThreadPoolExecutor pool, Worker[] workers,
                           ExecutorService callers) throws Exception {
        long[][] a = {{1,2},{3,4}}, b = {{5,6},{7,8}}, wanted = {{19,22},{43,50}};
        long[][] id = {{1,0},{0,1}}, zero = {{0,0},{0,0}};
        for (Method method : methods) {
            equal(wanted, calculate(method, a, b, pool, workers, callers).c);
            equal(a, calculate(method, a, id, pool, workers, callers).c);
            equal(zero, calculate(method, a, zero, pool, workers, callers).c);
        }
    }

    static int availablePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    static String javaCommand() {
        boolean win = System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("win");
        return Path.of(System.getProperty("java.home"), "bin", win ? "java.exe" : "java").toString();
    }

    static Worker[] startWorkers(int port, Path directory, List<Process> processes) throws Exception {
        Worker[] workers = new Worker[4];
        for (int i = 0; i < workers.length; i++) {
            ProcessBuilder pb = new ProcessBuilder(javaCommand(), "-cp", System.getProperty("java.class.path"),
                    "Assignment4Matrix", "worker", Integer.toString(i), Integer.toString(port));
            pb.redirectErrorStream(true);
            pb.redirectOutput(directory.resolve("worker" + i + ".log").toFile());
            processes.add(pb.start());
        }
        Registry registry = LocateRegistry.getRegistry("127.0.0.1", port);
        for (int i = 0; i < workers.length; i++) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (true) {
                try {
                    workers[i] = (Worker)registry.lookup("worker" + i);
                    break;
                } catch (Exception ex) {
                    if (!processes.get(i).isAlive()) {
                        throw new IllegalStateException("Worker " + i + " stopped. See worker" + i + ".log", ex);
                    }
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException("Worker " + i + " did not register. See worker log", ex);
                    }
                    Thread.sleep(150);
                }
            }
        }
        return workers;
    }

    static void workerMain(int id, int port) throws Exception {
        System.setProperty("java.rmi.server.hostname", "127.0.0.1");
        WorkerImpl service = new WorkerImpl();
        LocateRegistry.getRegistry("127.0.0.1", port).rebind("worker" + id, service);
        System.out.println("worker" + id + " ready");
        new CountDownLatch(1).await();
    }

    static void coordinator(boolean quick) throws Exception {
        int[] sizes = quick ? new int[]{64, 128} : SIZES;
        int warmups = quick ? 1 : WARMUPS;
        int repetitions = quick ? 2 : REPETITIONS;
        Path directory = Path.of(quick ? "results_assignment4_quick" : "results_assignment4");
        Files.createDirectories(directory);
        int port = availablePort();
        Registry registry = LocateRegistry.createRegistry(port);
        List<Process> processes = new ArrayList<>();
        Worker[] workers = null;
        ThreadPoolExecutor pool = (ThreadPoolExecutor)Executors.newFixedThreadPool(PARALLEL_THREADS);
        ThreadPoolExecutor callers = (ThreadPoolExecutor)Executors.newFixedThreadPool(4);
        pool.prestartAllCoreThreads();
        callers.prestartAllCoreThreads();
        try {
            long startup = System.nanoTime();
            workers = startWorkers(port, directory, processes);
            double setupMs = (System.nanoTime() - startup) / 1e6;
            Method[] methods = methods(quick);
            smallTests(methods, pool, workers, callers);
            StringBuilder tests = new StringBuilder("Known 2x2, identity and zero: " + (methods.length * 3)
                    + "/" + (methods.length * 3) + " passed.\n");
            try (BufferedWriter raw = Files.newBufferedWriter(directory.resolve("raw_runs.csv"), StandardCharsets.UTF_8);
                 BufferedWriter remote = Files.newBufferedWriter(directory.resolve("raw_worker_details.csv"), StandardCharsets.UTF_8);
                 BufferedWriter summary = Files.newBufferedWriter(directory.resolve("summary.csv"), StandardCharsets.UTF_8)) {
                raw.write("n,method,workers,repetition,end_to_end_ms,coordinator_heap_used_mib,max_worker_compute_ms,estimated_payload_sent_bytes,estimated_payload_return_bytes,status,seed,numeric_type\n");
                remote.write("n,workers,repetition,worker_id,rows,compute_ms,worker_heap_used_mib,estimated_payload_sent_bytes,estimated_payload_return_bytes\n");
                summary.write("n,method,workers,repetitions,median_ms,iqr_ms,median_coordinator_heap_mib,median_max_worker_compute_ms,median_max_worker_heap_mib,speedup_vs_basic,speedup_vs_parallel4,estimated_payload_sent_bytes,estimated_payload_return_bytes\n");
                System.out.printf(Locale.US, "RMI workers ready. Startup %.2f ms. Tests passed.%n", setupMs);
                for (int n : sizes) {
                    long required = 3L * n * n * Long.BYTES;
                    if (required > ARRAY_BUDGET) throw new IllegalArgumentException("Matrix payload budget exceeded");
                    long seed = BASE_SEED + n;
                    Random random = new Random(seed);
                    long[][] a = generate(n, random), b = generate(n, random);
                    long[][] expected = basicSequential(a, b);
                    for (Method method : methods) {
                        method.time.clear(); method.heap.clear(); method.workMax.clear(); method.workerHeapMax.clear();
                        equal(expected, calculate(method, a, b, pool, workers, callers).c);
                        for (int i = 0; i < warmups; i++) {
                            Calculation c = calculate(method, a, b, pool, workers, callers);
                            equal(expected, c.c);
                            consumed += checksum(c.c);
                        }
                    }
                    for (int r = 1; r <= repetitions; r++) {
                        for (int off = 0; off < methods.length; off++) {
                            Method method = methods[(off + r - 1) % methods.length];
                            long begin = System.nanoTime();
                            Calculation result = calculate(method, a, b, pool, workers, callers);
                            double ms = (System.nanoTime() - begin) / 1e6;
                            equal(expected, result.c);
                            consumed += checksum(result.c);
                            method.time.add(ms);
                            double mem = heapMiB();
                            method.heap.add(mem);
                            double maxWorkerHeap = Double.NaN;
                            if (!result.workerData.isEmpty()) {
                                maxWorkerHeap = result.workerData.stream().mapToDouble(x -> x.heapMiB).max().orElse(0);
                                method.workerHeapMax.add(maxWorkerHeap);
                                method.workMax.add(result.maxComputeMs);
                                for (WorkerData w : result.workerData) {
                                    remote.write(String.format(Locale.US, "%d,%d,%d,%d,%d,%.6f,%.6f,%d,%d%n",
                                            n, method.count, r, w.workerId, w.rowCount, w.computeMs, w.heapMiB,
                                            w.payloadSent, w.payloadReturned));
                                }
                            }
                            String status = ms <= MAX_RUN_MS ? "ok" : "over_budget";
                            raw.write(String.format(Locale.US, "%d,%s,%d,%d,%.6f,%.6f,%s,%d,%d,%s,%d,long64%n",
                                    n, method.name, method.count, r, ms, mem,
                                    Double.isNaN(result.maxComputeMs) ? "" : String.format(Locale.US, "%.6f", result.maxComputeMs),
                                    result.payloadSent, result.payloadReturned, status, seed));
                            if (ms > MAX_RUN_MS) throw new IllegalStateException("Runtime threshold exceeded n=" + n);
                        }
                    }
                    double tBasic = median(methods[0].time);
                    double tParallel = median(methods[1].time);
                    for (Method method : methods) {
                        double med = median(method.time);
                        long sent = method.name.startsWith("Distributed") ? 8L * n * n * (method.count + 1) : 0;
                        long received = method.name.startsWith("Distributed") ? 8L * n * n : 0;
                        summary.write(String.format(Locale.US, "%d,%s,%d,%d,%.6f,%.6f,%.6f,%s,%s,%.6f,%.6f,%d,%d%n",
                                n, method.name, method.count, repetitions, med, iqr(method.time), median(method.heap),
                                method.workMax.isEmpty() ? "" : String.format(Locale.US, "%.6f", median(method.workMax)),
                                method.workerHeapMax.isEmpty() ? "" : String.format(Locale.US, "%.6f", median(method.workerHeapMax)),
                                tBasic / med, tParallel / med, sent, received));
                        System.out.printf(Locale.US, "n=%-4d %-16s median=%9.3f ms%n", n, method.name, med);
                    }
                    tests.append("n=").append(n).append(": all outputs matched basic sequential for all configurations and repetitions.\n");
                    raw.flush(); remote.flush(); summary.flush();
                }
            }
            Files.writeString(directory.resolve("correctness_tests.txt"), tests.toString(), StandardCharsets.UTF_8);
            String setup = "ASSIGNMENT 4 - LOCAL JAVA RMI MULTI-PROCESS EXPERIMENT\n"
                    + "WARNING: The professor must approve local multi-worker experiments. This is NOT a multi-machine benchmark.\n"
                    + "Worker framework: Java RMI, 4 separate local JVM worker processes using loopback.\n"
                    + "Worker process startup (not timed): " + String.format(Locale.US,"%.3f ms", setupMs) + "\n"
                    + "Java: " + System.getProperty("java.version") + "; OS: " + System.getProperty("os.name") + "\n"
                    + "CPU from Assignment 1 (same laptop): Intel Core i5-10210U, 4 physical cores, 8 logical processors, 7.72 GiB RAM.\n"
                    + "Runtime available processors: " + Runtime.getRuntime().availableProcessors() + "\n"
                    + "Matrix sizes: " + Arrays.toString(sizes) + "; repetitions: " + repetitions + "; warmups: " + warmups + "\n"
                    + "Input: Java Random seed=20261128+n, values 0..9, 64-bit long[][] row arrays.\n"
                    + "Basic sequential: i-j-k (same algorithm as Assignment 1 Java baseline).\n"
                    + "Parallel4: i-k-j with 4 threads (algorithmic approach from Assignment 3).\n"
                    + "Distributed1/2/4: i-k-j on 1, 2, 4 remote Java RMI worker JVMs.\n"
                    + "Time: System.nanoTime per call, includes output allocation, task submission, RMI transfer, remote computation and result collection.\n"
                    + "Time EXCLUDES local process startup, registry startup, input generation, initial correctness check and warmup.\n"
                    + "Communication: only an ESTIMATE of primitive long payload bytes, NOT measured IPC/network bytes.\n"
                    + "Worker compute_ms is measured inside each worker; total-minus-max-compute cannot isolate network time.\n"
                    + "Memory: sampled coordinator Java heap during each run and worker Java heap after computing output, NOT peak RSS.\n"
                    + "Processor affinity not configured, Windows/default scheduler; Java GC/JIT threads not controlled.\n"
                    + "No external BLAS or library numerical threads. All four remote worker JVMs are running even when idle.\n"
                    + "Matrix payload budget: 256 MiB (A+B+C elements), 30-second per-call post-run threshold.\n"
                    + "Largest tested n: " + sizes[sizes.length - 1] + ". Optional multi-machine testing not performed.\n";
            Files.writeString(directory.resolve("Experiment_Setup.txt"), setup, StandardCharsets.UTF_8);
            System.out.println("DONE. Results in " + directory.toAbsolutePath());
            System.out.println("Checksum=" + consumed);
        } finally {
            if (workers != null) {
                for (Worker worker : workers) {
                    try { worker.stop(); } catch (Exception ignored) {}
                }
            }
            for (Process process : processes) {
                if (process.isAlive()) process.destroy();
            }
            pool.shutdownNow();
            callers.shutdownNow();
            try { UnicastRemoteObject.unexportObject(registry, true); } catch (Exception ignored) {}
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("worker")) {
            workerMain(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
        } else {
            boolean quick = args.length > 0 && args[0].equals("--quick");
            coordinator(quick);
        }
    }
}
