package ru.lab4;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

final class ScenarioRunner {
    private static final String HOST = "localhost";
    private static final int PORT = 1111;
    private static final int PER_SENDER = 1000;
    private static final int FIRST_BATCH = 500;
    private static final int R1_LIMIT = 250;
    private static final long DELIVERY_TIMEOUT = SECONDS.toNanos(10);
    private static final long SETUP_TIMEOUT = SECONDS.toNanos(7);
    private static final long POLL_INTERVAL = MILLISECONDS.toNanos(25);
    private static final long DUPLICATE_WINDOW = MILLISECONDS.toNanos(50);
    private static final long CLEANUP_GRACE = MILLISECONDS.toNanos(250);

    private final int scenario;
    private final int senderCount;
    private final String queue;
    private final String[] expected;
    private final int[] byReceiver;
    private final CountDownLatch receiversReady;
    private final CountDownLatch sendersReady;
    private final CountDownLatch firstBatchSent = new CountDownLatch(1);
    private final CountDownLatch sendingStarted = new CountDownLatch(1);

    // The sets and counters are updated under the runner's monitor.
    private final Set<Integer> sent = new HashSet<>();
    private final Set<Integer> seen = new HashSet<>();
    private final Set<Integer> valid = new HashSet<>();
    private int duplicates;
    private int invalid;
    private volatile long firstSend;
    private volatile long allReceived;

    private ScenarioRunner(int scenario, int senderCount, int receiverCount) {
        this.scenario = scenario;
        this.senderCount = senderCount;
        queue = "lab4best-s" + scenario + "-" + UUID.randomUUID();
        byReceiver = new int[receiverCount];
        receiversReady = new CountDownLatch(receiverCount);
        sendersReady = new CountDownLatch(senderCount);
        expected = new String[senderCount * PER_SENDER];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = (i + 1) + ":Привет\n" + ThreadLocalRandom.current().nextInt(1_000_000);
        }
    }

    static Result run(int number) throws InterruptedException {
        return switch (number) {
            case 1 -> new ScenarioRunner(1, 1, 1).runWorkers();
            case 2 -> new ScenarioRunner(2, 1, 2).runWorkers();
            case 3 -> runWithReceivers(3);
            default -> throw new IllegalArgumentException("Unknown scenario: " + number);
        };
    }

    static Result runWithReceivers(int receiverCount) throws InterruptedException {
        return new ScenarioRunner(3, 2, receiverCount).runWorkers();
    }

    private Result runWorkers() throws InterruptedException {
        int taskCount = senderCount + byReceiver.length;
        var pool = Executors.newFixedThreadPool(taskCount);
        var completed = new ExecutorCompletionService<Void>(pool);
        long setupDeadline = System.nanoTime() + SETUP_TIMEOUT;
        String error = null;
        long stoppedAt;
        try {
            for (int i = 0; i < byReceiver.length; i++) {
                int receiver = i;
                completed.submit(() -> {
                    receive(receiver);
                    return null;
                });
            }
            for (int i = 0; i < senderCount; i++) {
                int sender = i;
                completed.submit(() -> {
                    send(sender);
                    return null;
                });
            }

            int finished = 0;
            while (finished < taskCount) {
                long start = firstSend;
                long deadline = start == 0 ? setupDeadline : start + DELIVERY_TIMEOUT + CLEANUP_GRACE;
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new TimeoutException(start == 0 ? "Clients did not get ready" : "Workers exceeded the deadline");
                }
                var task = completed.poll(Math.min(remaining, POLL_INTERVAL), NANOSECONDS);
                if (task != null) {
                    task.get();
                    finished++;
                }
            }
        } catch (ExecutionException failure) {
            error = failure.getCause().toString();
        } catch (TimeoutException failure) {
            error = failure.getMessage();
        } finally {
            stoppedAt = System.nanoTime();
            pool.shutdownNow();
            if (!pool.awaitTermination(3, SECONDS) && error == null) {
                error = "The worker threads did not stop in time";
            }
        }
        return result(stoppedAt, error);
    }

    private void send(int sender) throws IOException, InterruptedException, TimeoutException {
        if (scenario != 1) {
            receiversReady.await();
        }
        try (var client = new BrokerClient(HOST, PORT, BrokerClient.Role.SENDER, queue)) {
            sendersReady.countDown();
            sendersReady.await();
            long start = startSending();
            for (int i = 0; i < PER_SENDER; i++) {
                if (scenario == 1 && i == FIRST_BATCH) {
                    firstBatchSent.countDown();
                    receiversReady.await();
                }
                checkSendTime(start);
                int index = sender * PER_SENDER + i;
                client.send(expected[index]);
                synchronized (this) {
                    sent.add(index + 1);
                }
            }
            checkSendTime(start);
        }
    }

    private static void checkSendTime(long start) throws TimeoutException {
        if (System.nanoTime() - start >= DELIVERY_TIMEOUT) {
            throw new TimeoutException("Sending took longer than 10 seconds");
        }
    }

    private synchronized long startSending() {
        if (firstSend == 0) {
            firstSend = System.nanoTime();
            sendingStarted.countDown();
        }
        return firstSend;
    }

    private void receive(int receiver) throws IOException, InterruptedException {
        if (scenario == 1) {
            firstBatchSent.await();
        }
        int limit = scenario == 2 && receiver == 0 ? R1_LIMIT : Integer.MAX_VALUE;
        try (var client = new BrokerClient(HOST, PORT, BrokerClient.Role.RECEIVER, queue)) {
            receiversReady.countDown();
            sendingStarted.await();
            int count = 0;
            while (count < limit) {
                long remaining = receiveTimeLeft();
                if (remaining <= 0) {
                    break;
                }
                var batch = client.receive(1, Duration.ofNanos(Math.min(remaining, POLL_INTERVAL)));
                if (!batch.isEmpty()) {
                    record(receiver, batch.get(0));
                    count++;
                }
            }
        } // R1 closes immediately after processing its 250th message in scenario 2.
    }

    private long receiveTimeLeft() {
        long deadline = firstSend + DELIVERY_TIMEOUT;
        long delivered = allReceived;
        if (delivered != 0) {
            deadline = Math.min(deadline, delivered + DUPLICATE_WINDOW);
        }
        return deadline - System.nanoTime();
    }

    private synchronized void record(int receiver, String message) {
        long now = System.nanoTime();
        if (now - firstSend >= DELIVERY_TIMEOUT) {
            return;
        }
        byReceiver[receiver]++;

        int separator = message.indexOf(':');
        if (separator <= 0) {
            invalid++;
            return;
        }
        int id;
        try {
            id = Integer.parseInt(message.substring(0, separator));
        } catch (NumberFormatException error) {
            invalid++;
            return;
        }
        if (!seen.add(id)) {
            duplicates++;
        }
        if (id < 1 || id > expected.length || !expected[id - 1].equals(message)) {
            invalid++;
            return;
        }
        if (valid.add(id) && valid.size() == expected.length) {
            allReceived = now;
        }
    }

    private synchronized Result result(long stoppedAt, String error) {
        List<Integer> missing = sent.stream().filter(id -> !seen.contains(id)).sorted().toList();
        int received = Arrays.stream(byReceiver).sum();
        long end = allReceived == 0 ? stoppedAt : allReceived;
        double seconds = firstSend == 0 ? 0 : Math.min(end - firstSend, DELIVERY_TIMEOUT) / 1e9;
        boolean correctShares = scenario != 2 || (byReceiver[0] == R1_LIMIT
                && byReceiver[1] == expected.length - R1_LIMIT);
        boolean passed = error == null && sent.size() == expected.length && sent.equals(seen)
                && received == expected.length && duplicates == 0 && invalid == 0 && correctShares;
        return new Result(scenario, senderCount, sent.size(), received, missing, duplicates, invalid,
                Arrays.stream(byReceiver).boxed().toList(), seconds, passed, error);
    }

    record Result(int scenario, int senders, int sent, int received, List<Integer> missingIds,
                  int duplicates, int invalid, List<Integer> byReceiver, double seconds,
                  boolean passed, String error) {
        void print() {
            System.out.printf("%nScenario %d | Senders: %d | Receivers: %d%n", scenario, senders, byReceiver.size());
            System.out.printf("Sent: %d | Received: %d | Lost: %d | Duplicates: %d | Invalid: %d%n",
                    sent, received, missingIds.size(), duplicates, invalid);
            System.out.printf(Locale.ROOT, "Time: %.6f s | Throughput: %.1f msg/s%n",
                    seconds, seconds == 0 ? 0 : received / seconds);
            for (int i = 0; i < byReceiver.size(); i++) {
                int count = byReceiver.get(i);
                double share = received == 0 ? 0 : 100.0 * count / received;
                System.out.printf(Locale.ROOT, "R%d: %d (%.2f%%)%n", i + 1, count, share);
            }
            if (!missingIds.isEmpty()) {
                System.out.println("Missing IDs: " + missingIds.subList(0, Math.min(20, missingIds.size())));
            }
            if (error != null) {
                System.out.println("Error: " + error);
            }
            System.out.println(passed ? "Result: PASS" : "Result: FAIL");
        }
    }
}
