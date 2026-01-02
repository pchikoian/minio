package com.tsmc.minio;

import io.minio.*;
import io.minio.errors.*;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class ReproduceLock {

    private static final String ENDPOINT = System.getenv().getOrDefault("MINIO_ENDPOINT", "http://localhost:9000");
    private static final String ACCESS_KEY = "minioadmin";
    private static final String SECRET_KEY = "minioadmin";
    private static final String BUCKET_NAME = "test-bucket";
    private static final String OBJECT_NAME = "test-object.txt";
    private static final int CONCURRENT_OPERATIONS = 200;  // Increased for more pressure

    private final MinioClient minioClient;
    private final ExecutorService executorService;

    public ReproduceLock() {
        this.minioClient = MinioClient.builder()
                .endpoint(ENDPOINT)
                .credentials(ACCESS_KEY, SECRET_KEY)
                .build();
        this.executorService = Executors.newFixedThreadPool(200);  // Increased for aggressive testing
    }

    private void ensureBucket() throws Exception {
        boolean exists = minioClient.bucketExists(
                BucketExistsArgs.builder().bucket(BUCKET_NAME).build()
        );

        if (!exists) {
            minioClient.makeBucket(
                    MakeBucketArgs.builder().bucket(BUCKET_NAME).build()
            );
            System.out.println("✓ Bucket '" + BUCKET_NAME + "' created");
        } else {
            System.out.println("✓ Bucket '" + BUCKET_NAME + "' already exists");
        }
    }

    // Test 1: Concurrent writes to the same object
    public void testConcurrentWrites() throws InterruptedException {
        System.out.println("\n=== Test 1: Concurrent Writes to Same Object ===");

        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(CONCURRENT_OPERATIONS);

        for (int i = 0; i < CONCURRENT_OPERATIONS; i++) {
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    String content = "Write operation " + operationId + " at " + LocalDateTime.now();
                    byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);

                    minioClient.putObject(
                            PutObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(OBJECT_NAME)
                                    .stream(new ByteArrayInputStream(contentBytes), contentBytes.length, -1)
                                    .build()
                    );

                    System.out.println("✓ Write " + operationId + " completed");
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    System.err.println("✗ Write " + operationId + " failed: " + e.getMessage());
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        System.out.println("\nCompleted: " + successCount.get() + "/" + CONCURRENT_OPERATIONS);
        System.out.println("Failures: " + failureCount.get());
    }

    // Test 2: Concurrent reads while writing
    public void testConcurrentReadWrite() throws Exception {
        System.out.println("\n=== Test 2: Concurrent Reads While Writing ===");

        // Initialize with some content
        String initialContent = "Initial content";
        byte[] initialBytes = initialContent.getBytes(StandardCharsets.UTF_8);
        minioClient.putObject(
                PutObjectArgs.builder()
                        .bucket(BUCKET_NAME)
                        .object(OBJECT_NAME)
                        .stream(new ByteArrayInputStream(initialBytes), initialBytes.length, -1)
                        .build()
        );

        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(1000); // 500 writes + 500 reads

        // Start concurrent writes
        for (int i = 0; i < 500; i++) {
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    String content = "Concurrent write " + operationId;
                    byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);

                    minioClient.putObject(
                            PutObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(OBJECT_NAME)
                                    .stream(new ByteArrayInputStream(contentBytes), contentBytes.length, -1)
                                    .build()
                    );

                    System.out.println("✓ Write " + operationId + " completed");
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    System.err.println("✗ Write " + operationId + " failed: " + e.getMessage());
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        // Start concurrent reads
        for (int i = 0; i < 500; i++) {
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    InputStream stream = minioClient.getObject(
                            GetObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(OBJECT_NAME)
                                    .build()
                    );

                    byte[] buffer = new byte[1024];
                    int bytesRead = stream.read(buffer);
                    String content = new String(buffer, 0, bytesRead, StandardCharsets.UTF_8);

                    // Hold the stream open for a while to increase contention
                    Thread.sleep(5000);  // Keep stream open for 5 seconds

                    // stream.close(); // Intentionally NOT closing stream to reproduce lock issues

                    System.out.println("✓ Read " + operationId + " completed, got: " +
                            content.substring(0, Math.min(30, content.length())) + "...");
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    System.err.println("✗ Read " + operationId + " failed: " + e.getMessage());
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        System.out.println("\nCompleted: " + successCount.get() + "/1000");
        System.out.println("Failures: " + failureCount.get());
    }

    // Test 3: Concurrent delete and read operations
    public void testConcurrentDeleteRead() throws Exception {
        System.out.println("\n=== Test 3: Concurrent Delete and Read ===");

        // Create the object first
        String content = "Content to be deleted";
        byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);
        minioClient.putObject(
                PutObjectArgs.builder()
                        .bucket(BUCKET_NAME)
                        .object(OBJECT_NAME)
                        .stream(new ByteArrayInputStream(contentBytes), contentBytes.length, -1)
                        .build()
        );

        CountDownLatch latch = new CountDownLatch(6); // 1 delete + 5 reads

        // Delete operation
        executorService.execute(() -> {
            try {
                minioClient.removeObject(
                        RemoveObjectArgs.builder()
                                .bucket(BUCKET_NAME)
                                .object(OBJECT_NAME)
                                .build()
                );
                System.out.println("✓ Delete completed");
            } catch (Exception e) {
                System.err.println("✗ Delete failed: " + e.getMessage());
            } finally {
                latch.countDown();
            }
        });

        // Concurrent read operations
        for (int i = 0; i < 5; i++) {
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    Thread.sleep(operationId * 10); // Stagger the reads
                    InputStream stream = minioClient.getObject(
                            GetObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(OBJECT_NAME)
                                    .build()
                    );

                    byte[] buffer = new byte[1024];
                    stream.read(buffer);
                    // stream.close(); // Intentionally NOT closing stream to reproduce lock issues

                    System.out.println("✓ Read " + operationId + " completed before delete");
                } catch (ErrorResponseException e) {
                    System.out.println("✓ Read " + operationId + " correctly failed (object deleted): " +
                            e.errorResponse().code());
                } catch (Exception e) {
                    System.out.println("✓ Read " + operationId + " error (race condition): " +
                            e.getClass().getSimpleName());
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
    }

    // Test 4: Concurrent operations on multiple objects
    public void testConcurrentMultipleObjects() throws InterruptedException {
        System.out.println("\n=== Test 4: Concurrent Operations on Multiple Objects ===");

        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        int objectCount = 20;
        CountDownLatch latch = new CountDownLatch(objectCount);

        for (int i = 0; i < objectCount; i++) {
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    String objectName = "test-object-" + operationId + ".txt";
                    String content = "Content for object " + operationId;
                    byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);

                    minioClient.putObject(
                            PutObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(objectName)
                                    .stream(new ByteArrayInputStream(contentBytes), contentBytes.length, -1)
                                    .build()
                    );

                    System.out.println("✓ Created object " + operationId);
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    System.err.println("✗ Failed to create object " + operationId + ": " + e.getMessage());
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        System.out.println("\nCreated: " + successCount.get() + "/" + objectCount + " objects");
        System.out.println("Failures: " + failureCount.get());
    }

    // Test 5: Rapid sequential operations on same object
    public void testRapidSequentialOperations() throws Exception {
        System.out.println("\n=== Test 5: Rapid Sequential Operations ===");

        for (int i = 0; i < 500; i++) {
            try {
                String content = "Rapid operation " + i;
                byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);

                minioClient.putObject(
                        PutObjectArgs.builder()
                                .bucket(BUCKET_NAME)
                                .object(OBJECT_NAME)
                                .stream(new ByteArrayInputStream(contentBytes), contentBytes.length, -1)
                                .build()
                );

                System.out.println("✓ Rapid write " + i + " completed");
            } catch (Exception e) {
                System.err.println("✗ Rapid write " + i + " failed: " + e.getMessage());
            }
        }
    }

    // Test 6: Extreme concurrent read/write with held streams
    public void testExtremeConcurrentPressure() throws InterruptedException {
        System.out.println("\n=== Test 6: Extreme Concurrent Pressure (Reads + Writes) ===");
        System.out.println("WARNING: This test creates maximum contention!");

        // Ensure object exists
        try {
            String content = "Initial content for extreme test";
            byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);
            minioClient.putObject(
                    PutObjectArgs.builder()
                            .bucket(BUCKET_NAME)
                            .object(OBJECT_NAME)
                            .stream(new ByteArrayInputStream(contentBytes), contentBytes.length, -1)
                            .build()
            );
        } catch (Exception e) {
            System.err.println("Failed to create test object: " + e.getMessage());
            return;
        }

        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(3000);  // 1000 reads + 1000 writes + 1000 unclosed reads

        // 1000 concurrent WRITES
        for (int i = 0; i < 1000; i++) {
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    String content = "Write " + operationId + " at " + System.currentTimeMillis();
                    byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);

                    minioClient.putObject(
                            PutObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(OBJECT_NAME)
                                    .stream(new ByteArrayInputStream(contentBytes), contentBytes.length, -1)
                                    .build()
                    );

                    if (operationId % 100 == 0) {
                        System.out.println("✓ Write " + operationId);
                    }
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    System.err.println("✗ Write " + operationId + " failed: " + e.getMessage());
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        // 1000 concurrent READS (closed)
        for (int i = 0; i < 1000; i++) {
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    InputStream stream = minioClient.getObject(
                            GetObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(OBJECT_NAME)
                                    .build()
                    );

                    byte[] buffer = new byte[100];
                    stream.read(buffer);
                    stream.close();  // These we close

                    if (operationId % 100 == 0) {
                        System.out.println("✓ Read-closed " + operationId);
                    }
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    System.err.println("✗ Read-closed " + operationId + " failed: " + e.getMessage());
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        // 1000 concurrent READS (NOT closed, held open)
        for (int i = 0; i < 1000; i++) {
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    InputStream stream = minioClient.getObject(
                            GetObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(OBJECT_NAME)
                                    .build()
                    );

                    byte[] buffer = new byte[100];
                    stream.read(buffer);

                    // Hold stream open
                    Thread.sleep(15000);  // 15 seconds!

                    // DON'T close: stream.close();

                    if (operationId % 100 == 0) {
                        System.out.println("✓ Read-unclosed " + operationId);
                    }
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    System.err.println("✗ Read-unclosed " + operationId + " failed: " + e.getMessage());
                    e.printStackTrace();
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        System.out.println("\nCompleted: " + successCount.get() + "/3000");
        System.out.println("Failures: " + failureCount.get());
    }

    // Test 7: Mass unclosed streams to force resource exhaustion
    public void testMassUnclosedStreams() throws InterruptedException {
        System.out.println("\n=== Test 7: Mass Unclosed Streams (Resource Exhaustion) ===");
        System.out.println("WARNING: This test intentionally leaks resources!");

        // First ensure object exists
        try {
            String content = "Content for stream leak test";
            byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);
            minioClient.putObject(
                    PutObjectArgs.builder()
                            .bucket(BUCKET_NAME)
                            .object(OBJECT_NAME)
                            .stream(new ByteArrayInputStream(contentBytes), contentBytes.length, -1)
                            .build()
            );
        } catch (Exception e) {
            System.err.println("Failed to create test object: " + e.getMessage());
            return;
        }

        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(2000);  // Doubled!

        // Create many concurrent reads WITHOUT closing streams
        for (int i = 0; i < 2000; i++) {  // Doubled from 1000 to 2000
            final int operationId = i;
            executorService.execute(() -> {
                try {
                    InputStream stream = minioClient.getObject(
                            GetObjectArgs.builder()
                                    .bucket(BUCKET_NAME)
                                    .object(OBJECT_NAME)
                                    .build()
                    );

                    // Read some data but DON'T close the stream
                    byte[] buffer = new byte[100];
                    int bytesRead = stream.read(buffer);

                    // Hold the stream open to maximize resource contention
                    Thread.sleep(10000);  // Keep stream open for 10 seconds!

                    // Intentionally NOT closing: stream.close();
                    // This should cause resource exhaustion and lock issues

                    if (operationId % 100 == 0) {
                        System.out.println("✓ Opened stream " + operationId + " (NOT CLOSED)");
                    }
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    System.err.println("✗ Stream " + operationId + " failed: " + e.getMessage());
                    e.printStackTrace();  // Print full stack trace
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        System.out.println("\nOpened streams: " + successCount.get() + "/2000");
        System.out.println("Failures: " + failureCount.get());
        System.out.println("NOTE: " + successCount.get() + " streams are still open and consuming resources!");
    }

    public void shutdown() {
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            executorService.shutdownNow();
        }
    }

    public static void main(String[] args) {
        System.out.println("MinIO Resource Lock Issue Reproduction (Java)\n");
        System.out.println("Connecting to MinIO...");

        ReproduceLock reproduceLock = new ReproduceLock();

        try {
            reproduceLock.ensureBucket();

            // Run all tests
            reproduceLock.testConcurrentWrites();
            reproduceLock.testConcurrentReadWrite();
            reproduceLock.testConcurrentDeleteRead();
            reproduceLock.testConcurrentMultipleObjects();
            reproduceLock.testRapidSequentialOperations();
            reproduceLock.testExtremeConcurrentPressure();  // EXTREME - 3000 concurrent operations!
            reproduceLock.testMassUnclosedStreams();  // MOST AGGRESSIVE - should trigger errors

            System.out.println("\n=== All tests completed ===");
        } catch (Exception e) {
            System.err.println("\nFatal error: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        } finally {
            reproduceLock.shutdown();
        }
    }
}
