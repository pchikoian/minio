const Minio = require('minio');

// MinIO client configuration
const minioClient = new Minio.Client({
  endPoint: 'localhost',
  port: 9000,
  useSSL: false,
  accessKey: 'minioadmin',
  secretKey: 'minioadmin'
});

const BUCKET_NAME = 'test-bucket';
const OBJECT_NAME = 'test-object.txt';
const CONCURRENT_OPERATIONS = 10;

// Helper function to create a bucket if it doesn't exist
async function ensureBucket() {
  try {
    const exists = await minioClient.bucketExists(BUCKET_NAME);
    if (!exists) {
      await minioClient.makeBucket(BUCKET_NAME, 'us-east-1');
      console.log(`✓ Bucket '${BUCKET_NAME}' created`);
    } else {
      console.log(`✓ Bucket '${BUCKET_NAME}' already exists`);
    }
  } catch (err) {
    console.error('Error ensuring bucket:', err);
    throw err;
  }
}

// Test 1: Concurrent writes to the same object
async function testConcurrentWrites() {
  console.log('\n=== Test 1: Concurrent Writes to Same Object ===');

  const promises = [];
  for (let i = 0; i < CONCURRENT_OPERATIONS; i++) {
    const content = `Write operation ${i} at ${new Date().toISOString()}`;
    const promise = minioClient.putObject(
      BUCKET_NAME,
      OBJECT_NAME,
      Buffer.from(content),
      content.length
    )
    .then(() => {
      console.log(`✓ Write ${i} completed`);
      return { success: true, operation: i };
    })
    .catch((err) => {
      console.error(`✗ Write ${i} failed:`, err.message);
      return { success: false, operation: i, error: err.message };
    });

    promises.push(promise);
  }

  const results = await Promise.all(promises);
  const failures = results.filter(r => !r.success);

  console.log(`\nCompleted: ${results.length - failures.length}/${results.length}`);
  if (failures.length > 0) {
    console.log(`Failures: ${failures.length}`);
  }
}

// Test 2: Concurrent reads while writing
async function testConcurrentReadWrite() {
  console.log('\n=== Test 2: Concurrent Reads While Writing ===');

  // Initialize with some content
  const initialContent = 'Initial content';
  await minioClient.putObject(
    BUCKET_NAME,
    OBJECT_NAME,
    Buffer.from(initialContent),
    initialContent.length
  );

  const promises = [];

  // Start concurrent writes
  for (let i = 0; i < 5; i++) {
    const content = `Concurrent write ${i}`;
    const promise = minioClient.putObject(
      BUCKET_NAME,
      OBJECT_NAME,
      Buffer.from(content),
      content.length
    )
    .then(() => {
      console.log(`✓ Write ${i} completed`);
      return { type: 'write', success: true, operation: i };
    })
    .catch((err) => {
      console.error(`✗ Write ${i} failed:`, err.message);
      return { type: 'write', success: false, operation: i, error: err.message };
    });

    promises.push(promise);
  }

  // Start concurrent reads
  for (let i = 0; i < 5; i++) {
    const promise = new Promise((resolve, reject) => {
      minioClient.getObject(BUCKET_NAME, OBJECT_NAME, (err, dataStream) => {
        if (err) {
          console.error(`✗ Read ${i} failed:`, err.message);
          resolve({ type: 'read', success: false, operation: i, error: err.message });
          return;
        }

        let data = '';
        dataStream.on('data', (chunk) => { data += chunk; });
        dataStream.on('end', () => {
          console.log(`✓ Read ${i} completed, got: ${data.substring(0, 30)}...`);
          resolve({ type: 'read', success: true, operation: i });
        });
        dataStream.on('error', (err) => {
          console.error(`✗ Read ${i} stream error:`, err.message);
          resolve({ type: 'read', success: false, operation: i, error: err.message });
        });
      });
    });

    promises.push(promise);
  }

  const results = await Promise.all(promises);
  const failures = results.filter(r => !r.success);

  console.log(`\nCompleted: ${results.length - failures.length}/${results.length}`);
  if (failures.length > 0) {
    console.log(`Failures: ${failures.length}`);
    failures.forEach(f => console.log(`  - ${f.type} ${f.operation}: ${f.error}`));
  }
}

// Test 3: Concurrent delete and read operations
async function testConcurrentDeleteRead() {
  console.log('\n=== Test 3: Concurrent Delete and Read ===');

  // Create the object first
  const content = 'Content to be deleted';
  await minioClient.putObject(
    BUCKET_NAME,
    OBJECT_NAME,
    Buffer.from(content),
    content.length
  );

  const promises = [];

  // Delete operation
  const deletePromise = minioClient.removeObject(BUCKET_NAME, OBJECT_NAME)
    .then(() => {
      console.log('✓ Delete completed');
      return { type: 'delete', success: true };
    })
    .catch((err) => {
      console.error('✗ Delete failed:', err.message);
      return { type: 'delete', success: false, error: err.message };
    });

  promises.push(deletePromise);

  // Concurrent read operations
  for (let i = 0; i < 5; i++) {
    const promise = new Promise((resolve) => {
      setTimeout(() => {
        minioClient.getObject(BUCKET_NAME, OBJECT_NAME, (err, dataStream) => {
          if (err) {
            console.log(`✓ Read ${i} correctly failed (object deleted):`, err.code);
            resolve({ type: 'read', success: true, operation: i, expectedError: true });
            return;
          }

          let data = '';
          dataStream.on('data', (chunk) => { data += chunk; });
          dataStream.on('end', () => {
            console.log(`✓ Read ${i} completed before delete`);
            resolve({ type: 'read', success: true, operation: i });
          });
          dataStream.on('error', (err) => {
            console.log(`✓ Read ${i} error (race condition):`, err.code);
            resolve({ type: 'read', success: true, operation: i, expectedError: true });
          });
        });
      }, i * 10); // Stagger the reads slightly
    });

    promises.push(promise);
  }

  await Promise.all(promises);
}

// Test 4: Concurrent operations on multiple objects
async function testConcurrentMultipleObjects() {
  console.log('\n=== Test 4: Concurrent Operations on Multiple Objects ===');

  const promises = [];
  const objectCount = 20;

  for (let i = 0; i < objectCount; i++) {
    const objectName = `test-object-${i}.txt`;
    const content = `Content for object ${i}`;

    const promise = minioClient.putObject(
      BUCKET_NAME,
      objectName,
      Buffer.from(content),
      content.length
    )
    .then(() => {
      console.log(`✓ Created object ${i}`);
      return { success: true, operation: i };
    })
    .catch((err) => {
      console.error(`✗ Failed to create object ${i}:`, err.message);
      return { success: false, operation: i, error: err.message };
    });

    promises.push(promise);
  }

  const results = await Promise.all(promises);
  const failures = results.filter(r => !r.success);

  console.log(`\nCreated: ${results.length - failures.length}/${results.length} objects`);
  if (failures.length > 0) {
    console.log(`Failures: ${failures.length}`);
  }
}

// Test 5: Rapid sequential operations on same object
async function testRapidSequentialOperations() {
  console.log('\n=== Test 5: Rapid Sequential Operations ===');

  for (let i = 0; i < 20; i++) {
    try {
      const content = `Rapid operation ${i}`;
      await minioClient.putObject(
        BUCKET_NAME,
        OBJECT_NAME,
        Buffer.from(content),
        content.length
      );
      console.log(`✓ Rapid write ${i} completed`);
    } catch (err) {
      console.error(`✗ Rapid write ${i} failed:`, err.message);
    }
  }
}

// Main execution
async function main() {
  console.log('MinIO Resource Lock Issue Reproduction\n');
  console.log('Connecting to MinIO...');

  try {
    await ensureBucket();

    // Run all tests
    await testConcurrentWrites();
    await testConcurrentReadWrite();
    await testConcurrentDeleteRead();
    await testConcurrentMultipleObjects();
    await testRapidSequentialOperations();

    console.log('\n=== All tests completed ===');
  } catch (err) {
    console.error('\nFatal error:', err);
    process.exit(1);
  }
}

// Run the tests
main();
