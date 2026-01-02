# MinIO Lock Issue Reproduction

This project reproduces resource lock issues in MinIO using both Node.js and Java.

## Prerequisites

- Docker and Docker Compose
- (Optional) Node.js for running tests locally
- (Optional) Java 11+ and Maven for running tests locally

## Quick Start

### Using Docker (Recommended)

```bash
# Start MinIO and Java test environment
docker-compose up -d

# Run Java tests in container
./run-java-test.sh

# Or manually:
docker-compose exec java-test mvn clean compile exec:java

# Run Node.js tests in container (if needed)
docker-compose exec java-test node reproduce-lock.js
```

### Running Locally

#### Java Tests
```bash
# Make sure MinIO is running
docker-compose up -d minio

# Run Java tests locally
mvn clean compile exec:java
```

#### Node.js Tests
```bash
# Make sure MinIO is running
docker-compose up -d minio

# Install dependencies
npm install

# Run tests
npm test
```

## Services

The docker-compose setup includes:

- **minio**: MinIO server
  - S3 API: http://localhost:9000
  - Web Console: http://localhost:9001
  - Credentials: minioadmin / minioadmin

- **java-test**: Java runtime with Maven
  - Pre-configured to connect to MinIO
  - Maven cache persisted in volume

## Test Scenarios

Both implementations test the following scenarios:

1. **Concurrent Writes** - Multiple simultaneous writes to the same object
2. **Concurrent Read/Write** - Reading and writing the same object simultaneously
3. **Concurrent Delete/Read** - Deleting an object while other threads try to read it
4. **Multiple Objects** - Creating multiple objects concurrently
5. **Rapid Sequential** - Fast sequential writes to trigger race conditions

## Useful Commands

```bash
# View MinIO logs
docker-compose logs -f minio

# View Java test container logs
docker-compose logs -f java-test

# Access Java container shell
docker-compose exec java-test bash

# Stop all services
docker-compose down

# Stop and remove volumes
docker-compose down -v

# Rebuild and restart
docker-compose up -d --build
```

## Configuration

### Java Configuration
- Endpoint: Set via `MINIO_ENDPOINT` environment variable (defaults to http://localhost:9000)
- Modify concurrent operations in `ReproduceLock.java:25`

### Node.js Configuration
- Endpoint: Hardcoded in `reproduce-lock.js`
- Modify concurrent operations in `reproduce-lock.js:11`

## Troubleshooting

**Connection refused errors:**
```bash
# Make sure MinIO is running
docker-compose ps

# Restart if needed
docker-compose restart minio
```

**Maven dependency issues:**
```bash
# Clear Maven cache and rebuild
docker-compose exec java-test mvn clean
docker-compose down -v
docker-compose up -d
```

**Port already in use:**
```bash
# Check what's using port 9000 or 9001
lsof -i :9000
lsof -i :9001

# Stop conflicting services or modify ports in docker-compose.yml
```
