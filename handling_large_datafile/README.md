# System Design: Handling 5GB Data File

Interview-focused explanation covering High-Level Design (HLD) and Low-Level Design (LLD).

**Read:** [src/lld.ts](src/lld.ts) for code examples and implementation details.

## Problem Statement

**Design a system to efficiently handle a 5GB data file with constraints:**
- Memory limited (8-16GB available)
- Need upload, download, processing capabilities
- Must support resume on failure
- Should handle concurrent operations

---

## High-Level Design (HLD)

### Architecture Overview

```
┌─────────────────┐
│  Client         │
│  (Upload 5GB)   │
└────────┬────────┘
         │ 
         ├─ Chunk 0 (5MB) → Server
         ├─ Chunk 1 (5MB) → Server
         ├─ Chunk 2 (5MB) → Server (in parallel)
         └─ ... (total 1024 chunks)
         │
┌────────▼─────────────────────────────────┐
│  API Server (Stateless)                  │
│  - Rate Limit: 5000 req/sec per user     │
│  - Validate, coordinate uploads          │
│  - Track progress in Redis               │
└────────┬─────────────────────────────────┘
         │
         ├──────────────┬──────────────┬──────────────┐
         │              │              │              │
    ┌────▼────┐  ┌─────▼────┐  ┌─────▼────┐  ┌─────▼────┐
    │  Redis  │  │  Kafka   │  │   File   │  │ Database │
    │ Session │  │  Queue   │  │ Storage  │  │ Metadata │
    │ Tracking│  │  Async   │  │  (5GB)   │  │          │
    └─────────┘  │  Jobs    │  └──────────┘  └──────────┘
                 └──────────┘
```

### Key Components

#### 1. **Chunked Upload** (Reliability + Resume)
- Split 5GB into 5MB chunks = 1024 chunks
- Upload each chunk independently
- Track uploaded chunks in Redis
- If client crashes → resume from chunk N+1

**Why 5MB chunks?**
- Small enough for quick upload
- Large enough to minimize overhead
- Fits in typical network buffer
- Can retry individual chunk quickly

#### 2. **Streaming Processing** (Memory Efficiency)
- Process file without loading entire 5GB into memory
- Read in 64KB blocks
- Process immediately, discard block
- Memory usage: Constant O(1) vs File Size O(n)

**Example:**
```
Without Streaming: Load 5GB → 5GB RAM used ❌
With Streaming:    Read 64KB → 64KB RAM used ✅
```

#### 3. **Session Management** (Resume Capability)
- Store session in Redis with 24-hour TTL
- Track: which chunks uploaded, timestamps, checksums
- If upload interrupted → client queries status
- Resume from where it left off

#### 4. **Async Queue** (Scalability)
- Once upload complete → publish event to Kafka
- Processing workers consume asynchronously
- Can compress, index, transform in parallel
- Decouple upload from processing

#### 5. **Caching Layer** (Performance)
- **Redis** for:
  - Session state (fast lookups)
  - Rate limiting (sliding window)
  - Idempotency checks (prevent duplicates)
  - Progress tracking

---

## Low-Level Design (LLD)

### Core Operations

#### **Operation 1: Initiate Upload**

```
Request:
  POST /uploads/initiate
  {
    "fileName": "data.csv",
    "fileSize": 5368709120,      // 5GB in bytes
    "mimeType": "text/csv",
    "userId": "user-123"
  }
  Header: Idempotency-Key: unique-key-123

Response (201):
  {
    "fileId": "file-abc-123",
    "sessionId": "session-xyz-789",
    "totalChunks": 1024,
    "chunkSize": 5242880           // 5MB
    "expiresAt": "2024-05-23T10:00Z"
  }
```

**Server Logic:**
```
1. Validate fileSize ≤ 5GB
2. Calculate chunks = ceil(5GB / 5MB) = 1024
3. Create session in Redis with TTL (24 hours)
4. Store file metadata
5. Return uploadSessionId for client
```

#### **Operation 2: Upload Chunk**

```
Request:
  POST /uploads/file-abc-123/chunks/0
  Binary data: 5MB chunk
  Header: Idempotency-Key: chunk-0-123

Response:
  {
    "fileId": "file-abc-123",
    "chunkIndex": 0,
    "uploadedChunks": 1,
    "totalChunks": 1024,
    "progress": 0.1%
  }
```

**Server Logic:**
```
1. Verify file exists
2. Receive 5MB chunk (stream, not in memory)
3. Calculate SHA256 checksum
4. Mark chunk as uploaded: Redis.sAdd(chunks:fileId, 0)
5. Get total uploaded: Redis.sCard(chunks:fileId)
6. Update progress in metadata
7. If all 1024 chunks received → publish "FILE_READY" event
```

#### **Operation 3: Stream File for Processing**

```
Request:
  GET /downloads/file-abc-123/stream

Response: (NDJSON - newline delimited JSON)
  {"processedLines": 1000, "progress": 0.1}
  {"processedLines": 2000, "progress": 0.2}
  ...
```

**Server Logic:**
```typescript
// Stream file 64KB at a time
readStream = fs.createReadStream(filePath, { 
  highWaterMark: 64 * 1024 
})

readStream.on('data', (chunk) => {
  // Process 64KB chunk
  processChunk(chunk)
  
  // Send progress update
  response.write(JSON.stringify(progress) + '\n')
})

// Memory: Always 64KB (constant O(1))
// Time: Read entire 5GB file once O(n)
```

#### **Operation 4: Download with Range (Resume)**

```
Request:
  GET /downloads/file-abc-123
  Header: Range: bytes=0-5242879

Response (206):
  HTTP/1.1 206 Partial Content
  Content-Range: bytes 0-5242879/5368709120
  Content-Length: 5242880

  [5MB of data]
```

**Benefits:**
- Client can request specific byte ranges
- If connection drops at byte 2M → resume from byte 2M
- Can download chunks in parallel

#### **Operation 5: Compression**

```
Request:
  POST /files/file-abc-123/compress
  { "algorithm": "gzip" }

Response:
  {
    "inputSize": "5.00 GB",
    "outputSize": "1.50 GB",
    "compressionRatio": "70%"
  }
```

**Why?**
- Reduce storage from 5GB → 1.5GB
- Trade: 5 minutes (compression) for storage savings
- Stream-based (no full file in memory)

---

## Design Decisions & Trade-offs

| Decision | Choice | Why | Trade-off |
|----------|--------|-----|-----------|
| **Chunk Size** | 5MB | Optimal balance | Larger = fewer requests, smaller = faster retry |
| **Processing Model** | Streaming | O(1) memory | Can't seek backward in file |
| **Session Storage** | Redis | Fast & distributed | Need Redis infrastructure |
| **Async Queue** | Kafka | Scalable workers | Adds complexity, eventual consistency |
| **Compression** | Gzip | Mature, standard | Slower than LZ4, faster than Zstd |
| **Checksum** | SHA256 | Secure, standard | Slower than MD5 (but acceptable) |

---

## Complexity Analysis

```
OPERATION              TIME        MEMORY        THROUGHPUT
─────────────────────  ──────────  ─────────────  ───────────────
Initiate Upload        O(1)        O(1)           Instant
Upload 1 Chunk         O(M)        O(1)           ~5 sec (1GB/s)
Stream Entire File     O(n)        O(1)           ~60 sec (5GB/min)
Download Range         O(r)        O(1)           Variable
Compress File          O(n)        O(1)           ~5 min (1GB/min)
Verify Checksum        O(n)        O(1)           ~60 sec (5GB/min)

n = 5GB file size
M = 5MB chunk size
r = range size
```

---

## Handling Failures

| Failure | Handling |
|---------|----------|
| **Chunk upload fails** | Retry that chunk (idempotency key) |
| **Connection drops** | Resume from last chunk (tracked in Redis) |
| **Session timeout** | User starts new upload |
| **Server crashes** | Sessions persist in Redis (durable) |
| **Corrupted chunk** | Checksum verification catches it, retry |
| **Out of disk space** | Cleanup old sessions, trigger alerts |

---

## Scaling Considerations

### Vertical Scaling (Single Machine)
- Already optimized: O(1) memory per operation
- Bottleneck: Network I/O, Disk I/O
- Can handle ~100 concurrent uploads on single machine

### Horizontal Scaling
```
Client A → Load Balancer → Server 1
Client B → Load Balancer → Server 2    (All share Redis + Kafka)
Client C → Load Balancer → Server 3
```

**Requirements:**
- **Shared Redis**: Session state
- **Shared Kafka**: Event queue for processing
- **Shared Storage**: S3/GCS for file persistence

---

## Key Interview Talking Points

### Q: How do you handle memory constraints with 5GB file?

**A:** Use streaming + chunking:
1. Never load entire file into memory
2. Read in 64KB blocks (stream)
3. Upload in 5MB chunks (client-side)
4. Memory usage: O(1) regardless of file size
5. Trade-off: Must process sequentially (no random access)

### Q: How do you support resume capability?

**A:** 
1. Track uploaded chunks in Redis (bitset)
2. Store session with 24-hour TTL
3. Client queries progress before resuming
4. Retry only missing chunks
5. Idempotency keys prevent duplicate processing

### Q: How to verify data integrity?

**A:**
1. SHA256 checksum per chunk
2. Verify on upload (quick failure detection)
3. Full file checksum after assembly
4. Compare with client's expected checksum
5. If mismatch → user must retry

### Q: How would you scale to handle 1000 concurrent uploads?

**A:**
1. Multiple API servers (stateless) behind load balancer
2. Redis cluster for distributed session storage
3. Kafka for async processing jobs
4. S3/GCS for persistent file storage
5. Database for metadata (PostgreSQL)

### Q: What's the main advantage of streaming?

**A:** 
- **Memory**: 64KB vs 5GB
- **Time**: Process while reading (no wait)
- **CPU**: Continuous processing (no spike)
- **Trade-off**: Must process sequentially

### Q: Why use Redis instead of database for sessions?

**A:**
- **Speed**: Redis is in-memory (microseconds vs milliseconds)
- **TTL**: Automatic expiry of sessions
- **Rate limiting**: Atomic increment operations
- **Idempotency**: Fast key lookups
- **Trade-off**: Volatile (need persistence elsewhere)

---

## System Design Summary

```
┌─────────────────────────────────────────────────────────────┐
│                    CLIENT SIDE                              │
│  1. Split 5GB into 5MB chunks (1024 chunks)                │
│  2. Calculate checksum per chunk                            │
│  3. Upload chunks in parallel (4 concurrent)                │
│  4. Retry failed chunks (idempotent)                        │
│  5. Resume from failure                                     │
└────────────────────┬────────────────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────────────────┐
│                  SERVER SIDE                                │
│  1. Receive chunk, verify checksum                          │
│  2. Track in Redis (chunk uploaded)                         │
│  3. Update progress                                         │
│  4. When complete → publish Kafka event                     │
└────────────────────┬────────────────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────────────────┐
│               PROCESSING SIDE (Async)                       │
│  1. Workers consume Kafka events                            │
│  2. Process file (streaming)                                │
│  3. Compress, index, transform                              │
│  4. Store results in database                               │
└─────────────────────────────────────────────────────────────┘
```

---

## Time Estimate for Interview

**For 1-hour interview:**
- HLD explanation: 20 minutes
- LLD deep-dive: 20 minutes
- Trade-offs & scaling: 15 minutes
- Q&A: 5 minutes

**Focus Areas:**
1. Why streaming for memory efficiency
2. How chunks enable resume
3. How to scale horizontally
4. Trade-offs (speed vs storage, simplicity vs reliability)
