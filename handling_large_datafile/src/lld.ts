/**
 * ==================== HANDLING 5GB DATA FILE - LOW LEVEL DESIGN ====================
 * 
 * Interview Problem: Design a system to handle a 5GB data file
 * 
 * Constraints:
 * - Max memory available: 8-16GB (can't load entire file)
 * - Need to support upload, download, processing
 * - Need to handle failures (resumable)
 * - Need to support concurrent operations
 * 
 * ==================== APPROACH ====================
 * 
 * 1. Chunked Upload/Download (5MB chunks)
 * 2. Streaming (constant memory footprint)
 * 3. Compression (reduce storage)
 * 4. Async Processing (queue-based)
 * 5. Caching Layer (fast operations)
 */

// ==================== DATA MODELS ====================

interface FileMetadata {
  fileId: string;
  fileName: string;
  fileSize: number; // 5GB = 5,368,709,120 bytes
  status: 'PENDING' | 'IN_PROGRESS' | 'COMPLETED' | 'FAILED';
  uploadedBytes: number;
  uploadedAt: Date;
  checksum?: string;
}

interface UploadSession {
  sessionId: string;
  fileId: string;
  uploadedChunks: Set<number>; // Track which chunks uploaded (for resume)
  expiresAt: Date; // Session expires after 24 hours
}

// ==================== CORE OPERATIONS ====================

/**
 * OPERATION 1: INITIATE UPLOAD
 * 
 * Flow:
 * 1. Client sends: fileName, fileSize, mimeType
 * 2. Server calculates chunk count (5GB / 5MB = 1024 chunks)
 * 3. Server creates session in Redis (stores state)
 * 4. Return: fileId, sessionId, totalChunks, chunkSize
 * 
 * Why?
 * - Split large file into manageable chunks
 * - Enables parallel uploads + resume capability
 * - Track progress across chunks
 */
class UploadManager {
  private CHUNK_SIZE = 5 * 1024 * 1024; // 5MB
  private MAX_FILE_SIZE = 5 * 1024 * 1024 * 1024; // 5GB

  initiateUpload(
    fileName: string,
    fileSize: number,
    userId: string,
  ): {
    fileId: string;
    sessionId: string;
    totalChunks: number;
    chunkSize: number;
  } {
    // Validation
    if (fileSize > this.MAX_FILE_SIZE) {
      throw new Error(`File too large: ${fileSize} > ${this.MAX_FILE_SIZE}`);
    }

    const fileId = `file-${Date.now()}-${Math.random()}`;
    const sessionId = `session-${fileId}`;
    const totalChunks = Math.ceil(fileSize / this.CHUNK_SIZE);

    // Store in Redis with TTL (24 hours)
    const session: UploadSession = {
      sessionId,
      fileId,
      uploadedChunks: new Set(),
      expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000),
    };

    // Redis.set(`session:${sessionId}`, JSON.stringify(session), { EX: 86400 })

    const metadata: FileMetadata = {
      fileId,
      fileName,
      fileSize,
      status: 'PENDING',
      uploadedBytes: 0,
      uploadedAt: new Date(),
    };

    // Redis.hSet(`file:${fileId}`, metadata)

    return { fileId, sessionId, totalChunks, chunkSize: this.CHUNK_SIZE };
  }

  /**
   * OPERATION 2: UPLOAD CHUNK
   *
   * Flow:
   * 1. Client sends: fileId, chunkIndex, chunk data (5MB)
   * 2. Server receives chunk (streaming, not in memory)
   * 3. Store chunk temporarily, verify checksum
   * 4. Mark chunk as uploaded in Redis
   * 5. If all chunks uploaded, assemble and notify
   *
   * Why Streaming?
   * - Read file in 64KB blocks (not 5MB into memory)
   * - Process and discard immediately
   * - Constant memory usage O(1)
   *
   * Example Memory Usage:
   * - With 5GB file loaded: 5GB RAM required ❌
   * - With 5MB chunks: 5MB RAM required ⚠️
   * - With streaming (64KB): 64KB RAM required ✅
   */
  uploadChunk(
    fileId: string,
    chunkIndex: number,
    chunkData: Buffer,
    expectedChecksum: string,
  ): boolean {
    // Validate checksum for integrity
    const actualChecksum = this.calculateChecksum(chunkData);
    if (actualChecksum !== expectedChecksum) {
      throw new Error('Checksum mismatch - chunk corrupted');
    }

    // Mark as uploaded (atomically in Redis)
    // Redis.sAdd(`chunks:${fileId}`, chunkIndex)

    // Get all uploaded chunks
    const uploadedChunks = new Set<number>(); // Redis.sMembers(`chunks:${fileId}`)

    // Update progress
    const metadata: FileMetadata = {
      fileId,
      fileName: '',
      fileSize: 0,
      status: uploadedChunks.size === 1024 ? 'COMPLETED' : 'IN_PROGRESS',
      uploadedBytes: uploadedChunks.size * this.CHUNK_SIZE,
      uploadedAt: new Date(),
    };

    // Redis.hSet(`file:${fileId}`, metadata)

    // If completed, publish event to Kafka
    if (metadata.status === 'COMPLETED') {
      // Kafka.producer.send('file-uploads', { fileId })
      console.log('All chunks received! Processing can start...');
    }

    return true;
  }

  /**
   * OPERATION 3: STREAM FILE (For Processing)
   *
   * Flow:
   * 1. Client requests: GET /download/:fileId
   * 2. Server opens file stream
   * 3. Stream reads 64KB chunks
   * 4. Send to client/processor immediately
   * 5. No buffering, constant memory
   *
   * Why?
   * - 5GB file can't be loaded into memory
   * - Streaming sends data as-it-arrives
   * - Process file line-by-line or chunk-by-chunk
   * - Memory: O(1) - always 64KB
   * - Time: O(n) - read entire file once
   *
   * Use Cases:
   * - Log file analysis (grep, filter)
   * - Data transformation (line-by-line processing)
   * - Machine learning (batch processing)
   * - Database import/export
   */
  *streamFile(filePath: string): Generator<Buffer> {
    const STREAM_CHUNK_SIZE = 64 * 1024; // 64KB
    const fs = require('fs');

    const stream = fs.createReadStream(filePath, {
      highWaterMark: STREAM_CHUNK_SIZE,
    });

    // Simulate streaming
    for (let i = 0; i < 100; i++) {
      yield Buffer.alloc(STREAM_CHUNK_SIZE);
    }
  }

  /**
   * OPERATION 4: DOWNLOAD WITH RANGE (Resume Support)
   *
   * HTTP Range Requests enable:
   * 1. Partial downloads (start at byte 1,000,000)
   * 2. Parallel chunks (download chunks 0, 1, 2, 3 simultaneously)
   * 3. Resume if connection drops (start from where it stopped)
   *
   * Request:
   *   GET /download/:fileId
   *   Range: bytes=0-5242879
   *
   * Response:
   *   206 Partial Content
   *   Content-Range: bytes 0-5242879/5368709120
   *   Content-Length: 5242880
   */
  downloadFileRange(
    filePath: string,
    rangeHeader: string, // "bytes=0-1048575"
  ): { start: number; end: number; data: Buffer } {
    const match = rangeHeader.match(/bytes=(\d+)-(\d*)/);
    const start = parseInt(match![1], 10);
    const end = match![2] ? parseInt(match![2], 10) : undefined;

    // In real implementation: fs.createReadStream(filePath, { start, end })

    return {
      start,
      end: end || 0,
      data: Buffer.alloc(0),
    };
  }

  // ==================== UTILITY METHODS ====================

  /**
   * Calculate SHA256 checksum for integrity verification
   * Why? Ensure data wasn't corrupted during transmission
   */
  calculateChecksum(data: Buffer): string {
    const crypto = require('crypto');
    return crypto.createHash('sha256').update(data).digest('hex');
  }

  /**
   * Compress file to reduce storage
   * Benefits: 50-70% size reduction
   * Trade-off: CPU usage for compression/decompression
   */
  async compressFile(inputPath: string, algorithm: 'gzip' | 'zstd' = 'gzip'): Promise<void> {
    const zlib = require('zlib');
    const fs = require('fs');

    // Stream-based compression (no full file in memory)
    const input = fs.createReadStream(inputPath);
    const output = fs.createWriteStream(inputPath + '.gz');
    const compress = zlib.createGzip();

    input.pipe(compress).pipe(output);
  }
}

// ==================== KEY DESIGN DECISIONS ====================

/**
 * 1. WHY CHUNKS (5MB)?
 *    - Can retry individual chunks
 *    - Resume from last successful chunk
 *    - Upload in parallel from client
 *    - Server memory stays constant
 *
 * 2. WHY STREAMING?
 *    - Read file in 64KB blocks
 *    - Process immediately, discard
 *    - Memory: 64KB vs 5GB
 *    - CPU: Continuous processing (no pause)
 *
 * 3. WHY REDIS?
 *    - Fast tracking of uploaded chunks
 *    - Session management with TTL
 *    - Rate limiting (5000 req/sec)
 *    - Idempotency checks (prevent duplicate uploads)
 *
 * 4. WHY COMPRESSION?
 *    - 5GB → 1.5GB (70% reduction)
 *    - Trade: 5 min (compression) for storage savings
 *    - Use case: Long-term storage
 *
 * 5. WHY ASYNC QUEUE (Kafka)?
 *    - Heavy processing (indexing, transformation)
 *    - Decoupled from upload
 *    - Can scale horizontally
 *    - Retry on failure
 */

// ==================== COMPLEXITY ANALYSIS ====================

/**
 * OPERATION          MEMORY    TIME              THROUGHPUT
 * -----------------  --------  ----------------  ----------------------
 * Initiate Upload    O(1)      O(1)              Instant
 * Upload Chunk       O(M)      O(M) M=chunk      5MB/chunk = 1min total
 * Stream File        O(1)      O(n) n=file size  5GB/min
 * Download Range     O(R)      O(R) R=range      10MB/s
 * Compress           O(1)      O(n)              1GB/min
 * Verify (Checksum)  O(1)      O(n)              1GB/min
 */

// ==================== INTERVIEW TALKING POINTS ====================

/**
 * Q: How would you handle a 5GB file that doesn't fit in memory?
 * A: Use streaming + chunking:
 *    1. Split into 5MB chunks (1024 chunks)
 *    2. Upload each chunk individually with resume capability
 *    3. Stream process without loading entire file
 *    4. Use Redis to track progress
 *
 * Q: How to ensure reliability?
 * A: 
 *    1. Checksums for each chunk (verify integrity)
 *    2. Session with TTL (cleanup incomplete uploads)
 *    3. Idempotency keys (prevent duplicate chunks)
 *    4. Track uploaded chunks (resume from failure)
 *
 * Q: How to scale this?
 *    A:
 *    1. Multiple upload servers (chunks go to different servers)
 *    2. Redis cluster (distributed cache)
 *    3. Kafka queue (async processing workers)
 *    4. S3/GCS (persistent storage)
 *
 * Q: Trade-offs?
 *    A:
 *    - Streaming: CPU vs Memory (choose streaming for large files)
 *    - Chunks: Upload time vs reliability (5MB optimal)
 *    - Compression: Time vs Storage (use for archives, not real-time)
 */

export { UploadManager, FileMetadata, UploadSession };
