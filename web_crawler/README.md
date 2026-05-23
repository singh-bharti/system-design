# Simple Web Crawler System Design

## 1. Overview

A web crawler is a bot that systematically scours the World Wide Web (WWW) for content, starting from a pool of seed URLs. It saves the content in a data store for later use. Efficient storage and retrieval are critical for a robust system.

```
Seed URLs → Web Crawler → HTML Parser → Extracted Data → Data Store
                ↓
            URL Frontier
                ↓
            URL Deduplication
```

### Key Benefits:
1. **Web page testing** - Automated testing across multiple pages
2. **Web page monitoring** - Track changes and updates
3. **Site mirroring** - Create copies of websites
4. **Copyright infringement checks** - Detect duplicated content
5. **Search engine indexing** - Build search indexes
6. **SEO analysis** - Analyze website structure and content

---

## 2. Functional Requirements

1. **Crawl URLs**: Given a set of seed URLs, the system should be able to crawl all accessible pages starting from those URLs
2. **Extract links**: Parse HTML content and extract all links for further crawling
3. **Handle pagination**: Follow pagination links to crawl all pages in a sequence
4. **Respect robots.txt**: Check and respect the robots.txt file of each domain
5. **Follow redirects**: Handle HTTP redirects (301, 302, 303, 307, 308)
6. **Store content**: Store the fetched HTML content with metadata (URL, timestamp, status code)
7. **Error handling**: Handle network errors, timeouts, and invalid URLs gracefully
8. **Duplicate detection**: Avoid crawling the same URL multiple times

---

## 3. Non-Functional Requirements

1. **Scalability**: Ability to crawl millions of pages across different domains
2. **Performance**: Fast crawling with low latency (target: 1000s of pages/minute)
3. **Reliability**: Handle failures gracefully and resume from checkpoints
4. **Politeness**: Respect server resources; implement rate limiting and delays between requests
5. **Availability**: High availability with fault tolerance
6. **Storage Efficiency**: Efficient use of storage for large volumes of web content
7. **Concurrency**: Crawl multiple pages in parallel across multiple workers

---

## 4. System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Seed URLs                                │
└───────────────────────────┬─────────────────────────────────────┘
                            │
            ┌───────────────▼──────────────────┐
            │   URL Frontier Queue             │
            │  (Priority/BFS based)            │
            └───────────────┬──────────────────┘
                            │
      ┌─────────────────────┴──────────────────────────┐
      │                                                 │
      ▼                                                 ▼
┌──────────────────┐                        ┌──────────────────┐
│  Crawler Worker  │ ◄─── Distributed ──► │  Crawler Worker  │
│   (Thread Pool)  │        Coordination   │   (Thread Pool)  │
└────────┬─────────┘                        └────────┬─────────┘
         │                                           │
         ├──────────────────┬──────────────────┬─────┤
         │                  │                  │     │
         ▼                  ▼                  ▼     ▼
    ┌──────────┐  ┌──────────────┐  ┌───────────┐  ┌─────────────┐
    │ Fetcher  │  │URL Dedup     │  │Parser &   │  │Rate Limiter │
    │(HTTP)    │  │(Bloom Filter)│  │Extractor  │  │ (Token)     │
    └────┬─────┘  └──────────────┘  └─────┬─────┘  └─────────────┘
         │                                 │
         └────────────────┬────────────────┘
                          │
              ┌───────────▼─────────────┐
              │   Content Indexer       │
              │  (Transform & Filter)   │
              └───────────┬─────────────┘
                          │
    ┌─────────────────────┴─────────────────────┐
    │                                           │
    ▼                                           ▼
┌──────────────────┐                 ┌──────────────────┐
│   Document DB    │                 │  S3 / Blob       │
│  (Metadata)      │                 │  Storage (Raw)   │
└──────────────────┘                 └──────────────────┘
```

---

## 5. Component Details

### 5.1 URL Frontier
- **Purpose**: Queue of URLs to be crawled
- **Implementation**: Priority queue (BFS or priority-based)
- **Features**: 
  - Domain-based bucketing (one URL per domain at a time)
  - Priority levels for important domains
  - Persistence for recovery

### 5.2 Fetcher
- **Purpose**: Download HTML content from URLs
- **Features**:
  - HTTP client with timeout handling
  - Support for redirects
  - Custom user-agent
  - Connection pooling
  - Respect for robots.txt and sitemap.xml

### 5.3 URL Deduplicator
- **Purpose**: Avoid re-crawling same URLs
- **Implementation Options**:
  - **Bloom Filter**: Fast, memory-efficient, false positives allowed
  - **Hash Set**: Slower but accurate
  - **Database**: For distributed systems
- **Collision handling**: Map URL to canonical form (remove query params, trailing slashes)

### 5.4 Parser & Link Extractor
- **Purpose**: Extract links and content from HTML
- **Libraries**: BeautifulSoup, jsoup, Jsdom
- **Extract**:
  - All `<a>` href links
  - Meta information
  - Title, description, keywords
  - Structured data (JSON-LD, microdata)

### 5.5 Rate Limiter
- **Purpose**: Respect server resources and comply with robots.txt
- **Strategies**:
  - **Token Bucket**: Allow N requests per time window per domain
  - **Delay**: Fixed delay between requests to same domain (e.g., 1-2 seconds)
  - **Politeness**: Follow crawl-delay from robots.txt

### 5.6 Storage
- **Metadata Store** (PostgreSQL/MongoDB):
  - URL, fetch time, status code, content length, last modified
- **Content Store** (S3/GCS):
  - Raw HTML content
  - Compressed for efficiency

---

## 6. Algorithm Flow

```
1. Initialize URL Frontier with seed URLs
2. While URL Frontier is not empty:
   a. Dequeue URL from frontier
   b. Check if URL already crawled (Bloom Filter) → Skip if yes
   c. Check robots.txt for URL → Skip if disallowed
   d. Apply rate limiting for domain
   e. Fetch URL with timeout
   f. If successful:
      - Parse HTML
      - Extract all links
      - Store metadata
      - Store content
      - Add new URLs to frontier (if within scope)
   g. If failed:
      - Log error
      - Retry with exponential backoff (max 3 retries)
3. Graceful shutdown with checkpoint save
```

---

## 7. Tradeoffs

| Aspect | Choice | Tradeoff |
|--------|--------|----------|
| **URL Deduplication** | Bloom Filter | Fast, low memory but has false positives (acceptable) |
| | Hash Set | No false positives but higher memory |
| **Crawl Strategy** | BFS | Breadth-first exploration, less depth bias |
| | DFS | Depth-first, faster for complete site crawling |
| | Priority Queue | Intelligent ordering, requires priority assignment |
| **Content Storage** | S3/Blob Store | Unlimited scalability, higher cost |
| | Database CLOB | Limited scalability, lower cost |
| **Concurrency** | Multi-threaded | Simpler implementation, shared memory issues |
| | Multi-process | Better isolation, higher overhead |
| **Parsing** | Server-side (static) | Fast, no JavaScript execution |
| | With JS rendering | Accurate but 10x slower, higher resources |
| **Politeness** | Strict (2-5s delay) | Respect servers, slower crawling |
| | Loose (no delay) | Fast but risk of blocking, ethical issues |

---

## 8. Resource Estimation

### 8.1 Compute Resources
Assume crawling **100 million URLs** over **30 days**:

**Throughput Calculation:**
- URLs per day = 100M ÷ 30 = 3.33M URLs/day
- URLs per second = 3.33M ÷ 86400 = 38.6 URLs/sec ≈ 40 URLs/sec

**Network I/O (assuming avg 200KB per page):**
- Total data = 100M × 200KB = **20TB**
- Data per second = 20TB ÷ 2.59M sec = **7.7 MB/sec**

**Crawler Servers:**
- Avg fetch time = 2-5 seconds (including network, parse, store)
- Assume 3 second avg per URL (with rate limiting)
- Parallelism needed = 40 URLs/sec × 3 sec = **120 concurrent requests**
- Crawler instances needed = 120 / 20 concurrent per instance = **6 instances** (with redundancy = 10)

**CPU per Crawler:**
- Parsing: ~10ms per page
- Extraction: ~5ms per page
- Total: ~15ms per page
- For 40 URLs/sec: 40 × 15ms = 600ms CPU per sec = ~0.6 CPU cores
- Per instance (20 URLs/sec): 0.3 cores
- **Total: 10 instances × 0.3 = 3 CPU cores** (t3.medium instances)

### 8.2 Storage Resources

**Content Storage:**
- 100M pages × 200KB avg = 20TB (compressed ≈ 5TB)
- Monthly cost (S3): 5TB × $0.023/GB = **~$115/month**

**Metadata Storage:**
- Per URL metadata: ~500 bytes (URL, timestamp, status, headers)
- 100M × 500B = 50GB
- Easily fits in single PostgreSQL RDS (db.t3.medium: 1TB)
- **Cost: ~$100/month**

### 8.3 Network Bandwidth
- Egress: 7.7 MB/sec × 2.59M sec/month = ~20TB/month
- S3 egress cost: 20TB × $0.09/GB = **~$1,800/month**
- Ingress (free): N/A

### 8.4 Memory Per Crawler
- Bloom Filter (100M URLs): ~12.5MB
- URL Queue (in-memory): ~1GB
- HTTP connection pool: ~50MB
- Parser buffers: ~500MB
- **Total per instance: ~2GB** (allocate 4GB for safety)

### 8.5 Summary Monthly Cost
| Component | Cost |
|-----------|------|
| 10 Crawler Instances (t3.medium) | $600 |
| RDS PostgreSQL (db.t3.medium) | $100 |
| S3 Storage (5TB) | $115 |
| S3 Egress (20TB) | $1,800 |
| **Total** | **~$2,615/month** |

---

## 9. Assumptions

### 9.1 System Constraints
1. **Crawl scope is limited**: Only crawl specific domains or domains matching patterns (not unlimited web)
2. **Target**: Crawl within a controlled set of sites, not the entire internet
3. **Language**: Focus on English content (or specify language)
4. **Content types**: Focus on HTML text, not heavy media (video, images only metadata)

### 9.2 Technical Assumptions
1. **Average page size**: 200KB (includes HTML, CSS, JS, but not large media)
2. **Successful crawl rate**: 95% (5% failures: timeouts, 404s, blocks)
3. **Average fetch time**: 2-5 seconds per URL (including network latency + parsing)
4. **Duplicate URLs**: 20-30% of URLs are duplicates or already crawled
5. **Link extraction**: Average 50 links per page

### 9.3 Rate Limiting Assumptions
1. **Domain politeness**: 1-2 second delay between requests to same domain
2. **robots.txt compliance**: 100% adherence
3. **User-agent**: Identify as crawler (e.g., "MyBot/1.0")
4. **No blocking**: Assume servers won't actively block or CAPTCHA

### 9.4 Reliability Assumptions
1. **Transient failures**: Will retry up to 3 times with exponential backoff
2. **Permanent failures**: 404, 403, 410 are treated as permanent (not retried)
3. **Network partition**: System can handle temporary network unavailability
4. **Data loss**: Acceptable to lose in-memory frontier; persist to disk for recovery

### 9.5 Deployment Assumptions
1. **Infrastructure**: Cloud-based (AWS, GCP, Azure)
2. **Scalability**: Horizontal scaling by adding more crawler instances
3. **Monitoring**: Use CloudWatch, Prometheus for metrics
4. **Logging**: Centralized logging (ELK stack or CloudWatch)

---

## 10. Implementation Considerations

### 10.1 Configuration
```yaml
crawler:
  seed_urls:
    - https://example.com
    - https://example2.com
  max_pages_per_domain: 1000
  crawl_delay_seconds: 2
  connection_timeout: 10
  read_timeout: 30
  max_retries: 3
  crawl_depth: 5
  respect_robots_txt: true
  user_agent: "MyBot/1.0 (+http://mybot.com)"
```

### 10.2 Error Handling
- **Timeout**: Retry with exponential backoff
- **DNS resolution failure**: Mark domain as unavailable for 1 hour
- **HTTP 429 (Too Many Requests)**: Increase crawl delay
- **HTTP 403/401**: Skip URL
- **HTTP 404**: Mark as not found, don't retry

### 10.3 Monitoring Metrics
- URLs crawled per second
- Crawl success rate (%)
- Average fetch time (ms)
- Storage usage (GB)
- CPU and memory utilization
- Queue depth (pending URLs)
- Domain distribution

---

## 11. Future Enhancements

1. **JavaScript Rendering**: Use headless browser for JavaScript-heavy sites
2. **Distributed Crawling**: Multi-region deployment for faster global crawling
3. **Machine Learning**: Predict page importance for smarter prioritization
4. **Change Detection**: Only recrawl pages that have changed
5. **Content Deduplication**: Detect near-duplicate content
6. **API Crawling**: Support for REST/GraphQL APIs
7. **Language Detection**: Automatically detect and filter by language