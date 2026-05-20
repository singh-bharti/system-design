High level Architecture:
** Core Flow **
User calls POST /api/shorten
-> server generates a unique short code (<= 10 chars)
-> stores mapping in Redis
-> returns short URL

    User visits GET /:shortCode
        -> Redis lookup (microseconds)
        -> 301 redirect to original URL

** Why Redis as the only data store? **
-> URL shortening is a pure key-value operation (shrtCode -> longUrl).
Redis gives O(1) read/writes with sub-millisecond latency
-> easily handles > 10000 operations per second on single modest instance
-> In-memory + optional persistence (RDB snapshots + AOF) gives durability without the overhead of MongoDB/PostgreSQL
-> Atomic increment (INCR) for the counter is lock-free and perfect for high concurrency.
-> MongoDB would add 5-10x latency and require sharding much earlier.

** Why counter + Base62 encoding for short codes? **
-> Guarantees zero collisions (each increment is unique and atomic via redis)
-> Produces the shortest possible URL-safe strings(alphanumeric only).
-> length is naturally <= 10. chars because 62^9 = 13.5 quadrillion URLs already fit in 9 characters
-> Predictable length growth
-> Why not hashing the long URL?
A: Hash collision requires extra storage + retry logic, which hurts performance at 10k req/s
-> Why not pure random string?
A: Require existence checks + retries on collision (adds latency and complexity).
Counter is simpler and faster.
-> Base62 alphabet (0-9a-zA-Z) is URL-safe, human readable and avoids confusing characters (0/O, 1/I) issues in some fonts).

** Why Node.js + Express + TypeScript? **
-> Node is event driven and non-blocking, perfect for I/O bound work (Redis calls)
A single thread easily handles thousands of concurrent requests.
-> Express is lightest, most battle-tested framework for APIs.
-> TypeScript adds type safety and catches bugs early- essential for production serives.
-> With clustering, onle server can use all CPU cores. Multiple instances behind Nginx/AWS ALB scale linearly.

** How it handles 10000 req/safe **
-> Each request = 1 redis call (< 0.5 ms)
-> A single Node instance on a 4-core machine easily does 15k + req/s for this workload.
-> Scale horizontally: runs 4-8 node instances sharing same Redis (single source of Truth)
-> No database bottlenecks, no locking, no heavy middleware.

** Persistence & Reliability **
-> Redis configured with RDB + AOF (append-only file) = survives restarts/crashes
-> In production: use Redis Sentinel or Redis cluster for high availability.

** Security & Edge Cases handled **
-> URL validation
-> Short code
-> 301 permanent redirect
-> Error handling & json responses
