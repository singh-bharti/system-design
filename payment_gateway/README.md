High level architecture:
**_ Core Flow: _**

1. Merchant /e-commerce frontend ->
   POST /v1/payments (initiate) with idempotency-key header
2. API Gateway + Payment Initiation Service (Node/Express) validates ->
   Checks idempotency in redis
   -> stores pending transactions
   -> returns transaction ID instantly (< 50 ms)
3. Event is published to Kafka (async).
4. Payment Processor Workers consumes Kafka
   -> call acquirer (Razorpay/Stripe/banks/UPI)
   -> update ledger
   ->send webhook
5. merchant polls /v1/payments/:id or receives webhook

**_ Why microservices + Event driven(kafka) + Redis: _**

1. 1M RPS(request per second) is impossible synchronously - bank/UPI calls are slow and rate-limited. initiation must be blazing fast and stateless: procesing is decoupled via kafka.
2. Kafka handles millions of messages/sec and absorbs spikes (exactly like RazorPay during flash sales)
3. Redis Cluster does O(1) idempotency, rate-limiting, and caching at >1M ops/sec.
4. Node.js is perfect for initiation layer(non-blocking I/O, handles 10k-50k RPS per instance easily). Horizontal scaling (Kubernetes) gets you to 1M+ RPS with ~50-200 pods.
5. Double entry ledger ensures accounting accuracy(no money disappears).
6. Multi-region active-active deployment (with global load balancer) guarantees availability even if one region fails.

**_ Scalability Strategy for 1M RPS: _**

1. Horizontal scaling everywhere: API Gateway + Node serivces auto-scale via Kubernetes HPA (CPU/memory-based).
2. Sharded everything: Redis Cluster, Kafka partitions(100+ partitions), DB sharded by transcation_id or merchant_id.
3. Caching & Rate Limiting: Redis limits per-IP/merchant to prevent abuse.
4. Circuit Breakers (via opossum or similar): If any acquirer fails, fallback to secondary processor.
5. Pre-warming & Capacity Planning: Auto-scale triggers at 60% load; pre-scale before sales.
6. Real-world proof: Razorpay handled 1500+ RPS flash sales with similar patterns; Stripe/PayPal handle millions using async + sharding.

**_Number of APId/ Endpoints (Minimal & Focused): _**

1. 4 public endpoints only (keeps surface area tiny and secure):
   1.1 POST /v1/payments - Initiate payment (idempotent)
   1.2 GET /v1/payments/:id - Get status
   1.3 POST /v1/webhooks - Acquirer webhooks (for real processors)
   1.4 POST /v1/refunds - Process refunds (idempotent)
2. Internal: kafka topics + worker services

**_Persisitence & Reliability: _**

1. Databases: CockroachDB/ YugabyteDB (distributed SQL, ACID, auto-sharding) for transactions + ledger.
2. Kafka: At-least-once delivery + consumer idempotency.
3. Multi-AZ + Multi-Region: Failover in <10s
4. Backups: Daily snapshots + point-in-time recovery.

**_ Edge cases & validation handled: _**

Category: Idempotency
Edge Cases Covered: Double-click, network retry, duplicate requests  
How Handled: Idempotency-key (UUID) + Redis lock + exact-match check

Category:Concurrency
Edge Cases Covered: 1M simultaneous payments
How Handled: Redis atomic ops + Kafka buffering

Category: Failures
Edge Cases Covered: Network timeout, bank downtime, acquirer 5xx, partial success
How Handled: Circuit breaker + retry queue + compensation (refund on failure)

Category: Fraud / Security
Edge Cases Covered: Invalid card, stolen credentials, velocity attacks
How Handled: Basic rules + tokenization (PCI) + rate limiting

Category: Business Rules
Edge Cases Covered: Amount ≤0, unsupported currency/payment method, expired card/UPI
How Handled: Strict validation + business checks

Category: Data Issues
Edge Cases Covered: Duplicate transactions, refund after success, insufficient funds
How Handled: Ledger checks + status machine (PENDING → SUCCESS/FAILED)

Category: High Traffic
Edge Cases Covered: Spike → overload, slow DB
How Handled: Async + queues + Redis hot path + graceful degradation

Category: Compliance
Edge Cases Covered: PCI DSS, exactly-once semantics
How Handled: Tokenization + idempotency + audit logs

All inputs are sanitized, amounts use integers (paise/cents) to avoid floating-point errors.
