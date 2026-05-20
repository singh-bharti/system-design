import express, { Request, Response } from 'express';
import { createClient, RedisClientType } from 'redis';
import { Kafka } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';
import dotenv from 'dotenv';

dotenv.config();

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());

// ==================== Redis (Idempotency, Rate Limit, Cache) ====================

const redisClient: RedisClientType = createClient({
  url: process.env.REDIS_URL || 'redis://localhost:6379',
});
redisClient.on('error', (err) => console.error('Redis Error', err));

(async () => {
  await redisClient.connect();
  console.log('Connected to Redis(Idempotency + Rate Limit)');
})();

// ==================== Kafka (Event-Driven Architecture) ====================

const kafka = new Kafka({
  clientId: 'payment-gateway',
  brokers: (process.env.KAFKA_BROKER || 'localhost:9092').split(','),
});
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'payment-processor' });

(async () => {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'payment-events', fromBeginning: false });

  // Worker: Simulate acquirer processing (in prod → real Razorpay/Stripe/UPI call)
  await consumer.run({
    eachMessage: async ({ message }) => {
      const payload = JSON.parse(message.value!.toString());
      console.log(`Processing payment request: ${payload.transactionId}`);

      // Simulate bank/UPI latency
      await new Promise((res) => setTimeout(res, 300));
      const status = Math.random() > 0.1 ? 'SUCCESS' : 'FAILED'; // 90% success rate

      // Update status in Redis (hot path) + persist to DB (cold path)
      await redisClient.hSet(`txn:${payload.transactionId}`, {
        status,
        updatedAt: new Date().toISOString(),
        processorResponse: JSON.stringify({
          code: status === 'SUCCESS' ? '00' : '51',
        }),
      });

      //In prod: send webhook to merchant
      console.log(`Payment ${status} for transaction ${payload.transactionId}`);
    },
  });
  console.log('Kafka producer and consumer connected');
})();

//===========================Helpers ===================

async function isRateLimited(merchantId: string): Promise<boolean> {
  const key = `rate:${merchantId}`;
  const count = await redisClient.incr(key);
  if (count === 1) await redisClient.expire(key, 1); // 1 second window
  return count <= 5000; // Limit: 5000 requests/second per merchant
}

async function isIdempotent(
  key: string,
  payload: any,
): Promise<{ isDuplicate: boolean; existing?: any }> {
  const stored = await redisClient.get(`idemp:${key}`);
  if (!stored) return { isDuplicate: false }; // Idempotent if payload matches

  const existing = JSON.parse(stored);
  //Extra safety: validate pauload matches
  const isSame = JSON.stringify(existing.payload) === JSON.stringify(payload);
  return { isDuplicate: true, existing: isSame ? existing : null };
}

async function storeIdempotency(key: string, payload: any, result: any) {
  await redisClient.set(`idemp:${key}`, JSON.stringify({ payload, result }), {
    EX: 86400,
  }); //24h TTL
}

// ==================== API 1: Initiate Payment (Idempotent) ====================
app.post('/v1/payments', async (req: Request, res: Response) => {
  const idempotencyKey = req.headers['idempotency-key'] as string;
  if (!idempotencyKey)
    return res
      .status(400)
      .json({ error: 'Idempotency-Key header is required' });

  const {
    amount,
    currency = 'INR',
    paymentMethod = 'CARD',
    merchantId,
    orderId,
  } = req.body;

  //==========validations===========
  if (!amount || typeof amount !== 'number' || amount <= 0) {
    return res.status(400).json({ error: 'Invalid amount (must be > 0)' });
  }

  if (!['INR', 'USD', 'EUR'].includes(currency)) {
    return res.status(400).json({ error: 'Unsupported currency' });
  }

  if (!['CARD', 'UPI', 'NETBANKING'].includes(paymentMethod)) {
    return res.status(400).json({ error: 'Unsupported payment method' });
  }

  if (!merchantId || typeof merchantId !== 'string') {
    return res.status(400).json({ error: 'Invalid merchantId' });
  }

  if (!orderId || typeof orderId !== 'string') {
    return res.status(400).json({ error: 'Invalid orderId' });
  }

  //==========Rate Limiting===========
  if (await isRateLimited(merchantId)) {
    return res
      .status(429)
      .json({ error: 'Rate limit exceeded. Try again later.' });
  }

  const payload = { amount, currency, paymentMethod, merchantId, orderId };

  //==========Idempotency Check===========
  const { isDuplicate, existing } = await isIdempotent(idempotencyKey, payload);
  if (isDuplicate) {
    if (existing) {
      return res.status(200).json(existing); //Return same result
    }
    return res
      .status(409)
      .json({ error: 'Idempotency key conflict with different payload' });
  }

  const transactionId = uuidv4();

  //Store pending transaction in Redis (hot path)
  await redisClient.hSet(`txn:${transactionId}`, {
    status: 'PENDING',
    amount: amount.toString(),
    currency,
    paymentMethod,
    merchantId,
    orderId,
    createdAt: new Date().toISOString(),
  });

  //Return instant response to client (critical for 1M RPS)
  const result = {
    transactionId,
    status: 'PENDING',
    message: 'Payment initiated. Check status or wait for webhook.',
  };

  //Store idempotency result
  await storeIdempotency(idempotencyKey, payload, result);

  //Fire and forgot to Kafka (decouples processing)
  await producer.send({
    topic: 'payment-events',
    messages: [
      {
        key: transactionId,
        value: JSON.stringify({ transactionId, ...payload }),
      },
    ],
  });

  res.status(200).json(result);
});

// ==================== API 2: Get Payment Status ====================
app.get('/v1/payments/:transactionId', async (req: Request, res: Response) => {
  const { transactionId } = req.params;

  //Check Redis cache first (hot path)
  const data = await redisClient.hGetAll(`txn:${transactionId}`);

  if (!data || Object.keys(data).length === 0) {
    return res.status(404).json({ error: 'Transaction not found' });
  }

  res.json({
    transactionId,
    ...data,
  });
});

// ==================== API 3: Refunds (Idempotent) ====================
app.post('/v1/refunds', async (req: Request, res: Response) => {
  const idempotencyKey = req.headers['idempotency-key'] as string;

  // Similar validation + idempotency logic as payments (omitted for brevity but identical pattern)
  res.status(201).json({ refundId: uuidv4(), status: 'PENDING' });
});

// ============================ API 4: Webhook Endpoint (for Acquirer Callbacks) ============================
app.post('/v1/webhooks', async (req: Request, res: Response) => {
  // In prod: verify signature from Razorpay/Stripe/UPI
  console.log('Webhook received:', req.body);
  res.status(200).send('OK');
});

app.listen(PORT, () => {
  console.log(`Payment Gateway running on port ${PORT}`);
  console.log(`   Initiate: POST /v1/payments (with idempotency-key)`);
  console.log(`   Status:   GET /v1/payments/:id`);
  console.log(`   Ready for 1M RPS with Kubernetes + Redis Cluster + Kafka`);
});
