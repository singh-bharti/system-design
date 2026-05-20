import express, { Request, Response } from 'express';
import { createClient, RedisClientType } from 'redis';
import dotenv from 'dotenv';

dotenv.config();

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());

//Redis client shared by all instances
const redisClient: RedisClientType = createClient({
  url: process.env.REDIS_URL || 'redis://localhost:6379',
});

redisClient.on('error', (err) => console.error('Redis Client Error', err));

(async () => {
  await redisClient.connect();
  console.log('Connected to redis');
})();

//Base62 alphabet
const ALPHABET =
  '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ';

function toBase62(num: number): string {
  if (num === 0) return '0';
  let encoded = '';
  while (num > 0) {
    encoded = ALPHABET[num % 62] + encoded;
    num = Math.floor(num / 62);
  }
  return encoded;
}

//========= Creat short URL API ===========
app.post('/api/shorten', async (req: Request, res: Response) => {
  const { url: longUrl } = req.body;
  if (!longUrl || typeof longUrl !== 'string') {
    return res
      .status(400)
      .json({ error: 'Missing or invalid "url" in request body' });
  }

  //validate url format
  try {
    new URL(longUrl);
  } catch {
    return res.status(400).json({ error: 'Invalid URL format' });
  }

  try {
    //Atomic counter (Redis INCR is thread-safe & distributed)
    const counter = await redisClient.incr('urlCounter');
    const shortCode = toBase62(counter);

    if (shortCode.length > 10) {
      return res.status(500).json({ error: 'Shory code generation failed' });
    }

    //Store mapping
    await redisClient.set(shortCode, longUrl);

    //Build full short url
    const shortUrl = `${req.protocol}://${req.get('host')}/${shortCode}`;

    res.status(201).json({
      shortUrl,
      shortCode,
      message: 'Short Url created successfully',
    });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'internal server error' });
  }
});

//============= Redirect (short to longURL) API ================

app.get('/:shortCode', async (req: Request, res: Response) => {
  const shortCode = req.params.shortCode;
  //strict validation
  if (
    !shortCode ||
    shortCode.length > 10 ||
    !/^[0-9a-zA-Z]+$/.test(shortCode)
  ) {
    return res.status(404).send('Not Found');
  }

  try {
    const longUrl = await redisClient.get(shortCode);
    if (!longUrl) {
      return res.status(404).send('Short URL not found');
    }

    res.redirect(301, longUrl);
  } catch (err) {
    console.error(err);
    res.status(500).send('Internal server error');
  }
});

//Catch all for any other routes
app.use((req: Request, res: Response) => {
  res.status(404).json({ error: 'Not Found' });
});

app.listen(PORT, () => {
  console.log(`URL Shortener running on http://localhost:${PORT}`);
  console.log(`Shorten: POST /api/shorten`);
  console.log(`Use:  GET /<shortCode> (max 10 chars)`);
});
