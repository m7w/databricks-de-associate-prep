# Cloudflare Worker Kafka Generator

A Cloudflare Worker that generates events for Kafka.

## Setup Instructions

### 1. Install Wrangler CLI

If you haven't installed Wrangler globally yet, install it via npm:

```bash
npm install -g wrangler
```

And log in to your Cloudflare account:

```bash
wrangler login
```

### 2. Configure Environment Variables

Copy the example environment file to `.env` and fill in your credentials and Telegram bot details:

```bash
cp .env.example .env
```

Edit `.env` and provide your values (e.g., `SF_CLIENT_SECRET`, `KAFKA_REST_URL`, `KAFKA_USER`, `KAFKA_PASSWORD`).
Edit `wrangler.toml` and provide non-sensitive values for `TOPIC_NAME`, `ENV_PREFIX`, `SF_INSTANCE_URL`, `SF_CLIENT_ID`. Adjust cron expression if needed.

### 3. Deploy the Worker Code

```bash
wrangler deploy
```

### 4. Deploy Secrets to Cloudflare Worker

Upload your secrets to Cloudflare:

```bash
wrangler deploy --secrets-file .env
```
