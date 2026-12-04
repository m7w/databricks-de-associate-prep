# Telegram Webhook Cloudflare Worker

A Cloudflare Worker that bridges Databricks SQL webhook notifications to Telegram.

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

Edit `.env` and provide your values (e.g., `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `WEBHOOK_PATH`).
Edit `wrangler.toml` and provide non-sensitive values for `WEBHOOK_USER` and `WORKSPACE_URL`

### 3. Deploy the Worker Code

```bash
wrangler deploy
```

### 4. Deploy Secrets to Cloudflare Worker

Upload your secrets to Cloudflare:

```bash
wrangler deploy --secrets-file .env
```

---

## Verification & Testing

Test your deployed worker with Basic Authentication:

1. Generate the Base64 auth string:

   ```bash
   echo -n "<username>:<password>" | base64
   ```

2. Send a test POST request using curl (replace `<YOUR_WORKER_URL>` and `<BASE64_CREDENTIALS>`):

   ```bash
   curl -X POST "https://<YOUR_WORKER_URL>" \
     -H "Authorization: Basic <BASE64_CREDENTIALS>" \
     -H "Content-Type: application/json" \
    -d '{ "event_type": "jobs.on_success", "workspace_id": "your_workspace_id", "task": { "task_key": "task_name" }, "run": { "run_id": "run_id_of_task", "parent_run_id": "run_id_of_parent_job_run" }, "job": { "job_id": "job_id", "name": "job_name" } }'
   ```

---

## Databricks Configuration

1. Go to your Databricks workspace.
2. Navigate to **Settings** -> **Notifications** -> **Notification destinations**.
3. Click **Add destination** and configure:
   - **Type**: Webhook
   - **Name**: Enter a descriptive name (e.g., `Telegram Alerts`)
   - **URL**: Your Cloudflare Worker URL (`https://...`)
   - **Auth Type**: Select **Basic Auth**
   - **Username**: Your username (from `.env`)
   - **Password**: Your password (from `.env`)
4. Save the destination.

To view your webhook destination ID via the Databricks CLI, run:

```bash
databricks notification-destinations list
```
