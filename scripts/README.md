# Scripts & Event Generator

A collection of utility scripts, including a Kafka event generator for the Databricks DE Associate preparation project.

## Setup Instructions

1. Create and activate a virtual environment:

```bash
python -m venv venv
source venv/bin/activate  # On Windows use: venv\Scripts\activate
```

2. Install dependencies:

```bash
pip install -r requirements.txt
```

*(Or make sure `python-dotenv` and `confluent-kafka` are installed)*

3. Configure environment variables:
Copy the example environment file to `.env` and fill in your actual credentials and instance URL:

```bash
cp .env.example .env
```

Edit `.env` and provide your `KAFKA_INSTANCE_URL`, `KAFKA_USER`, and `KAFKA_PASSWORD`.

4. Run the event generator:

```bash
python scripts/generate_events.py [flags]
```

Use `--help` to see available command line flags.
