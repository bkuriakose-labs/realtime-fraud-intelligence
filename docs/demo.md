# Demo runbook

How to run the whole platform locally and record a 3-minute walkthrough. Commands are for Windows PowerShell; on macOS or Linux use `source .venv/bin/activate` and drop the `.\`.

## Before you start (once)

- Docker Desktop is running, with at least 3 GB of memory.
- The virtual environment exists and has every requirement:
  ```powershell
  .\.venv\Scripts\Activate.ps1
  pip install -r requirements-dev.txt -r requirements-ml.txt -r requirements-streaming.txt -r requirements-api.txt -r requirements-kafka.txt
  ```
- A model is trained (see [model-card.md](model-card.md#reproduce)) and promoted with `python -m ml.promote`, which prints the version it made live.

## 1. Start the stack

```powershell
docker compose --profile streaming up -d --build --wait
```

This starts Kafka, Redis, PostgreSQL, S3, the Iceberg catalog and the Spark stream processor.

To start from an empty dashboard, clear earlier decisions:

```powershell
docker compose exec postgres psql -U fraud -d fraud -c "TRUNCATE reviews, decisions"
```

## 2. Start the scoring API (terminal 1)

```powershell
uvicorn api.app:app --port 8000
```

Open http://127.0.0.1:8000/. The header should read "Model v2 · alert threshold 0.118" (or your model version).

## 3. Send live payments (terminal 2)

```powershell
python -m ingestion.generator --sink gateway --realtime --eps 20 --count 0 --fraud-rate 0.02
```

`--fraud-rate 0.02` starts fraud scenarios ten times as often as the default (0.002), so a mule ring shows up within a few minutes instead of about once every 10 minutes. Say so in the video: the alert counts on screen are then higher than real traffic would produce.

Each payment is scored by the API first, then published to Kafka, where Spark updates the card and device history in Redis. Every 500 payments the terminal prints a summary.

**Let it run for 5 to 10 minutes before recording.** A fresh run starts with almost no card history, so in the first minutes many honest payments look unusual and are flagged with low scores (see [ADR 0008](architecture-decisions/0008-investigation-dashboard.md#what-the-live-run-showed)). After a few minutes the queue is dominated by the simulated fraud patterns.

## 4. Record (about 3 minutes)

Browser at 100% zoom, window about 1440 pixels wide. Suggested scenes and what to say:

| # | Show | Say |
| --- | --- | --- |
| 1 | Terminal 2 printing summaries, then the dashboard header | "Payments stream in at 20 a second. Each one is scored by the API before it is accepted, then published to Kafka." |
| 2 | The six tiles and the two per-minute charts | "Every payment is scored in about 20 milliseconds. Around one in a hundred is sent to an analyst." |
| 3 | Click an alert whose reason is "Many payments from this device…" (card testing) | "This card made a burst of tiny online payments. The bars show which signals raised the score, taken from the model's own explanation." |
| 4 | Scroll to "This card's payments" | "Here is the burst itself: small amounts, seconds apart, from one device." |
| 5 | Click an alert in **gift cards** with "Several cards used on this device…" (mule ring) and scroll to Linked accounts | "Several different cards used the same device within minutes. That is a mule ring, and the graph makes it visible." |
| 6 | Type a note, click **Confirmed fraud**; switch to the Reviewed tab | "The verdict is stored next to the decision. It is never overwritten into the decision itself, so we can always compare what the model said with what the analyst found." |
| 7 | http://127.0.0.1:8000/docs, then the README architecture diagram | "Everything runs locally: Kafka, Spark, Iceberg, Redis, PostgreSQL, MLflow. The decisions behind each part are written down as ADRs." |

A ring's 3 to 6 payments arrive over up to 10 minutes, so the linked-accounts graph fills in as you watch. If none is in the queue yet, wait a few minutes.

## 5. Stop

`Ctrl+C` in both terminals, then:

```powershell
docker compose --profile streaming down
```

Add `-v` to also delete the data volumes.

## If something goes wrong

| Symptom | Cause and fix |
| --- | --- |
| Dashboard says "Not updating" | The API stopped. Check terminal 1. |
| Generator prints `scoring failed` | The API was not up yet, or Redis is down (`docker compose ps`). Payments are still published to Kafka. |
| API fails to start with a model error | No model has the `champion` alias. Run `python -m ml.promote`. |
| Spark fails with `database is locked` | The local Iceberg catalog keeps its state in SQLite, which allows one writer at a time; a lock can get stuck when two Spark jobs write at once. Run `docker compose restart iceberg-rest`. A shared deployment would use a PostgreSQL-backed catalog. |
| Linked accounts shows only one card | That alert has no shared device. Pick a gift-card alert. |
