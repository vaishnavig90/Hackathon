# StreamPulse

**StreamPulse finds buffering during a live match, helps fix it, and keeps fans watching.**

Built by Team 14 for the C-DAC PGCP-BDA Real-Time Big Data Hackathon (problem PS4: Live OTT Streaming Platform).

## The problem

A cricket final brings a huge crowd at the same moment. If one video server becomes slow, a whole city can see buffering. Fans leave, and the team often finds out too late.

## What StreamPulse does

1. **Finds buffering.** It checks every city and every video server (CDN) in 1-minute windows.
2. **Raises an alert.** If buffering goes above 2%, it opens an alert and suggests a healthy server.
3. **Moves viewers.** The operator moves viewers with one click, or turns on auto-fix.
4. **Keeps fans watching.** An AI model finds viewers who may leave and lowers their video quality by one step, so the video can keep playing.
5. **Suggests what to watch next.** When the match ends, each fan gets 10 titles, based on their history and the last 15 minutes.
6. **Builds daily reports.** A batch job creates clean tables for watch time and server quality.

## Results

We measured these numbers on the running system on 13 December 2026. Everything ran on one laptop.

| Test | Target | Our result |
|---|---|---|
| Speed for 10 minutes | 5,000 events/s | Above 5,400 events/s in all 11 readings |
| Delay from event to live update (p95) | Under 3 seconds | 0.88 to 1.08 seconds |
| AI scoring time (p95) | Under 500 ms | 78 to 81 ms |
| Stop one Kafka broker at 5x load | No data lost | 835,385 events sent, 835,385 processed |
| Data quality checks | All pass | 8 of 8 passed |

In the broker test, `kafka3` was down for about 88 seconds. It was fully back 14 seconds after restart.

*p95 means that 95 out of 100 values are at or below this number.*

## Architecture

![StreamPulse architecture](docs/architecture.png)

| Layer | What we used | What it does |
|---|---|---|
| L1 Simulator | Python | Acts like 10,000 viewers (50,000 in a 5x surge) |
| L2 Ingestion | Apache Kafka, 3 brokers | Receives all events and keeps 3 copies |
| L3 Stream ETL | Spark Structured Streaming | Calculates live quality and raises alerts |
| L4 Batch ETL | Spark | Cleans the data and builds the daily tables |
| L5 Storage | Redis and Parquet files | Redis for live data, Parquet for history |
| L6 AI | LightGBM and Spark ALS | Finds viewers at risk and recommends titles |
| L7 Frontend | FastAPI, WebSocket, React | Control room, viewer app and daily reports |

**Why these choices?**

- **Kafka with 3 brokers:** if one broker stops, the other two still have all the data.
- **Redis:** it is very fast, so the screen can update live.
- **Parquet:** it keeps all raw events in small files that Spark can read quickly.
- **WebSocket:** the server pushes new data to the screen. No page refresh is needed.

## How to run it

**You need:** Docker Desktop with about 12 GB of memory, and Git Bash on Windows.

Run these commands from the project folder.

**1. Start everything**

```bash
bash scripts/up.sh
```

The first start takes a few minutes, because Docker must download and build the images.

**2. Create the data and the AI models (first time only)**

The data and the models are not stored in Git because they are large. These commands create them.

```bash
# Titles, users and 30 days of viewing history
docker compose -f infra/docker-compose.yml run --rm --no-deps ml-scorer python -m reference.load_redis

# Training data for the "who may leave" model
docker compose -f infra/docker-compose.yml run --rm --no-deps -e SIM_MODE=HISTORY simulator python history.py

# Train the "who may leave" model
docker compose -f infra/docker-compose.yml run --rm --no-deps ml-scorer python -m train.train_churn

# Train the recommendation model
docker build -f ml/train/Dockerfile.als -t streampulse-ml-als ml
MSYS_NO_PATHCONV=1 docker run --rm --network streampulse_streampulse-net --env-file .env -v "$(pwd -W 2>/dev/null || pwd)/data:/data" streampulse-ml-als

# Load the new data into the running services
docker restart sp-simulator sp-ml-scorer
```

**3. Build the daily reports**

```bash
docker compose -f infra/docker-compose.yml --profile batch run --rm batch
```

**4. Open the app**

| Page | Address |
|---|---|
| Control room | http://localhost:5173/noc |
| Viewer app | http://localhost:5173/viewer |
| Daily reports | http://localhost:5173/insights |
| Kafka UI | http://localhost:8080 |
| Spark UI | http://localhost:4040 |
| Live metrics | http://localhost:8003/metrics |

## Try the demo

Open the control room and follow these steps:

1. Click **Break the Pune server**. Server `PUN-01` starts to buffer.
2. Wait for the alert in **What needs attention**.
3. Move the viewers to the suggested server, or click **Turn on auto-fix**.
4. Watch the buffering go down.
5. Click **End the match**, then open the viewer app to see **Up next**.
6. Click **Reset the demo** to go back to normal.

**To test a broker failure** (about 2 to 3 minutes):

```bash
bash scripts/chaos_kill_broker.sh kafka3
```

The script stops one broker, checks that Kafka still works, starts the broker again, and compares the event counts. The counts are taken while data is still moving, so a small difference can be normal delay and not data loss.

## Project folders

| Folder | What is inside |
|---|---|
| `ingestion/` | Simulator and Kafka topic setup |
| `spark/` | Live and batch Spark jobs |
| `ml/` | AI training, live scoring and recommendations |
| `backend/` | FastAPI server |
| `frontend/` | React web app |
| `ops/` | Speed, lag and delay metrics |
| `infra/` | Docker Compose file |
| `contracts/` | Event formats and topic settings |
| `scripts/` | Start, reset and broker test scripts |
| `docs/` | Architecture diagram and proofs |

## Good to know

- All viewers and events are made by our simulator. No real user data is used.
- Titles, users and viewing history are also generated.
- The "who may leave" model has an AUC of 0.71 on simulated data that it did not see in training. (0.5 is a random guess and 1.0 is perfect.)
- Recommendations are made for the 10,000 most active users. Other users see popular titles in their language.
- In the 10-minute test, the waiting events (lag) went up to 17,754 in one reading. The other 10 readings were below 10,000.
- The live trending list is not finished, so we do not claim it.

## Team 14

| Member | Work |
|---|---|
| Yuvraj Bidarkote (team lead) | Architecture, Docker, metrics and failure tests |
| Vaishnavi Gade | Simulator and Kafka |
| Surabhi Pilane | Spark live and batch jobs |
| Atharv Jadhav | AI models and recommendations |
| Rohit Salunkhe | Backend and web app |
