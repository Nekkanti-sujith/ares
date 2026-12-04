# ARES: Autonomous Resilient AI Execution System

A self-healing multi-agent AI platform. Agents can be killed at any moment, and every task still completes: Kubernetes replaces the crashed worker, Kafka redelivers the unfinished task, and the agent resumes from its last checkpoint in PostgreSQL instead of starting over.

Built to answer one question: **what does it take for an AI agent workflow to survive real infrastructure failures?** Then proven with chaos engineering and measured with Prometheus and Grafana.

---

## What it does

A user submits a task (for example, *"Compare PostgreSQL and MongoDB for storing agent checkpoints"*). A four-step LangGraph pipeline handles it:

```
research → analyze → draft → review
```

Each step calls an LLM through a fault-tolerant model router and builds on the previous step's output. After every step, the agent's state is checkpointed to PostgreSQL.

The web UI lets visitors submit a task, watch each step complete with live logs, and **kill the exact worker running their task**, then watch the task resume on another worker.

---

## Architecture

```
                    ┌──────────────────────┐
  Browser ────────▶ │  FastAPI gateway     │  rate limits, daily cap,
                    │  + web UI            │  live progress, kill button
                    └──────────┬───────────┘
                               │ publish task
                               ▼
                    ┌──────────────────────┐
                    │  Kafka               │  agent-tasks (3 partitions)
                    │  (task queue)        │  agent-tasks-dlq
                    └──────────┬───────────┘
                               │ consume (manual commit)
                               ▼
        ┌──────────────────────────────────────────────┐
        │  Worker pods ×3 (LangGraph agent)            │
        │  research → analyze → draft → review         │
        └───────┬──────────────────────────┬───────────┘
                │ every step               │ every step
                ▼                          ▼
   ┌────────────────────────┐   ┌──────────────────────────┐
   │  Model router          │   │  PostgreSQL              │
   │  Claude (primary)      │   │  checkpoints & state     │
   │  OpenAI (fallback)     │   └──────────────────────────┘
   │  Qwen (backup, mock)   │
   └────────────────────────┘

  Infrastructure: Kubernetes (auto-healing) · LitmusChaos (fault injection)
                  Prometheus + Grafana (metrics and dashboards)
```

---

## How self-healing works

```
Worker crashes mid-task
        ↓
Kubernetes starts a replacement pod
        ↓
Kafka redelivers the uncommitted task
        ↓
Agent loads its last checkpoint from PostgreSQL
        ↓
Finished steps are skipped; work continues
        ↓
Task completes
```

The key design rules:

- **Kafka tracks *which* tasks are unfinished; PostgreSQL tracks *how far* each one got.** Offsets are committed only after a task fully completes, so a crash always leads to redelivery.
- **Checkpoints are written synchronously** (`durability="sync"`), so no finished step is ever lost.
- **Steps are idempotent:** an interrupted step simply runs again.
- **Workers are stateless:** any worker can resume any task.

---

## Reliability features

| Feature | What it handles |
|---|---|
| PostgreSQL checkpointing (LangGraph) | Agent crashes: resume from the last finished step |
| Kafka manual offset commits | Worker crashes: unfinished tasks are redelivered |
| Kubernetes Deployments + probes | Dead pods are replaced automatically |
| Model router with fallback | Provider outages: Claude → OpenAI → backup |
| Per-model circuit breakers | Stop calling a failing model for 30 s after 3 failures in a row |
| Timeouts | Hung model calls are abandoned and fall back |
| Retries with backoff + dead-letter queue | Tasks that keep failing are parked, not retried forever |
| Cooperative-sticky rebalancing | Fast partition handover when workers die |

---

## Chaos testing results

Tested with LitmusChaos: **a worker pod force-killed every 30 seconds for 10 minutes** under a steady load of 60 tasks. (Chaos tests used simulated LLM calls with injected failures, to keep runs repeatable and free.)

| Metric | Default Kafka consumer | Tuned consumer |
|---|---|---|
| Tasks completed | 60 / 60 | 60 / 60 |
| Tasks lost or dead-lettered | 0 | 0 |
| p50 end-to-end latency under chaos | ~4 min | **~26 s** |
| p95 end-to-end latency under chaos | 5+ min | **~73 s** |

### What the metrics revealed

No task was ever lost, but the first run showed latency degrading from about 15 seconds to several minutes under chaos. The Grafana dashboard pointed to **Kafka consumer-group rebalance storms**: each force-killed worker stayed in the group until the 45-second session timeout expired, kills arrived every 30 seconds, and every rebalance paused consumption.

The fix:

- `session.timeout.ms` from 45 s → 10 s, so dead workers are detected quickly
- `heartbeat.interval.ms` = 3 s
- `partition.assignment.strategy` = `cooperative-sticky`, so only the dead worker's partitions move, while healthy workers keep processing

Re-running the identical chaos test cut **p50 latency by roughly 9×**.

### Other bugs found by testing

- **A lost checkpoint under `kill -9`.** LangGraph's default asynchronous checkpoint writes lost the latest checkpoint when the process was hard-killed. Switching to synchronous durability fixed it.
- **A misleading resume check.** Pending writes on a checkpoint made an unfinished task look complete; the resume logic now defers to LangGraph instead of guessing.
- **Under-provisioned consumers.** With 3 partitions and 2 workers, one worker carried double load and latency climbed; matching workers to partitions fixed it.

---

## Tech stack

- **AI and agents:** LangGraph, PostgreSQL checkpointer, Anthropic Claude, OpenAI, custom model router
- **Messaging:** Apache Kafka 3.8 (KRaft), confluent-kafka
- **Data:** PostgreSQL 16, psycopg
- **API and UI:** FastAPI, uvicorn, vanilla JavaScript
- **Infrastructure:** Docker, Kubernetes (kind locally), Helm, RBAC, StatefulSets with persistent volumes
- **Chaos engineering:** LitmusChaos (pod-delete)
- **Observability:** Prometheus (DNS service discovery), Grafana, prometheus-client
- **Tooling:** Python 3.13, uv

---

## Project structure

```
ares/
├── Dockerfile
├── pyproject.toml / uv.lock
├── services/
│   ├── metrics.py              # Prometheus counters and histograms
│   ├── agents/
│   │   ├── resilient_agent.py  # LangGraph pipeline, checkpointing, resume logic
│   │   └── worker.py           # Kafka consumer, retries, dead-letter queue
│   ├── router/
│   │   └── router.py           # Model router, circuit breakers, model clients
│   ├── planner/
│   │   └── planner.py          # CLI task publisher
│   └── gateway/
│       ├── app.py              # FastAPI: tasks, progress, logs, chaos endpoint
│       └── static/index.html   # Web UI
└── infra/
    ├── docker-compose.yml      # Local stack (early phases)
    ├── k8s/                    # Postgres, Kafka, workers, gateway, monitoring
    ├── chaos/                  # LitmusChaos RBAC and experiments
    └── grafana/                # Dashboard JSON
```

---

## Running it locally

Prerequisites: Docker Desktop, kind, kubectl, Helm, uv.

```bash
# 1. Cluster and namespace
kind create cluster --name ares
kubectl create namespace ares

# 2. Postgres and Kafka
kubectl apply -f infra/k8s/postgres.yaml -f infra/k8s/kafka.yaml
kubectl exec -n ares kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic agent-tasks --partitions 3
kubectl exec -n ares kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic agent-tasks-dlq --partitions 1

# 3. Build the image and load it into the cluster
#    (use the tag referenced in infra/k8s/worker.yaml and gateway.yaml)
docker build -t ares-worker:<tag> .
kind load docker-image ares-worker:<tag> --name ares

# 4. API keys (only needed when USE_REAL_MODELS=true)
kubectl create secret generic ares-llm-keys -n ares \
  --from-literal=ANTHROPIC_API_KEY=... --from-literal=OPENAI_API_KEY=...

# 5. Workers, gateway and monitoring
kubectl apply -f infra/k8s/worker.yaml -f infra/k8s/gateway.yaml -f infra/k8s/monitoring.yaml

# 6. Open the UI at http://localhost:8080
kubectl port-forward -n ares svc/ares-gateway 8080:80
```

Set `USE_REAL_MODELS` to `"false"` in `worker.yaml` to run everything on simulated models at no cost.

### Running a chaos experiment

```bash
helm repo add litmuschaos https://litmuschaos.github.io/litmus-helm/
kubectl create namespace litmus
helm install chaos-core litmuschaos/litmus-core --namespace litmus
# Install the pod-delete fault definition from litmuschaos/chaos-charts, then:
kubectl apply -f infra/chaos/rbac.yaml -f infra/chaos/pod-delete-engine.yaml
```

---

## Known limitations and roadmap

- **Infrastructure failures:** worker crashes are handled end to end; PostgreSQL and Kafka outages are the next chaos targets. Planned: pooled database connections with automatic reconnect, separating infrastructure errors from task errors so outages never dead-letter tasks, and confirmed delivery from the gateway to Kafka.
- **Single-broker Kafka and single-instance Postgres:** data persists across restarts, but there's no failover. Production would use 3 Kafka brokers (replication factor 3) and a replicated Postgres operator.
- **Task processing inside the Kafka poll loop:** moving it to a separate thread would make rebalances even faster.
- **Graceful shutdown:** handling SIGTERM would make routine pod stops clean instead of waiting out the grace period.
- **Gateway RBAC:** Kubernetes RBAC can't restrict pod deletes by label, so the gateway's role covers the whole namespace; moving workers into their own namespace would tighten it.
- **The third model (Qwen) is simulated**, as a free last-resort fallback.