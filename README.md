# Order Processing Microservices

A minimal, production-grade Node.js microservices system built for studying
real-world architectural patterns: gRPC, Kafka, distributed tracing, and database-per-service.

---

## Architecture

```
                        ┌──────────────────────────────────────────────┐
                        │               Docker Network                  │
                        │                                              │
  Client ──REST──► API Gateway (3000)                                  │
                        │                                              │
                        │ ──HTTP──► Order Service (3001)               │
                        │               │                              │
                        │               ├──gRPC──► Inventory Service   │
                        │               │              │               │
                        │               │            Redis             │
                        │               │                              │
                        │               ├──SQL──► PostgreSQL           │
                        │               │                              │
                        │               └──Kafka──► Notification Svc   │
                        │                              │               │
                        │                          (email/push)        │
                        │                                              │
                        │  All services ──OTLP──► Jaeger (16686)      │
                        └──────────────────────────────────────────────┘
```

### Services

| Service              | Role                                          | Port  | Data Store  |
|----------------------|-----------------------------------------------|-------|-------------|
| api-gateway          | Public entry point, JWT validation            | 3000  | —           |
| order-service        | Order lifecycle, orchestrates the flow        | 3001  | PostgreSQL  |
| inventory-service    | Stock management, gRPC server                 | 50051 | Redis       |
| notification-service | Kafka consumer, dispatches email/push         | —     | —           |

### Communication

| Channel | Between                          | Why                                                      |
|---------|----------------------------------|----------------------------------------------------------|
| REST    | Client → API Gateway             | Standard public API                                      |
| HTTP    | API Gateway → Order Service      | Internal service-to-service (could also be gRPC)        |
| gRPC    | Order Service → Inventory Service| Synchronous — we need an answer before writing the order |
| Kafka   | Order Service → Notification Svc | Async fire-and-forget — notification doesn't affect order|

---

## Getting Started

### Prerequisites
- Docker Desktop (or Docker Engine + Compose plugin)

### Run

```bash
docker compose up --build
```

First startup takes ~2–3 minutes while Kafka initialises.
Watch for `Order Service started` in the logs before making requests.

### Stop

```bash
docker compose down          # keeps volumes (data persists)
docker compose down -v       # destroys volumes (fresh start)
```

---

## API

### 1. Get a JWT token

```bash
curl -s -X POST http://localhost:3000/api/v1/auth/token \
  -H "Content-Type: application/json" \
  -d '{"customerId": "customer-42"}' | jq .
```

Response:
```json
{ "token": "eyJ...", "expiresIn": "1h" }
```

### 2. Place an order (successful)

Available products: `laptop`, `phone`, `tablet`

```bash
TOKEN="eyJ..."   # paste token from step 1

curl -s -X POST http://localhost:3000/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"productId": "laptop", "quantity": 2}' | jq .
```

Response (201):
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "customer_id": "customer-42",
  "product_id": "laptop",
  "quantity": 2,
  "status": "confirmed",
  "total_amount": "199.98",
  "failure_reason": null,
  "created_at": "2024-01-01T12:00:00Z"
}
```

### 3. Place an order that fails (insufficient stock)

```bash
curl -s -X POST http://localhost:3000/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"productId": "tablet", "quantity": 9999}' | jq .
```

Response (422):
```json
{
  "status": "failed",
  "failure_reason": "Insufficient stock — requested 9999, available 50"
}
```

### 4. Fetch an order by ID

```bash
ORDER_ID="550e8400-..."

curl -s http://localhost:3000/api/v1/orders/$ORDER_ID \
  -H "Authorization: Bearer $TOKEN" | jq .
```

### 5. View traces in Jaeger

Open **http://localhost:16686** in your browser.

Select a service from the dropdown (e.g. `api-gateway`) and click **Find Traces**.
Click into any trace to see the full request span across all services.

---

## Project Structure

```
microservices-app/
├── docker-compose.yml
├── proto/
│   └── inventory.proto           # gRPC contract — shared source of truth
└── services/
    ├── api-gateway/
    │   └── src/
    │       ├── tracer.js         # OpenTelemetry SDK init (must be first require)
    │       ├── index.js          # Express server, JWT validation, proxy
    │       └── middleware/
    │           └── auth.js       # JWT middleware
    ├── order-service/
    │   └── src/
    │       ├── tracer.js
    │       ├── index.js          # Express server, order orchestration
    │       ├── db.js             # PostgreSQL pool + repository
    │       ├── kafka.js          # Kafka producer
    │       └── inventory-client.js  # gRPC client
    ├── inventory-service/
    │   └── src/
    │       ├── tracer.js
    │       ├── index.js          # gRPC server + HTTP health endpoint
    │       └── redis-client.js   # Redis + atomic Lua scripts
    └── notification-service/
        └── src/
            ├── tracer.js
            └── index.js          # Kafka consumer, event handlers
```

---

## What To Study

### 1. gRPC + Protocol Buffers
- Read `proto/inventory.proto` — this is the contract both sides compile against.
- Read `inventory-client.js` — note the deadline, lazy client init, and Promise wrapper.
- Read `inventory-service/src/index.js` — note how `grpc.status` codes map to HTTP status codes.
- **Question to think about:** What happens if you add a field to the proto? What breaks?

### 2. Kafka
- Read `kafka.js` (producer) — note `acks: -1`, message keys, and fire-and-forget pattern.
- Read `notification-service/src/index.js` — note consumer groups, offset management, and the Dead Letter Topic comment.
- **Question to think about:** What happens if Notification Service is down for 10 minutes then restarts?

### 3. Database Per Service
- Order Service owns PostgreSQL. Inventory Service owns Redis. They never cross.
- If Inventory needs order history, it must call Order Service's API — not query its DB directly.
- **Question to think about:** How would you implement a report that needs data from both services?

### 4. Distributed Tracing (OpenTelemetry + Jaeger)
- Every `tracer.js` is identical except for `service.name`. This is intentional.
- Auto-instrumentation patches `http`, `grpc`, `pg`, `ioredis` automatically — no manual spans needed.
- Open Jaeger UI → look for a trace with 4 services involved in one request.
- **Question to think about:** How would you add a custom span attribute (e.g. `order.status`)?

### 5. API Gateway Pattern
- The client only knows about port 3000. All internal service URLs are hidden.
- JWT is validated once at the gateway — internal services trust the forwarded identity.
- **Question to think about:** What would you add to the gateway for rate limiting?

### 6. Graceful Shutdown
- Every service handles `SIGTERM` and `SIGINT` (sent by Docker on `docker compose down`).
- The pattern is: stop accepting new work → finish in-flight work → close connections → exit.
- **Question to think about:** What happens to a Kafka message that's mid-processing when SIGTERM arrives?

### 7. Docker Healthchecks + depends_on conditions
- Look at `docker-compose.yml` — services won't start until their dependencies are healthy.
- This replaces fragile `sleep 30` scripts.
- **Question to think about:** What is the difference between a liveness probe and a readiness probe?

---

## Things to add next (when ready)

| Topic                  | What to add                                              |
|------------------------|----------------------------------------------------------|
| Circuit Breaker        | `opossum` on the gRPC call in `inventory-client.js`     |
| Message Idempotency    | Store processed `orderId` in Redis, skip duplicates      |
| Dead Letter Topic      | Re-publish failed Kafka messages to `order.failed.dlq`  |
| TLS                    | `grpc.credentials.createSsl()` + self-signed certs      |
| Kubernetes             | Convert `docker-compose.yml` to Helm chart              |
| Service Mesh           | Add Istio or Linkerd for mTLS + traffic management      |
