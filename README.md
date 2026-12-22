# Distributed E-Commerce Checkout

An event-driven microservice backend for an online shop. It keeps orders, payments and stock consistent across services and sharded databases while it scales out horizontally. Services never call each other directly: every request and every step of a checkout is a message on **NATS JetStream**, and every write is idempotent, so you can kill and restart containers without losing or double-applying a checkout.

**Stack:** Python 3.12 · Quart · Uvicorn · asyncio · NATS JetStream · Redis 7 (sharded, Lua scripts) · msgspec / MessagePack · Nginx · Docker Compose · GitHub Actions

---

## Highlights

- **Nginx load balancer** in front of a horizontally replicated API gateway (keep-alive upstream pool, tuned connection limits for large deployments).
- **Custom async API gateway in Quart.** It turns REST calls into JetStream messages and waits for the matching reply using request-ID correlation and per-request inbox subjects.
- **NATS JetStream as the only path between services.** Durable consumers, queue groups for competing workers, manual acks and redelivery. Five streams: `ORDER`, `PAYMENT`, `STOCK`, `CHECKOUT`, `INBOX`.
- **Distributed checkout as a choreographed saga.** Order → Payment → Stock, with compensating transactions that roll back credit and order state when a later step fails.
- **Explored 2PC and a saga orchestrator as alternatives.** The team built and compared two-phase commit with locking, an orchestrated saga, and a choreographed saga. This branch ships the choreography.
- **Exactly-once effects on top of at-least-once delivery.** Every saga step writes a commit key in the same atomic operation as its state change, so a redelivered message replays the stored outcome instead of running again.
- **Atomic multi-key updates with Redis Lua scripts and `MULTI` pipelines.** Checking and deducting credit or stock is one atomic step, so concurrent checkouts can't create a race.
- **Hash-based Redis sharding** (SHA-256 mod N) in every service. Keys are designed so related data lands on the same shard (see [Sharding](#sharding)).
- **Fault tolerance.** When Redis is down, a handler NAKs the message with exponential backoff (capped at 30 s) instead of dropping it. JetStream keeps it until a healthy replica processes it.
- **Compact binary protocol.** All messages are typed `msgspec.Struct` contracts in a shared `common/` package, serialized as MessagePack.
- **Configurable deployment sizes.** Compose profiles from a single-node dev setup up to 16 replicas per service, plus a GitHub Actions workflow that deploys over SSH.

---

## Architecture

```
                 ┌──────────────┐
  HTTP :8000 ──▶ │    Nginx     │  load balancer (keep-alive upstream)
                 └──────┬───────┘
                        │
          ┌─────────────┼─────────────┐
          ▼             ▼             ▼
     ┌─────────┐   ┌─────────┐   ┌─────────┐
     │ Gateway │   │ Gateway │   │ Gateway │   Quart + Uvicorn (N replicas × M workers)
     └────┬────┘   └────┬────┘   └────┬────┘
          └─────────────┼─────────────┘
                        ▼
        ┌───────────────────────────────────┐
        │          NATS JetStream           │
        │ ORDER · PAYMENT · STOCK ·         │
        │ CHECKOUT · INBOX                  │
        └────┬──────────────┬───────────┬───┘
             ▼              ▼           ▼
      ┌────────────┐ ┌────────────┐ ┌────────────┐
      │   Order    │ │  Payment   │ │   Stock    │   N replicas each,
      │  service   │ │  service   │ │  service   │   queue-group consumers
      └─────┬──────┘ └─────┬──────┘ └─────┬──────┘
            ▼              ▼              ▼
      ┌──────────┐   ┌──────────┐   ┌──────────┐
      │ Redis ×3 │   │ Redis ×3 │   │ Redis ×3 │   hash-sharded
      └──────────┘   └──────────┘   └──────────┘
```

### Request/reply over JetStream

To serve a request, the gateway:

1. creates a `request_id` and subscribes to `inbox.<request_id>`,
2. publishes a typed message (e.g. `order.create`) to JetStream,
3. waits up to 30 s for the reply and checks that its `request_id` matches.

Each service subscribes with a **durable queue-group consumer** per subject. Every replica shares the work, and a message that isn't acked (because of a crash or a NAK) is delivered again.

---

## Checkout saga

Checkout is a **choreographed saga**: each service reacts to the previous step's event, and no central coordinator holds state. The `order_id` is the saga ID, so the same order can't be checked out twice at the same time.

```
Gateway ──checkout.order──▶ Order
                              │ mark order paid + store compensation + commit key (MULTI)
                              ▼
                        checkout.payment ──▶ Payment
                                               │ Lua: check & deduct credit,
                                               │      store compensation + commit key
                                               ▼
                                         checkout.stock ──▶ Stock
                                                              │ Lua per shard: check & deduct all items,
                                                              │ store per-shard commit key
                                                              ▼
                                                        stock.result
                                         ┌────────────────────┴───────────────────┐
                                         ▼                                        ▼
                                      Order                                   Payment
                              reply to gateway;                       on failure: refund credit
                              on failure: restore order                (INCRBY + delete compensation)
```

**Failure handling**

| Failure point | Compensation |
|---|---|
| Payment fails (unknown user, not enough credit) | Payment publishes `payment.result`. Order restores the `paid` flag, clears its commit key so the order can be retried, and replies to the gateway. |
| Stock fails (unknown item, not enough stock) | Stock rolls back every shard it already deducted. Payment refunds the credit. Order restores its state and replies with the error. |
| Redis unreachable mid-step | The message is NAKed with exponential backoff and redelivered later. Any partial per-shard stock deductions are rolled back first. |
| Duplicate / redelivered message | The commit key is found, and the stored result is published again instead of running the step twice. |

**Multi-shard stock deduction.** An order's items can live on different stock shards. The stock service groups items by shard and runs one Lua script per shard. Each script checks every item, then deducts them all and writes a per-shard commit marker, atomically. If a later shard fails, the shards already done are rolled back. If the message is retried, shards that already committed are skipped.

---

## Sharding

Every service splits its keyspace over N Redis instances with `sha256(key) % N`. That mapping is stable across restarts and the same in every replica. Keys are designed so the data each step needs is on a known shard:

| Service | Shard key | Notes |
|---|---|---|
| Order | `order_id` | Order IDs look like `<user_id>@<uuid>`, so the user is known from the order ID alone. |
| Payment | `user_id` | The user's credit and the saga's compensation/commit keys live on the same shard, so the Lua deduction is a single atomic step. |
| Stock | `item_id` | Saga-level commit keys are placed by `saga_id`, so they always sit on one known shard. |

You set the number of shards with the `*_shards` variables in `.env`.

---

## API

The gateway serves all endpoints on `http://localhost:8000`.

| Method | Endpoint | Description |
|---|---|---|
| POST | `/orders/create/<user_id>` | Create an empty order |
| POST | `/orders/addItem/<order_id>/<item_id>/<quantity>` | Add an item (price looked up from the stock service) |
| GET | `/orders/find/<order_id>` | Get an order |
| POST | `/orders/checkout/<order_id>` | Run the checkout saga |
| POST | `/orders/batch_init/<n>/<n_items>/<n_users>/<item_price>` | Seed orders |
| POST | `/payment/create_user` | Create a user |
| POST | `/payment/add_funds/<user_id>/<amount>` | Add credit |
| POST | `/payment/pay/<user_id>/<amount>` | Deduct credit |
| GET | `/payment/find_user/<user_id>` | Get a user's credit |
| POST | `/payment/batch_init/<n>/<starting_money>` | Seed users |
| POST | `/stock/item/create/<price>` | Create an item |
| POST | `/stock/add/<item_id>/<amount>` | Add stock |
| POST | `/stock/subtract/<item_id>/<amount>` | Remove stock |
| GET | `/stock/find/<item_id>` | Get stock and price |
| POST | `/stock/batch_init/<n>/<starting_stock>/<item_price>` | Seed items |

---

## Running it

Requirements: Docker with Docker Compose.

```bash
docker compose up --build
```

The default `docker-compose.yml` reads `.env`, which sets replicas per service, gateway workers and Redis shard lists:

```ini
gateway_replicas=3
order_replicas=3
payment_replicas=3
stock_replicas=3
gateway_workers=2
order_shards=order-db-0:6379,order-db-1:6379,order-db-2:6379
...
```

There are other sizes, used for benchmarking:

| File | Setup |
|---|---|
| `docker-compose-small.yml` | 1 instance of everything, 1 Redis per service. Good for local development. |
| `docker-compose-medium.yml` | Replicated services with CPU limits per container |
| `docker-compose-large.yml` | Larger replica counts, 4 Uvicorn workers per gateway |
| `docker-compose-large-max.yml` | 16 replicas per service, raised file-descriptor limits, tuned Nginx (`nginx-large.conf`) |

```bash
docker compose -f docker-compose-small.yml up --build
```

### Tests

With the stack running:

```bash
cd test && python -m unittest test_microservices.py
```

The suite covers the stock, payment and order endpoints, and the checkout failure path (insufficient stock or credit and its rollback).

---

## Project structure

```
├── gateway/          Quart API gateway (REST → JetStream request/reply)
├── order/            Order service: order state, starts the checkout saga, handles rollbacks
├── payment/          Payment service: user credit, Lua deduction, refunds
├── stock/            Stock service: inventory, multi-shard Lua deduction and rollback
├── common/           Shared msgspec message contracts
├── nginx*.conf       Load-balancer configs
├── docker-compose*.yml
├── test/             Integration tests against the running stack
└── .github/workflows CI deployment to a server over SSH
```

---

## Design exploration

Along the way we benchmarked and compared several designs:

- **Message brokers:** we compared several message queues by throughput and latency, and chose NATS JetStream.
- **Gateway:** we started with Nginx alone, then built a custom Quart gateway that Nginx load-balances.
- **Transaction protocols:** 2PC with locks, an orchestrated saga, and a choreographed saga (in a Lua-script version and a read/write version). The choreographed saga gave the best throughput with no central point of failure.
- **Redis concurrency control:** `WATCH`/optimistic transactions compared with server-side Lua scripts.

## Credits

Built as a team project for the Distributed Data Systems course at TU Delft, together with Yurian Lagrand, Halil Betmezoglu, Aiste Macijauskaite and Luka Roginić.

My main contributions: the NATS JetStream messaging layer, the custom Quart gateway and its replication, the Nginx load balancer, benchmarking the message queues, and designing the happy-path checkout flow.
