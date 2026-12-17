# Order Management System

![CI](https://github.com/LefaLesleyMofokeng/order-management-system/actions/workflows/ci.yml/badge.svg)

A distributed e-commerce back end that processes orders, manages inventory, takes
payments and tracks deliveries **without losing or duplicating anything when parts of
it fail**. Built with Python, FastAPI, PostgreSQL, Redis, Celery and Docker Compose.

The project is built around one question: *what happens when something goes wrong
halfway through?* Every failure below has a mechanism, and a test that proves it.

## Architecture

```mermaid
flowchart LR
    client(["Customer"]) -->|"REST"| api["API (FastAPI)"]
    api -->|"order, stock, payment and outbox event in ONE transaction"| db[("PostgreSQL")]
    api -->|"charge and refund with idempotency keys"| provider["Payment provider (mock)"]
    relay["Relay"] -->|"reads unpublished events"| db
    relay -->|"publishes"| redis[("Redis")]
    redis --> worker["Celery workers"]
    worker -->|"emails and shipments"| db
    worker -->|"request pickup"| courier["Courier (mock)"]
    courier -->|"signed webhooks"| api
    reconciler["Reconciler"] -->|"settles stuck payments, refunds, pickups"| db
    reconciler -->|"asks what really happened"| provider
```

Everything runs as separate containers (database, Redis, API, worker, relay and
reconciler, payment provider, courier). The API depends only on PostgreSQL: **if Redis
or the workers go down, orders and payments keep working**, and the work catches up
when they return.

## What it guarantees, and how

| Problem | Mechanism | Proven by |
| --- | --- | --- |
| Two buyers race for the last item | Row locks (`SELECT ... FOR UPDATE`), always taken in the same order, plus a database `CHECK` that stock is never negative | 20 buyers racing for 3 items; opposite-order orders never deadlock |
| A payment request is sent twice (double click, retry) | Idempotency keys at two levels (client to API, API to provider), plus a partial unique index allowing only one active payment per order | Same-key and different-key duplicate tests, including concurrent ones |
| The payment provider times out | The payment is recorded as `unknown`, never guessed. A reconciler asks the provider (by a stable key) what happened and settles it | Tests with a provider that charges and then never answers |
| An order is cancelled after payment | The refund is recorded in the same transaction as the cancellation, then retried until done. Cancelling is refused while a payment is unsettled or once a shipment exists | Refund, failed-refund and concurrent-refund tests |
| An event ("order paid") could be lost between database and message broker | **Transactional outbox**: the event is saved in the same transaction as the change; a relay publishes it afterwards | Broker-outage and crash-after-publish tests |
| The broker loses a message it accepted | Redis persistence, plus a **re-drive sweep** that republishes events no consumer finished. Consumers are idempotent | Lossy-broker tests |
| Courier updates arrive duplicated, out of order or forged | HMAC signature check, dedupe by the courier's event id, and a monotonic status rank so an old update can never move a parcel backwards | Every arrival order of the four updates; concurrent duplicates |
| Failures nobody thought of | An **invariant checker** (stock adds up, nobody charged twice, every status change has an event, and more) run after **seeded chaos tests** that inject faults at random | 3 chaos seeds; a live "pull the plug" run on the Docker stack |

## Quick start

You need Docker Desktop.

```
cp .env.example .env          # on Windows PowerShell: Copy-Item .env.example .env
docker compose up -d --build
pip install requests
python smoke_test.py
```

`smoke_test.py` places an order, pays it, lets the courier send shuffled delivery
updates, and checks the order ends up `delivered` with exactly one email per step.

- API documentation: http://127.0.0.1:8000/docs
- Mock payment provider admin: http://127.0.0.1:9000/docs
- Mock courier admin: http://127.0.0.1:9100/docs

To see failure handling for yourself:

```
python load_demo.py 40                 # 40 shoppers whose clients retry
docker compose kill worker             # pull the plug on a worker...
docker compose up -d worker            # ...and bring it back
docker compose stop redis && docker compose start redis
python check_invariants.py             # "All invariants hold."
```

## Running the tests

The tests run against a real PostgreSQL (locks and constraints are database features),
in a separate database called `shop_test`. No Redis is needed.

```
docker compose up -d db
docker compose exec db psql -U shop -d shop -c "CREATE DATABASE shop_test;"
python -m venv venv
venv\Scripts\activate                    # on Linux or macOS: source venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest -v
```

There are 115 tests (about 35 seconds): endpoint behaviour, concurrency, payments and
refunds, reconciliation, the outbox, shipping, webhooks, observability, invariants and
the chaos tests. GitHub Actions runs them, and the full-system smoke test, on every
push.

## API overview

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/products` | Products and stock |
| POST | `/orders` | Create an order (reserves stock) |
| GET | `/orders`, `/orders/{id}` | List or read orders |
| POST | `/orders/{id}/pay` | Pay (requires an `Idempotency-Key` header) |
| POST | `/orders/{id}/cancel` | Cancel (releases stock, refunds if paid) |
| GET | `/orders/{id}/events`, `/payments`, `/shipment`, `/notifications` | History, payments, delivery and emails |
| POST | `/webhooks/courier` | Signed courier updates |
| GET | `/health`, `/ready`, `/outbox/stats` | Liveness, readiness (checks the database), event backlog |

Every request gets an `X-Request-ID`. It is stored in the events it causes and logged by
the workers (as JSON lines), so one search follows an order through every service.

## Project structure

```
main.py             API endpoints, request ids, webhooks
order_logic.py      Order state machine and cancellation
payments.py         Payments, idempotency, refunds, reconciliation
shipping.py         Shipping consumer and courier updates
outbox.py           Writes events in the same transaction as changes
relay.py            Publishes events; re-drives unfinished ones
consumers.py        Idempotent notification consumer
celery_app.py       Celery worker entry point
reconciler.py       Settles stuck payments, refunds and pickups
background.py       Runs the relay and the reconciler together
invariants.py       The system-wide consistency checks
provider.py         Mock payment provider
courier.py          Mock courier
tests/              115 tests, including chaos tests
docker-compose.yml  The whole system
smoke_test.py       End-to-end test of a running system
```

## Design decisions and trade-offs

- **PostgreSQL is the source of truth.** Orders, payments, events and shipments live in
  one database, so one transaction can keep them consistent. Messaging is layered on top
  through the outbox instead of being trusted.
- **At-least-once delivery plus idempotent consumers**, rather than chasing "exactly
  once", which a network cannot promise.
- **Never guess about money.** An unanswered payment request is `unknown`, not `failed`,
  and a second payment is refused until it is settled.
- **Side effects happen outside transactions.** Calls to the provider and the courier are
  made with no database transaction open, with stable idempotency keys so repeating them
  is safe.
- **Tests use real PostgreSQL, fake outside services.** Concurrency and constraints are
  database behaviour; the provider, courier and broker are replaced by controllable fakes.

## Known limitations and next steps

- The mock provider and courier keep their records in memory, so restarting them erases
  their history. A real provider would not forget.
- The relay polls the outbox. At larger scale, use the database log (change data capture)
  or `LISTEN/NOTIFY`; or a managed queue such as Amazon SQS instead of Redis.
- The schema is created with `create_all`. A real project needs migrations (for example
  Alembic).
- There is no authentication, authorisation or rate limiting on the API.
- The reconciler waits a minimum age before settling a payment, a heuristic that must
  exceed the provider timeout.
- A single PostgreSQL instance is a single point of failure.
- A test-only endpoint that moves orders along exists, but is disabled unless an
  environment variable turns it on.

## Lessons learned

- **A race condition that "never happens" happens at once under load.** Twenty buyers got
  twenty orders for three mugs. Reproducing it first, then fixing it with locks, then
  guarding it with a test, was the most valuable sequence in the project.
- **On Windows, `localhost` can cost minutes.** It resolved to IPv6 while Docker listened
  on IPv4 only, making every database connection take about two minutes. Timing each
  layer separately found it; `127.0.0.1` fixed it.
- **Never trust a row count.** `ON CONFLICT DO NOTHING` through the ORM reported a count
  of -1, so duplicate requests were never recognised. Safety layers elsewhere hid the bug
  until tests of that exact promise exposed it. Asking the database to `RETURNING` the
  inserted row is reliable.
- **"Published" is not "processed".** A message the broker accepted can still be lost.
  End-to-end acknowledgement (each consumer records that it finished) and a re-drive sweep
  closed that gap.
- **A checker needs its own tests.** My first invariant checker flagged every healthy
  order because it used the wrong event name. The "healthy system has no problems" test
  caught it. A check that cannot fail, or that always fails, proves nothing.
- **Mutation checks build trust.** Breaking one line on purpose and watching the right
  tests fail showed that the tests protect something real.

Author: Lefa Lesley Mofokeng