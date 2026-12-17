# Lessons learned

## Race condition on stock
Twenty simultaneous buyers for 3 mugs produced 20 accepted orders. The code read
the stock, checked it, then wrote it back, and other requests slipped in between
(a lost update). Fixed with SELECT ... FOR UPDATE row locking, locking products in a
fixed order (by id) to prevent deadlocks. A concurrency test now guards this.

## localhost versus 127.0.0.1 on Windows
Every database connection took about 130 seconds when the connection string used
localhost, because it resolved to the IPv6 address first while the Docker port was
published on IPv4 only. Using 127.0.0.1 brought it down to 0.05 seconds. I found it
by timing each layer separately.

## Leftover processes holding a port
uvicorn --reload left an orphaned process on port 8000, so a new server could not
start and requests went to a stale copy. Found with Get-NetTCPConnection and fixed
with Stop-Process.

## Tests against a real database
Locking and constraints are behaviours of PostgreSQL itself, so the tests run
against a separate shop_test database (with a safety check on its name), not a fake.

## Files in the wrong folder
pytest could not find my fixtures because conftest.py was created in a nested
tests/tests folder. Checking the path, not the code, found it.

## Idempotency claim returned "inserted" when nothing was inserted
INSERT ... ON CONFLICT DO NOTHING through the ORM class reported rowcount 1 even when
the row already existed, so repeated Idempotency-Keys were never recognised. Other layers
(order lock, active-payment check, partial unique index) still prevented double charges,
which hid the bug. Tests of replay behaviour found it. Fixed by inserting through the
plain table with RETURNING and treating "no row returned" as "key already used".

## The dual-write problem and the outbox
Updating the database and then sending a message to Redis can lose the message if the
server crashes in between. Instead, the event is saved in an outbox table in the SAME
transaction as the change. A relay publishes unpublished rows to Celery (SELECT ... FOR
UPDATE SKIP LOCKED, oldest first, stopping at the first failure to keep order) and marks
them published afterwards. If Redis is down, events wait in the table and orders keep working.

## At-least-once delivery needs idempotent consumers
The relay may publish an event twice (crash after publishing, before marking). Consumers
claim each event with INSERT ... ON CONFLICT DO NOTHING RETURNING, in the same transaction
as their work, so duplicates are ignored and a failed attempt can be retried cleanly.

## Webhooks misbehave: sign, dedupe, order
Courier updates can be forged, duplicated and out of order. I verify an HMAC signature
over the raw body, dedupe by the courier's event id (INSERT ... ON CONFLICT DO NOTHING
RETURNING), and only apply an update that moves the shipment forward (a rank per status).
Stale updates are stored with applied = false. If "delivered" arrives first, the order
still passes through "shipped", so every transition and its outbox event is recorded.

## Cancel versus ship
The shipping consumer checks the order's CURRENT status under the order lock, and cancel
is refused once a shipment exists. Whoever takes the lock first wins, and both outcomes
are safe.

## Published is not processed
The relay marks an event published when Redis accepts it, but Redis can lose a message
(a restart without persistence, a worker killed holding it). Every consumer records "done
with event N", and a re-drive sweep republishes events that were published long ago but
never finished. Redis also runs with appendonly persistence. Consumers are idempotent,
so repeats are harmless.

## Invariants and chaos testing
I wrote down the facts that must always hold (stock adds up, no double charge, no cancelled
order with a succeeded payment, every status change has exactly one event, shipments agree
with orders, updates only move forward) and the extra facts that must hold once the system
has settled. A seeded chaos test performs 200 random actions with faults injected (provider
timeouts, courier outages, a broker that goes down or loses messages, consumers crashing,
duplicate and out-of-order updates), then lets everything settle and checks the invariants
and that the provider's charges and refunds match my records. A live load script does the
same to the real system while I kill processes.

## Liveness, readiness and tracing
/health says the process is alive and never touches the database; /ready checks the
database and returns 503 when it is unreachable. Every request gets an X-Request-ID
(validated against a safe pattern, otherwise generated). The id is stored in the outbox
payload, so the worker's JSON log lines carry the id of the request that caused the work,
and one search follows an order through the API and the worker. The app refuses to start
with an empty webhook secret instead of running insecurely.