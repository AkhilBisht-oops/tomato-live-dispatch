# Explaining Tomato to the judges

## Your opening

> When a restaurant marks food ready, I save the order change and a dispatch job together. A background worker finds the nearest online rider with space, then reserves one slot for 30 seconds. PostgreSQL prevents both duplicate assignments and overloaded riders. Customers receive live updates over a single HTTP connection. Support reads those same records before answering.

Open [Swagger](http://127.0.0.1:8000/docs) and run the demo in a terminal in the project directory.

```powershell
docker compose exec api python -m scripts.demo
```

Look for the unpaid rejection, the rider accepting the offer, the distance falling from about 1,992 m to 332 m after pickup, and the final DELIVERED event. The demo uses synthetic GPS points. It talks to the running API over HTTP.

## Follow one order through the code

### 1. Who is making the request?

Read [auth.py](app/auth.py) and [models.py](app/models.py). A JSON Web Token is a signed statement about an actor's ID and role. FastAPI checks the bearer token before entering a protected handler. Pydantic checks the shape and limits of the input.

A valid customer token alone does not grant access to every order. The API checks that the customer ID on the order matches the token. A different customer receives 403, including on the tracking and support endpoints.

### 2. What if the customer taps twice?

Read `place` in [orders.py](app/orders.py). The customer sends a key such as `lunch-427`. A unique constraint on customer ID plus key allows one insert. On a retry, the service compares a fingerprint of the request with the stored one. Identical data returns the existing order. Different data with the same key returns 409.

The useful word here is **idempotency**. Repeating the operation has the same effect as doing it once.

### 3. Who confirms payment?

Read [payments.py](app/payments.py). The provider signs the timestamp and exact bytes it sends. The server independently computes the signature with the shared secret, checks freshness, verifies the amount and records the provider event ID. A replay returns 409. The order lock and unique event ID allow one payment even when multiple copies arrive together.

A successful payment sets `paid_at`. The owning restaurant can now move PLACED to ACCEPTED. A rider accepting a delivery offer is a different operation, which happens later while the order is READY.

A paid cancellation creates a pending refund in the admin queue. An admin can confirm a full refund using a unique provider reference. This demo tracks the confirmation without moving money.

### 4. Why is the queue in PostgreSQL?

Read `change_status` in [orders.py](app/orders.py), then `dispatch_one` in [dispatch.py](app/dispatch.py).

```text
Restaurant request          Database                     Background worker
       │                         │                               │
       ├─ Update to READY ──────►│                               │
       ├─ Insert job ───────────►│                               │
       ◄─ Commit and respond ────┤                               │
                                 │◄──── Claim due job ───────────┤
                                 │◄──── Find and lock a slot ────┤
                                 │◄──── Insert 30-second offer ──┤
                                 │◄──── Set job's next due time ─┤
```

A transaction is an all-or-nothing group of database changes. Saving READY and the job in one transaction means a crash cannot commit one without the other. The HTTP request finishes without waiting for a rider. A new worker can pick up an unfinished job after a restart.

The async worker is a separate task in the same service to keep hosting simple. Its queue is durable. The shared listener wakes the worker when a READY job commits. A quarter-second poll handles dropped notifications, deadlines and standalone workers. The embedded worker matches up to three fresh orders from the same restaurant in one transaction. It pairs the oldest orders with the nearest free slots. Jobs with earlier offers use the individual recovery path so rider cooldowns still apply.

On Linux, uvloop runs the event loop and httptools parses HTTP. Repeated JWTs reuse up to 1,024 verified identities per process. The lookup key depends on the signing secret. Expiry and ownership are still checked on every request. Three connections handle pings and inbox reads. The API reserves four connections for READY, dispatch and offer acceptance, leaving five for other transactions. This prevents pickup and delivery requests from taking all the dispatch connections. The `tomato_claim` function locks and verifies the order and latest location, claims an unexpired offer and sets the recovery deadline in one transaction. Look for `Dispatch timings` in the logs to separate the wait for an offer from the wait for rider acceptance.

The rider can wait for new offers with `GET /api/riders/{id}/offers?wait_seconds=8`. A committed offer wakes that rider immediately. The wait holds no database connection. The rider must still accept within 30 seconds. When a delivery frees a slot, the worker can retry a waiting order from the same restaurant immediately. Five seconds is a measured target for responsive riders with available capacity. The benchmark reports both network-inclusive time and the database time from READY to acceptance.

### 5. How does the nearest rider win?

Read [riders.py](app/riders.py), [feeds.py](app/feeds.py) and the `NEAREST` query in [dispatch.py](app/dispatch.py). A burst of GPS pings can share one SQL statement for up to 64 distinct riders. Each ping overwrites the previous position for that rider. The worker filters for fresh positions first, checks the radius with PostGIS and ranks riders by distance before choosing a free slot.

| Rider | Distance | Last ping | Free slots | Decision |
|---|---:|---:|---:|---|
| A | 100 m | 62 s | 2 | Offline |
| B | 200 m | 4 s | 0 | Full |
| C | 450 m | 3 s | 1 | First offer |
| D | 700 m | 2 s | 2 | Next candidate |

On the first pass the worker ranks eligible riders by distance to the restaurant. If C times out, the worker marks that offer expired and tries D. Previously offered riders have a 60-second cooldown from the offer's creation and untried riders come first. If nobody qualifies, the job retries after one second. The accept endpoint checks the database clock itself, so a late acceptance fails even if cleanup is delayed.

### 6. What stops two workers from taking the same slot?

Open [schema.sql](app/schema.sql) and find `one_live_offer` and `one_load_per_slot`.

Imagine rider C has two numbered bag spaces. Slot 1 already holds food. Orders X and Y become ready simultaneously, both near C.

1. Worker X locks X and C's remaining slot 2.
2. Worker Y locks Y. The query uses `SKIP LOCKED` so it can try a different slot without waiting behind X.
3. A unique index permits only one OPEN or ASSIGNED offer for each rider and slot. A second index imposes the same restriction per order. If the slot was taken after the search began, the worker searches again with a fresh database snapshot. After eight conflicting attempts the job stays due for another worker.
4. Accepting changes OPEN to ASSIGNED in the same slot. Expiry, cancellation or delivery releases it. A foreign key requires the slot to actually exist.

For two simultaneous accepts, both requests must lock the order. The second sees the first assignment after the lock is released and returns 409. Cancellation takes the same lock. These rules work across Python processes because the database owns the locks.

Acceptance also rechecks the rider's current distance and GPS freshness. If a rider stops reporting for two minutes before pickup, the worker releases their slot and searches again. Pickup and recovery lock the same order. If pickup wins, the job is removed. If recovery wins, the old rider can no longer pick up the order.

### 7. How does the customer see motion?

Open the [tracker](http://127.0.0.1:8000/track/) for a sample or connect an active order with its customer token. The diagram scales to the actual coordinates and shows straight-line distances.

Read [tracking.py](app/tracking.py). Server-Sent Events keep an HTTP response open. The customer gets a snapshot immediately. PostgreSQL sends a notification after each committed change, and the API wakes the appropriate stream. One shared listener handles notifications per API process. Reconnecting returns the latest state.

The ETA uses distance divided by an assumed speed. At 20 km/h, 2 km takes about 6 minutes. Before pickup the route includes the restaurant and a two-minute handoff. The service hides stale positions and returns no ETA if the rider's whereabouts are unknown. Road routing and live traffic would require additional data.

### 8. How do you keep the AI honest?

Read [support.py](app/support.py). The local classifier learns word frequencies from two labelled sets of example questions. A question containing “late” and “why” scores higher for delay analysis. Tracking questions call the authorized tracking function. Delay questions also call a tool that checks order timestamps and dispatch evidence.

The model selects what information to request. Code assembles the answer from those results. For example, an expired offer is evidence of a missed offer. It says nothing about traffic. If the data has no explanation the result is UNKNOWN. The operations endpoint counts the same classifications.

This is a small English intent model with deterministic tools. It has no external model bill and limited language coverage. It does not use a hosted chat model.

### 9. How do you handle the 300-order test?

Run `docker compose exec api python -m scripts.simulate --orders 300`. There are 200 slots across 100 riders. The worker must keep excess READY orders queued. The simulator releases one slot per rider, accepts the next hundred and verifies 100 paired pickups. For each pair, the server selects the shorter of two drop-off sequences and factors the first stop into the second customer's ETA.

For the location write path, show `positions` in [schema.sql](app/schema.sql). Each rider has one current PostGIS point. The `seen_at` index lets dispatch skip offline riders even when many past riders were in the same small area. Committed changes wake only subscribed streams through one LISTEN connection per process. The database pool serves short snapshot reads, so an open stream does not occupy a pooled connection.

## What the measurements establish

Run `docker compose exec api python -m scripts.simulate` to reproduce the workload. The script waits until every order is assigned before starting pickups. That exercises the entire fleet's capacity at once.

| Local run | Delivered | Maximum load | Median | 95th percentile |
|---|---:|---:|---:|---:|
| Windows Python API and client, Docker database | 200/200 | 2 | 2.47 s | 4.61 s |
| Docker Compose API, client and database | 200/200 | 2 | 0.59 s | 1.02 s |

The timer starts immediately before the READY request and stops when the rider client receives acceptance. It includes API work, queueing, offer polling and the acceptance round trip. The measurements came from two local runs with different runtime setups and a pool configuration change. They do not isolate the effect of any one change. Results vary by machine.

50,000 orders per day averages about 0.58 orders per second. Lunch peaks can be much higher. With 100 riders pinging every five seconds the intended average is 20 location writes per second. To claim production readiness, replay realistic peaks, run sustained tracking connections, measure queue age and tail latency, and test failures under load. A sleeping free service cannot promise 24-hour availability.

## Hackathon verification

[GitHub Actions for the evaluation build](https://github.com/AkhilBisht-oops/tomato-live-dispatch/actions/runs/51768819845) ran the test suite, the signed demo and both simulator sizes. A separate local Docker run with PostgreSQL limited to two cores recorded the following results.

| Orders delivered | Unique assignments | Peak load per rider | Median READY to acceptance | 95th percentile |
|---:|---:|---:|---:|---:|
| 200 | 200 | 2 | 0.58 s | 0.91 s |
| 300 | 300 | 2 | 0.49 s | 1.84 s |

The [hosted API](https://tomato-live-dispatch-sguv.onrender.com/docs) was checked separately with synthetic orders on 25 December 2026. Checks covered a signed payment, edited payload and replay rejection, live ETA updates, both support questions, paired pickup and the per-actor support limit. The load figures above measure the local setup.

## What to show if challenged

| Judge's question | Evidence to open |
|---|---|
| What if payment is replayed or the body is edited? | `test_idempotency_and_signed_webhook` in [test_api.py](tests/test_api.py) |
| What if 24 workers race for six slots? | `test_parallel_workers_and_acceptance` in [test_api.py](tests/test_api.py) |
| Do batching, adaptive concurrency and support limits work? | [test_brief.py](tests/test_brief.py) includes reversed simultaneous pickups, queue depth and parallel requests |
| Does a 30-second timeout survive a worker restart? | [test_worker.py](tests/test_worker.py) uses real elapsed time |
| What if cancellation and acceptance overlap? | [test_consistency.py](tests/test_consistency.py) checks the slot becomes available |
| What if a rider disappears before pickup? | [test_recovery.py](tests/test_recovery.py) covers reassignment and races with pickup |
| Can I change menu prices or confirm a refund twice? | [test_checkout.py](tests/test_checkout.py) checks ownership, prices and duplicate confirmations |
| Can a stranger track this order? | `test_contract_and_permissions` in [test_api.py](tests/test_api.py) |
| How do you know support is using order data? | `test_support_and_admin` checks the no-rider reason against the operations count |

For exact request bodies, accepted roles, setup, costs and limitations, see the [API guide](README.md).
