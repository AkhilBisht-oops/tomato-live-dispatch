# Tomato Live Dispatch

A FastAPI service for paid orders, nearby rider offers, live delivery tracking and grounded support. One Python codebase, PostgreSQL with PostGIS, and a durable job queue. The local demo needs no external API key.

**Live evaluation API** · [Base URL](https://tomato-live-dispatch-sguv.onrender.com) · [Swagger UI](https://tomato-live-dispatch-sguv.onrender.com/docs) · [OpenAPI JSON](https://tomato-live-dispatch-sguv.onrender.com/openapi.json) · [Health](https://tomato-live-dispatch-sguv.onrender.com/health) · [Tracking page](https://tomato-live-dispatch-sguv.onrender.com/track/)

Use synthetic data only. The free web service may need a minute to wake. The evaluation database is scheduled to expire on 24 January 2027. For the automated test hooks, use the service origin without `/docs` as the base URL.

See [how dispatch works](ARCHITECTURE.md) for the system diagram, data model and concurrency trade-offs.

[![Dispatch checks](https://github.com/AkhilBisht-oops/tomato-live-dispatch/actions/workflows/test.yml/badge.svg)](https://github.com/AkhilBisht-oops/tomato-live-dispatch/actions/workflows/test.yml)

[Deploy the evaluation stack to Render](https://render.com/deploy?repo=https://github.com/AkhilBisht-oops/tomato-live-dispatch) · [Required endpoints](#api-contract) · [Deployment checks](#runtime-and-deployment-checks)

## Run locally

Use Python 3.13 and Docker Desktop with Linux containers. Run these commands in this folder. Setup creates a local `.env` only if one does not exist.

```powershell
python -m scripts.setup
docker compose up -d --build --wait
docker compose exec api python -m scripts.demo
```

Open [Swagger UI](http://127.0.0.1:8000/docs), [OpenAPI JSON](http://127.0.0.1:8000/openapi.json) or [health](http://127.0.0.1:8000/health). The API and database ports bind only to localhost. A first build requires internet access to fetch images and packages. Give the API a few seconds to finish startup before running the demo.

The demo submits a real order twice, checks unpaid rejection, signs a mock payment, drives the restaurant and rider, consumes the live stream, asks both support questions and completes delivery. The second submission must have the original ID. No credentials are printed.

Open the [delivery tracker](http://127.0.0.1:8000/track/) to preview the route display. To track a live order, create actors and place an order through Swagger, then enter its ID and the customer's bearer token in the tracker. It plots the restaurant, rider and destination locally using GPS coordinates. Choose **Play sample delivery** to follow a simulated order without a token. The page keeps the token out of URLs and browser storage.

```powershell
docker compose exec api python -m scripts.simulate
docker compose exec api python -m scripts.simulate --orders 300
docker compose logs --tail 40 api
docker compose stop
docker compose start
```

The simulator creates 100 riders with two slots each and 200 paid orders. It sends positions on a five-second schedule, polls for offers and holds all 200 assignments simultaneously before pickup. The final movement and completion are accelerated. Run it on an isolated local stack. Each run leaves the synthetic order history in the database.

The 300-order check uses the same 100 moving riders and a 120-second wall-clock limit. It creates the entire backlog before completing any deliveries. With all 200 slots occupied, one order per rider completes, allowing 100 more assignments. The final 200 orders are collected as 100 two-stop routes. The client checks every accepted order ID, each rider's concurrent load, both stops and all final statuses. These are accelerated synthetic deliveries.

### Five-second assignment benchmark

On an isolated evaluation deployment with the matching `WEBHOOK_SECRET`, run `python -m scripts.benchmark` from the project environment. The default target is localhost. Set `BASE_URL` to use your own warmed-up service. This creates persistent synthetic records. Allow at least 60 seconds between runs so previous riders go offline.

The test schedules three orders per second from second 3 through second 102.67, sends GPS every five seconds and keeps all 200 slots occupied before releasing one per rider. All 300 orders must finish in 120 seconds. The scenario uses accelerated deliveries, and 300 authenticated readbacks follow the timed phase. The JSON report contains two measurements for each order.

* The client measures time from starting the READY request through receiving the successful acceptance, including network and polling.
* PostgreSQL records `ready_at` and `assigned_at` on the two state changes. The readback verifies those times and the assigned rider.

The benchmark fails if any assignment exceeds five seconds by either measure. The default mode (`--poll`) uses the original 2.5-second polling interval and 48 shared connections. Rider clients start polling between seconds 4 and 6.5. Use `--long-poll` to compare an eight-second wait per rider with separate inbox connections. A single load generator opening 100 concurrent waiting connections can experience substantial startup delays. Rider response time, network conditions and free capacity affect the result.

Use `python -m scripts.benchmark --steady` to model riders with evenly spaced GPS reports. Every rider still sends one update every five seconds. Their first pings span the five-second interval instead of clustering in the first two seconds. Each rider starts checking the inbox between seconds 3 and 5, polls every two seconds while available and accepts independent offers concurrently. The 48-request limit, 300-order arrival schedule, 200-slot capacity check, explicit acceptance endpoint and both five-second measurements are unchanged.

The benchmark attempts restaurant cancellation of its own unfinished orders on interruption. If it lost its credentials, an operator can set `EVAL_CANCEL_BENCHMARK_AT` to the UTC start time printed by the benchmark and restart once. This evaluation-only recovery matches one incomplete benchmark with 100–299 synthetic orders, at least three minutes old, before any pickup. It checks the restaurant, route, amount and idempotency keys. It cancels only the remaining unfinished orders, preserves existing cancellation timestamps and removes their pending jobs. Clear the setting after use.

### Python development and tests

The local database in Compose is exposed at port 55437. With Python 3.13 on Windows, use the following commands. On Linux or macOS replace `.venv\Scripts\python.exe` with `.venv/bin/python`.

```powershell
python -m scripts.setup
docker compose up -d db
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pytest -q
```

Each test gets a new PostgreSQL schema and drops only that test schema. Use a local test database with permission to create schemas and enable PostGIS. The suite includes a real 30-second deadline, so allow about a minute. To run the API from source, stop the Compose API first, then run `.\.venv\Scripts\python.exe run.py`. The launcher selects the Windows event loop that psycopg needs.

## API contract

Call `POST /api/eval/actors` with the following JSON when `ENABLE_EVAL=true`.

```json
{"riders":2,"restaurants":1,"customers":1,"near":{"lat":17.385,"lng":78.4867},"rider_capacity":2}
```

Each actor has `id` and `token`, and riders have `capacity`. In Swagger, click **Authorize** and paste just the token of the actor taking the current step. In other clients, send `Authorization: Bearer <token>`. Tokens last 24 hours. The restaurant and default delivery addresses start at `near`. Riders become available after their first GPS ping.

| Method and path | Actor | Body or result |
|---|---|---|
| POST `/api/orders` | Customer | Include `Idempotency-Key` and the JSON below. Returns 201 with `id`, `status`, `total`, `paid`, actor IDs and creation time. |
| GET `/api/orders/{id}` | Owner, restaurant, assigned rider or admin | Current order including nullable `ready_at` and `assigned_at` |
| PUT `/api/restaurants/{id}/menu/{item_id}` | Owning restaurant | Set a unit price with `{"price":90}` |
| POST `/api/orders/{id}/refund` | Admin | Confirm an external full refund with `{"reference":"refund-42"}` |
| POST `/api/payments/webhook` | Signed provider | Exact signature format below |
| POST `/api/orders/{id}/status` | See transitions | `{"status":"ACCEPTED"}` |
| POST `/api/riders/{id}/location` | That rider | `{"lat":17.386,"lng":78.4867}` every 5 seconds |
| GET `/api/riders/{id}/offers` | That rider | `{"offers":[{"offer_id":"…","order_id":"…"}]}`. Optional `wait_seconds` from 0 to 10, default 0. |
| POST `/api/riders/{id}/offers/{offerId}/accept` | That rider | No body. Assigned order stays READY until pickup. |
| POST `/api/riders/{id}/batch-pickup` | Assigned rider | `{"order_ids":["<uuid>","<uuid>"]}` returns two ordered stops and `distance_m` |
| GET `/api/orders/{id}/track` | Customer who owns the order or admin | SSE stream |
| POST `/api/support/ask` | Owner or admin | `{"order_id":"…","question":"Why is it late?"}` |
| GET `/api/admin/delays` | Admin | Counts by reason across active orders |
| GET `/api/admin/dispatch` | Admin | Pending orders, pickups, due jobs, queue lag, no-rider searches, expired offers and abandoned pickups |
| GET `/api/admin/refunds` | Admin | Oldest 100 paid cancellations waiting for a refund |
| GET `/health` | Public | Database connectivity and background task status |

Example order body, with the actual restaurant UUID substituted.

```json
{
  "restaurant_id":"c11e52f2-0747-4c53-8b24-34d4c81777c7",
  "items":[{"item_id":"dosa","name":"Dosa","quantity":2,"price":90}],
  "delivery_location":{"lat":17.403,"lng":78.4867}
}
```

Every basket item needs a price. A supplied total must match the sum of quantity times price. Amounts use the same currency units and up to two decimals. Retries with `100`, `100.0` and `"100.00"` share a fingerprint, including for unit prices. Changing a quantity or item still conflicts.

With `ENABLE_EVAL=true`, a total alone is also accepted. With evaluation disabled, each item needs an `item_id` and the price must match the restaurant's saved menu. For the example above, the restaurant first sends `PUT /api/restaurants/{id}/menu/dosa` with `{"price":90}`. Replaying an existing order preserves its original price after menu changes. Production actor provisioning and a real provider are outside the demo. Never use the evaluation secret for real transactions.

### Payment and state

The body is `{"id":"evt-1","type":"payment.succeeded","data":{"order_id":"…","amount":180}}`. Compute the lowercase hex HMAC-SHA256 over the ASCII Unix timestamp, a literal dot and the unchanged request bytes. Send `X-Signature: t=<seconds>,v1=<hex>`. The allowed clock difference is 300 seconds. See [the signing example](scripts/client.py). A valid new event returns 200. Invalid or stale signatures return 401. An event replay, reused event ID, second payment for a paid order, cancelled order or amount mismatch returns 409. Concurrent copies produce exactly one payment record. The restaurant must still accept the order.

| From | To | Who and when |
|---|---|---|
| PLACED | ACCEPTED | Owning restaurant, after payment |
| ACCEPTED | READY | Owning restaurant, creating one queue job |
| READY | PICKED_UP | Assigned rider only |
| PICKED_UP | DELIVERED | Assigned rider only, releasing the slot |
| PLACED | CANCELLED | Customer, owning restaurant or admin |
| ACCEPTED or READY | CANCELLED | Owning restaurant or admin, withdrawing open or assigned offers |

Paid cancellations automatically appear in the admin refund queue, including existing paid cancellations on upgrade. The order shows `refund_status=PENDING`. Complete the full refund with the provider, then record its unique reference using the admin confirmation endpoint. A replay with the same reference returns the original confirmation time. The order stays CANCELLED, `paid` records the historical payment and `refund_status` becomes REFUNDED. Unpaid cancellations show NONE. This service tracks refunds and does not transfer funds. Admin tokens are issued by `docker compose exec api python run.py admin`. Keep the printed token private.

### Rider recovery

Acceptance checks the latest GPS ping against both the 60-second freshness limit and the restaurant radius. A READY assignment keeps its job until pickup. The worker gives the rider two minutes from acceptance or their last ping, whichever is later. After that it withdraws the assignment, frees the slot, and searches again. The former rider loses pickup rights. A successful pickup ends automatic recovery to avoid a second collection. On upgrade, startup restores missing monitoring jobs for READY assignments.

An example error is `{"error":{"code":409,"message":"Payment required before acceptance"}}`. Authentication failures use 401, permission failures 403, missing resources 404, state or key conflicts 409, and invalid inputs 422.

### Dispatch, batching and rate limits

GPS writes and inbox reads have independent queues. Each consumer groups up to 64 requests already waiting, with no timer. Consecutive updates to one rider go into successive statements so each ping is acknowledged after its own write commits. Every inbox request reads current offers from PostgreSQL and returns only its rider's rows. The health endpoint monitors both consumers.

Pickup and delivery each use one guarded SQL statement. Delivery frees the rider's slot and wakes a waiting job in the same transaction. When a capacity retry is due, the worker uses the original READY time to keep older orders ahead of new arrivals. It reserves the slot, updates the job and signals the rider in one statement.

For assignments taking at least four seconds from READY, a `Slow assignment` line records the total and each stage for that claim in milliseconds. It omits rider and order IDs so operators can diagnose individual delays without logging customer data.

Before reporting readiness, the service loads PostGIS on 12 connections. Four are dedicated to READY, dispatch and offer acceptance. Five serve other transactions, including pickups and deliveries. Three handle GPS and offer inboxes. The separate notification listener has one connection. A guarded READY update and its queue insert share a single statement. The worker starts a notified job immediately. Rider acceptance calls `tomato_claim` in PostgreSQL, where the order and GPS locks, expiry check, assignment and recovery deadline share one transaction.

The worker uses the last 60 seconds of positions for the city. It applies the PostGIS radius check to those recent positions and computes distance once per eligible rider before checking capacity slots. This keeps historical pings from dominating searches in busy areas. The distance calculation still scales with the number of active riders.

Each group of 100 successful claims emits a `Dispatch timings` log line with median, 95th percentile and maximum milliseconds. `ready_to_offer` includes waiting for capacity. `offer_to_claim_request` covers the time until PostgreSQL receives the acceptance statement, including polling, rider response, network transit and any wait for a connection. `claim_sql` measures the time inside PostgreSQL until assignment. `accept_handler` measures the overlapping application interval through the database response. These aggregate logs contain no identifiers. The benchmark includes the HTTP response to the client.

To wait for an offer, call `GET /api/riders/{id}/offers?wait_seconds=8` while the rider has space. Existing offers return immediately. An empty inbox waits for a committed offer or returns an empty list on timeout. Reissue the request after handling the response and keep sending GPS in parallel. Use `wait_seconds=0` for an immediate snapshot. With the parameter omitted, a poll normally returns immediately. When a delivery wakes a waiting job, the first poll by that rider in the following second may wait up to 450 ms for a replacement offer. This avoids missing the worker’s commit by a few milliseconds. The hint is local to the API process. It holds no database connection and never selects a rider. Each rider must explicitly accept the offer.

The API registers a rider-specific event before reading the inbox. It releases the database connection during the wait. One shared listener receives PostgreSQL notifications and wakes that rider. The API verifies open offers against the database again before responding. A delivery or cancellation that frees a slot brings forward one waiting job for the same restaurant. Only the worker chooses a rider.

* Dispatch runs outside the request. Committing a READY job wakes the in-process worker through PostgreSQL NOTIFY. A 250 ms fallback poll covers missed signals, worker restarts and expiry deadlines. The embedded worker can create first offers for up to three orders at the same restaurant in one database round trip. The standalone worker can handle four. The oldest waiting orders get the nearest free slots. Orders with prior offers follow individual expiry and retry rules. Each search starts with the nearest online rider with room inside the radius. An open offer reserves a slot for 30 seconds. After expiry the worker tries another rider, with a 60-second cooldown from offer creation for that order and rider.
* A rider can use batch pickup after separately accepting two READY orders from one restaurant with destinations at most 1 km apart. The transaction locks both orders and picks both up or neither. The rider receives the shorter of the two straight-line routes. Deliver each stop via its normal status endpoint. The second customer's ETA includes travel via the first stop and one minute for handoff until that delivery completes. Customer streams omit other customers' coordinates and IDs.
* Support accepts 30 questions per authenticated actor per 60-second window, shared across API processes. Excess requests return 429 with `Retry-After` in seconds. The support limit never blocks location pings, the evaluation hooks, or rider acceptance.

### Tracking and support

```powershell
curl.exe -N -H "Authorization: Bearer <customer-token>" http://127.0.0.1:8000/api/orders/<order-id>/track
```

Each SSE `data:` line is JSON with `order_id`, `status`, `rider_id`, `restaurant_location`, `delivery_location`, `rider_location`, `distance_m` and `eta_minutes`. The first event is a snapshot. After assignment, committed pings and status changes wake listeners. Five-second keepalives also reconcile missed notifications. A stream closes when its JWT expires. Reconnect with a fresh token to obtain current state. Intermediate updates may coalesce. Use streaming fetch for browser clients that need Authorization headers.

ETA is a straight-line estimate at 20 km/h. Before pickup it includes the trip to the restaurant and two minutes for collection. A missing or stale position yields a null ETA. The terminal event closes the stream and hides location. No traffic or road-routing claims are made.

Support uses a small local multinomial Naive Bayes classifier trained on examples in [support.py](app/support.py). The intent selects tracking or tracking plus delay analysis. Each answer reads all its evidence from one consistent database snapshot. The response is assembled from authenticated tool results. The model does not generate order facts. Delay categories are `RESTAURANT_DELAY`, `NO_RIDER_AVAILABLE`, `OFFER_TIMEOUT`, `PICKUP_DELAY`, `DELIVERY_DELAY` and `UNKNOWN`. These are operating rules, not evidence of a particular traffic or restaurant incident.

Payment and refund questions such as “Where is my refund?” use the authenticated order record. The service reports whether a payment or refund was recorded and avoids guessing bank processing times.

## Runtime and deployment checks

Use separate databases and secrets for evaluation and production. On first startup after this upgrade, the service records the configured `ENABLE_EVAL` mode in the database schema. Verify the setting before connecting to existing data. A later mismatch stops startup. Set the same mode on the API, worker and admin command. Stop old workers before upgrading so all processes follow the same assignment rules.

The [CI workflow](.github/workflows/test.yml) runs the database tests, Docker build, smoke checks, demo and simulation on pushes and pull requests. Run `python -m scripts.smoke` for read-only checks on a running service. Set `BASE_URL` to check a deployed URL. Run the demo and simulation only against evaluation data.

| Setting | Meaning |
|---|---|
| `DATABASE_URL` | Direct PostgreSQL URL supporting PostGIS and LISTEN. Avoid transaction poolers for the listener. |
| `JWT_SECRET` | Private random key, at least 32 characters. Generated locally by setup. |
| `WEBHOOK_SECRET` | A random key for local demos. For the evaluation deployment, enter the signing key supplied in the competition brief. |
| `ENABLE_EVAL` | Defaults off. Local setup and the evaluation blueprint enable synthetic actors. |
| `RADIUS_METERS` | Search radius, default 5000. |
| `RUN_WORKER` | Defaults true. Set false for a separate `python run.py worker` process. |
| `ACCESS_LOG` | Set true to log each HTTP request. Off by default to reduce work on the free instance. Errors and startup events still log. |
| `PORT`, `HOST` | Default 8000 and 127.0.0.1. The container listens on all container interfaces. |
| `BASE_URL` | Optional simulator and demo override. Defaults to the local API. |

The [Render blueprint](render.yaml) explicitly requests a **free web service and free Postgres**. A single web service runs FastAPI, a queue consumer and an SSE notification listener. It needs no paid worker or model account. Enter the exact competition signing key for `WEBHOOK_SECRET` when prompted. The blueprint sets `ENABLE_EVAL=true` and generates a separate JWT key.

After deployment, set `BASE_URL` to your HTTPS service URL and supply the same `WEBHOOK_SECRET` to the demo client outside Git. Run `python -m scripts.smoke` then `python -m scripts.demo`. Expect tracking and dispatch in health, one successful signed payment, replay rejection, moving coordinates, a declining ETA and a final DELIVERED event. Share the base URL and `/docs` with judges.

Keep `.env`, virtual environments and logs out of Git. To deploy this repository in Render, select **New → Blueprint**, select the repository, enter the webhook key from the competition brief for `WEBHOOK_SECRET` and confirm both plans are free before applying. If no free database is available, stop before accepting any paid resource. Verify `/health`, `/docs` and the signed demo against the deployment. A live evaluation endpoint allows anyone to mint synthetic actors, so isolate it from real data.

[Render free limits](https://render.com/docs/free) include idle sleep after 15 minutes, a cold start that can take about a minute, and a database that expires after 30 days. Schedule deployment around judging. The queue survives an API restart but cannot dispatch while the service sleeps. This plan cannot guarantee always-on response times. [Render supports PostGIS](https://render.com/docs/postgresql-extensions). See the [Blueprint reference](https://render.com/docs/blueprint-spec) for plan settings.

## Submission guide

The [live API](https://tomato-live-dispatch-sguv.onrender.com/docs) provides an interactive Swagger interface. For test logins, use the evaluation actor request in [API contract](#api-contract) and authorize with the returned token for each role. Local administrators can use `python run.py admin`. Keep all tokens private.

### Feature status

The API implements JWT roles, idempotent orders, signed mock payments, location ingestion, asynchronous offers, explicit acceptance, SSE tracking, ETA and order support. Two-order pickup and support rate limiting are available. The five-second acceptance target remains inconsistent.

Three public runs on commit `a378fca` used 100 riders and 300 orders each. Every delivery finished in under two minutes per run, with no observed duplicate assignments or capacity breaches. Database assignments within five seconds were 300, 300 and 274. The client received 299, 299 and 263 successful acceptance responses within five seconds.

### AI usage log

| Area | Assistance | Verification |
| --- | --- | --- |
| Code review and implementation | OpenAI Codex reviewed the backend and helped implement fixes for order handling, dispatch concurrency, recovery and database performance. | Database integration tests, concurrency checks and GitHub Actions |
| Deployment and testing | Codex helped deploy to Render, inspect service logs and run the unchanged simulator. | Public smoke checks, three timed runs and authenticated readbacks of all 900 orders |
| Tracking page | Codex updated the delivery steps, route display and sample walkthrough. | Desktop and mobile browser checks, including live updates and sample playback |
| Documentation | Codex drafted architecture notes, a project summary and submission materials. | Based on the implementation and recorded benchmark results |

The application uses a local intent classifier. Its order status and delay explanations come from authenticated database tools. No external language model is required at runtime.
