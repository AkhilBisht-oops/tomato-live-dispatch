# Tomato Live Dispatch

A FastAPI service for paid orders, nearby rider offers, live delivery tracking and grounded support. One Python codebase, PostgreSQL with PostGIS, and a durable job queue. The local demo needs no external API key.

**Start with [the judge walkthrough](JUDGES.md)** for a two-minute explanation, an example race and questions to rehearse.

## Run locally

Use Python 3.13 and Docker Desktop with Linux containers. Run these commands in this folder. Setup creates a local `.env` only if one does not exist.

```powershell
python -m scripts.setup
docker compose up -d --build --wait
docker compose exec api python -m scripts.demo
```

Open [Swagger UI](http://127.0.0.1:8000/docs), [OpenAPI JSON](http://127.0.0.1:8000/openapi.json) or [health](http://127.0.0.1:8000/health). The API and database ports bind only to localhost. A first build requires internet access to fetch images and packages. Give the API a few seconds to finish startup before running the demo.

The demo submits a real order twice, checks unpaid rejection, signs a mock payment, drives the restaurant and rider, consumes the live stream, asks both support questions and completes delivery. The second submission must have the original ID. No credentials are printed.

```powershell
docker compose exec api python -m scripts.simulate
docker compose logs --tail 40 api
docker compose stop
docker compose start
```

The simulator creates 100 riders with two slots each and 200 paid orders. It sends positions on a five-second schedule, polls for offers and holds all 200 assignments simultaneously before pickup. The final movement and completion are accelerated. Run it on an isolated local stack. Each run leaves the synthetic order history in the database.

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
| GET `/api/orders/{id}` | Owner, restaurant, assigned rider or admin | Current order |
| POST `/api/payments/webhook` | Signed provider | Exact signature format below |
| POST `/api/orders/{id}/status` | See transitions | `{"status":"ACCEPTED"}` |
| POST `/api/riders/{id}/location` | That rider | `{"lat":17.386,"lng":78.4867}` every 5 seconds |
| GET `/api/riders/{id}/offers` | That rider | `{"offers":[{"offer_id":"…","order_id":"…"}]}` |
| POST `/api/riders/{id}/offers/{offerId}/accept` | That rider | No body. Assigned order stays READY until pickup. |
| GET `/api/orders/{id}/track` | Customer who owns the order or admin | SSE stream |
| POST `/api/support/ask` | Owner or admin | `{"order_id":"…","question":"Why is it late?"}` |
| GET `/api/admin/delays` | Admin | Counts by reason across active orders |
| GET `/health` | Public | Database connectivity and background task status |

Example order body, with the actual restaurant UUID substituted.

```json
{
  "restaurant_id":"c11e52f2-0747-4c53-8b24-34d4c81777c7",
  "items":[{"name":"Dosa","quantity":2,"price":90}],
  "delivery_location":{"lat":17.403,"lng":78.4867}
}
```

The evaluation API accepts a positive `total` instead of priced items. Amounts are in the same currency units for both endpoints, with up to two decimals. The database uses fixed-point numbers. A supplied total must match fully priced items. A real checkout would use a trusted menu and provider. Never use the public evaluation secret for real transactions.

### Payment and state

The body is `{"id":"evt-1","type":"payment.succeeded","data":{"order_id":"…","amount":180}}`. Compute the lowercase hex HMAC-SHA256 over the ASCII Unix timestamp, a literal dot and the unchanged request bytes. Send `X-Signature: t=<seconds>,v1=<hex>`. The allowed clock difference is 300 seconds. See [the signing example](scripts/client.py). Duplicate event IDs for the same order return success without applying a second payment. The restaurant must still accept the order.

| From | To | Who and when |
|---|---|---|
| PLACED | ACCEPTED | Owning restaurant, after payment |
| ACCEPTED | READY | Owning restaurant, creating one queue job |
| READY | PICKED_UP | Assigned rider only |
| PICKED_UP | DELIVERED | Assigned rider only, releasing the slot |
| PLACED | CANCELLED | Customer, owning restaurant or admin |
| ACCEPTED or READY | CANCELLED | Owning restaurant or admin, withdrawing open or assigned offers |

Cancellation policy is a project decision because the brief leaves the cutoffs open. A cancellation does not process refunds. Delivered and cancelled orders are terminal. Admin tokens are issued only from the trusted server command `docker compose exec api python run.py admin`. Keep the printed token private.

An example error is `{"error":{"code":409,"message":"Payment required before acceptance"}}`. Authentication failures use 401, permission failures 403, missing resources 404, state or key conflicts 409, and invalid inputs 422.

### Tracking and support

```powershell
curl.exe -N -H "Authorization: Bearer <customer-token>" http://127.0.0.1:8000/api/orders/<order-id>/track
```

Each SSE `data:` line is JSON with `order_id`, `status`, `rider_id`, `rider_location`, `distance_m` and `eta_minutes`. The first event is a snapshot. After assignment, committed pings and status changes wake listeners. Five-second keepalives also reconcile missed notifications. Reconnect to obtain current state. Intermediate updates may coalesce. Use streaming fetch for browser clients that need Authorization headers.

ETA is a straight-line estimate at 20 km/h. Before pickup it includes the trip to the restaurant and two minutes for collection. A missing or stale position yields a null ETA. The terminal event closes the stream and hides location. No traffic or road-routing claims are made.

Support uses a small local multinomial Naive Bayes classifier trained on examples in [support.py](app/support.py). The intent selects tracking or tracking plus delay analysis. The response is assembled from authenticated tool results. The model does not generate order facts. Delay categories are `RESTAURANT_DELAY`, `NO_RIDER_AVAILABLE`, `OFFER_TIMEOUT`, `PICKUP_DELAY`, `DELIVERY_DELAY` and `UNKNOWN`. These are operating rules, not evidence of a particular traffic or restaurant incident.

## Runtime and future free deployment

| Setting | Meaning |
|---|---|
| `DATABASE_URL` | Direct PostgreSQL URL supporting PostGIS and LISTEN. Avoid transaction poolers for the listener. |
| `JWT_SECRET` | Private random key, at least 32 characters. Generated locally by setup. |
| `WEBHOOK_SECRET` | A random key for local demos. For the evaluation deployment, enter the signing key supplied in the competition brief. |
| `ENABLE_EVAL` | Defaults off. Local setup and the evaluation blueprint enable synthetic actors. |
| `RADIUS_METERS` | Search radius, default 5000. |
| `RUN_WORKER` | Defaults true. Set false for a separate `python run.py worker` process. |
| `PORT`, `HOST` | Default 8000 and 127.0.0.1. The container listens on all container interfaces. |
| `BASE_URL` | Optional simulator and demo override. Defaults to the local API. |

The [Render blueprint](render.yaml) explicitly requests a **free web service and free Postgres**. A single web service runs FastAPI, a queue consumer and an SSE notification listener. It needs no paid worker or model account. The blueprint has not been deployed.

Keep `.env`, virtual environments and logs out of Git. To deploy this repository in Render, select **New → Blueprint**, select the repository, enter the webhook key from the competition brief for `WEBHOOK_SECRET` and confirm both plans are free before applying. If no free database is available, stop before accepting any paid resource. Verify `/health`, `/docs` and the signed demo against the deployment. A live evaluation endpoint allows anyone to mint synthetic actors, so isolate it from real data.

[Render free limits](https://render.com/docs/free) include idle sleep after 15 minutes, a cold start that can take about a minute, and a database that expires after 30 days. Schedule deployment around judging. The queue survives an API restart but cannot dispatch while the service sleeps. This plan cannot guarantee always-on response times. [Render supports PostGIS](https://render.com/docs/postgresql-extensions). See the [Blueprint reference](https://render.com/docs/blueprint-spec) for plan settings.
