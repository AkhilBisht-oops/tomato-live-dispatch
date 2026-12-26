# Tomato Live Dispatch architecture

The Render web service runs FastAPI, a background dispatch worker and a shared PostgreSQL notification listener. PostgreSQL with PostGIS stores all durable state. The worker can also run separately.

```mermaid
flowchart LR
  C[Customer] -->|Create order or ask for help| API[FastAPI]
  P[Payment provider] -->|Signed webhook| API
  S[Restaurant] -->|Accept or mark READY| API
  R[Rider] -->|GPS, inbox and acceptance| API
  API -->|Transactions| DB[(PostgreSQL and PostGIS)]
  DB -->|Committed READY signal| W[Async dispatch worker]
  W -->|Lock jobs and reserve slots| DB
  DB -->|Change notifications| L[Shared listener]
  L -->|Wake waiting readers| API
  API -->|SSE with status, position and ETA| C
```

## Data model

| Table | Responsibility | Key constraint |
| --- | --- | --- |
| actors | Customer, restaurant, rider or admin identity and home point | UUID primary key |
| menu_prices | Restaurant menu prices | One price per restaurant and item |
| support_usage | Request count and reset time for support rate limiting | One row per actor |
| orders | Order state, destination, payment, assignment and lifecycle timestamps | Unique customer and idempotency key |
| payments | Signed provider events tied to orders | Unique event ID and locked order on payment |
| positions | Latest GPS point and server timestamp | One row per rider |
| rider_slots | Physical units of carrying capacity | Unique rider and slot |
| jobs | Durable queue, retry time and last result | One job per order |
| offers | Rider, order, slot, deadline and offer history | Partial unique indexes on active order and active rider-slot pairs |

## A delivery from payment to tracking

1. The customer submits an idempotency key. A matching retry returns the same order. A changed payload returns a conflict. A verified payment is required before restaurant acceptance.
2. Marking an order READY creates a job in the same transaction. The worker wakes after commit. A 250 ms poll covers missed signals and deadlines.
3. The worker skips locked rows, excludes positions at least 60 seconds old, and ranks eligible riders by distance within the configured radius. First offers at one restaurant can share a search. Prior offers require individual expiry and cooldown checks.
4. An open offer reserves one slot. Acceptance locks the order and verifies ownership, location, freshness and the deadline. PostgreSQL rejects a claim after 30 seconds even if the worker has yet to expire the offer. Delivery or permitted cancellation releases the slot.
5. The customer subscribes to an authenticated SSE stream. Notifications wake readers, which fetch current order facts and estimate arrival from the remaining distance. Support calls `get_order_tracking` and, for delay questions, `classify_delay` using the same database snapshot.

## Trade-offs and measured limits

- A database queue keeps order writes and job creation atomic. Dispatch shares database CPU with GPS and other transactions. Separate connection pools reserve access for time-sensitive work.
- Storing the latest position keeps updates bounded per rider. Route history would require a separate store.
- SSE fits one-way updates. The ETA uses geographic distance and an assumed speed, so traffic and road geometry can affect accuracy.
- The worker controls offer creation. Explicit acceptance also depends on rider polling and network conditions. In three public runs of commit `a378fca`, 874 of 900 assignments met the five-second database target and 861 met the end-to-end target. All 900 deliveries were verified.
- Free hosting can sleep. The worker resumes from durable jobs, but dispatch is paused while the service sleeps.
