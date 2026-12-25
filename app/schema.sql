-- Run on an empty database or re-run safely at startup.
CREATE EXTENSION IF NOT EXISTS postgis;

CREATE TABLE IF NOT EXISTS actors (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    role text NOT NULL CHECK (role IN ('restaurant','rider','customer','admin')),
    home geography(Point,4326) NOT NULL
);

CREATE TABLE IF NOT EXISTS menu_prices (
    restaurant_id uuid REFERENCES actors,
    item_id text CHECK (length(item_id) BETWEEN 1 AND 200),
    price numeric(14,2) NOT NULL CHECK (price > 0),
    PRIMARY KEY (restaurant_id,item_id)
);

-- Each physical capacity unit has an address. A rider with capacity 2 has slots 1 and 2.
CREATE TABLE IF NOT EXISTS rider_slots (
    rider_id uuid REFERENCES actors,
    slot smallint CHECK (slot > 0),
    PRIMARY KEY (rider_id,slot)
);
CREATE TABLE IF NOT EXISTS positions (
    rider_id uuid PRIMARY KEY REFERENCES actors,
    point geography(Point,4326) NOT NULL,
    seen_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS positions_geo ON positions USING gist(point);

-- One window per support caller, shared by every API process.
CREATE TABLE IF NOT EXISTS support_usage (
    actor_id uuid PRIMARY KEY,
    reset_at timestamptz NOT NULL,
    requests integer NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id uuid NOT NULL REFERENCES actors,
    restaurant_id uuid NOT NULL REFERENCES actors,
    rider_id uuid REFERENCES actors,
    idem text NOT NULL,
    fingerprint text NOT NULL,
    total numeric(14,2) NOT NULL CHECK(total > 0),
    items jsonb NOT NULL,
    destination geography(Point,4326) NOT NULL,
    status text NOT NULL DEFAULT 'PLACED'
        CHECK(status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    paid_at timestamptz,
    accepted_at timestamptz,
    ready_at timestamptz,
    assigned_at timestamptz,
    picked_at timestamptz,
    finished_at timestamptz,
    UNIQUE(customer_id,idem),
    CHECK(status IN ('PLACED','CANCELLED') OR paid_at IS NOT NULL),
    CHECK(status NOT IN ('PICKED_UP','DELIVERED') OR rider_id IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS customer_orders ON orders(customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS active_orders ON orders(status, rider_id)
    WHERE status IN ('ACCEPTED','READY','PICKED_UP');
ALTER TABLE orders ADD COLUMN IF NOT EXISTS refunded_at timestamptz;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS refund_reference text;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS prior_stop_id uuid REFERENCES orders;
CREATE UNIQUE INDEX IF NOT EXISTS one_refund_reference ON orders(refund_reference)
    WHERE refund_reference IS NOT NULL;
CREATE INDEX IF NOT EXISTS pending_refunds ON orders(finished_at)
    WHERE status='CANCELLED' AND paid_at IS NOT NULL AND refunded_at IS NULL;

CREATE TABLE IF NOT EXISTS payments (
    event_id text PRIMARY KEY,
    order_id uuid NOT NULL REFERENCES orders,
    amount numeric(14,2) NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS jobs (
    order_id uuid PRIMARY KEY REFERENCES orders,
    due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_result text
);
CREATE INDEX IF NOT EXISTS due_jobs ON jobs(due_at);
CREATE INDEX IF NOT EXISTS waiting_jobs ON jobs(due_at)
    WHERE last_result='NO_RIDER_AVAILABLE';
CREATE TABLE IF NOT EXISTS offers (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id uuid NOT NULL REFERENCES orders,
    rider_id uuid NOT NULL,
    slot smallint NOT NULL,
    state text NOT NULL DEFAULT 'OPEN'
        CHECK(state IN ('OPEN','EXPIRED','ASSIGNED','DONE','CANCELLED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL DEFAULT clock_timestamp() + interval '30 seconds',
    FOREIGN KEY (rider_id,slot) REFERENCES rider_slots
);
CREATE UNIQUE INDEX IF NOT EXISTS one_live_offer ON offers(order_id)
    WHERE state IN ('OPEN','ASSIGNED');
CREATE UNIQUE INDEX IF NOT EXISTS one_load_per_slot ON offers(rider_id,slot)
    WHERE state IN ('OPEN','ASSIGNED');
CREATE INDEX IF NOT EXISTS offer_history ON offers(order_id, rider_id, created_at DESC);
CREATE INDEX IF NOT EXISTS rider_inbox ON offers(rider_id,created_at) WHERE state='OPEN';
ALTER TABLE offers ADD COLUMN IF NOT EXISTS abandoned_at timestamptz;

-- Older versions deleted the job on acceptance. Resume monitoring those riders too.
INSERT INTO jobs(order_id,last_result)
SELECT id,'ASSIGNED' FROM orders WHERE status='READY' AND rider_id IS NOT NULL
ON CONFLICT DO NOTHING;

-- PostgreSQL delivers NOTIFY after commit. A rolled-back change never reaches tracking.
CREATE OR REPLACE FUNCTION signal_tracking() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME='positions' THEN
        PERFORM pg_notify('tomato_changes', NEW.rider_id::text);
    ELSE
        PERFORM pg_notify('tomato_changes', NEW.id::text);
        IF NEW.status='DELIVERED' THEN
            -- Other active stops on this rider's route need a new ETA.
            PERFORM pg_notify('tomato_changes', NEW.rider_id::text);
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE OR REPLACE TRIGGER ping_changed AFTER INSERT OR UPDATE ON positions
    FOR EACH ROW EXECUTE FUNCTION signal_tracking();
CREATE OR REPLACE TRIGGER order_changed AFTER UPDATE OF status,rider_id ON orders
    FOR EACH ROW EXECUTE FUNCTION signal_tracking();
