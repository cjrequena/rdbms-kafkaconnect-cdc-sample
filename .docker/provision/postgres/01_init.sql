-- =====================================================================================================================
-- PostgreSQL: sample business table + change-tracking (outbox) table filled by a trigger.
-- Runs once, on first start of an empty data volume (docker-entrypoint-initdb.d).
-- =====================================================================================================================

-- ---------------------------------------------------------------------------------------------------------------------
-- Business table
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE orders (
    id              BIGSERIAL PRIMARY KEY,
    customer_id     BIGINT        NOT NULL,
    order_date      DATE          DEFAULT CURRENT_DATE NOT NULL,
    status          VARCHAR(20)   DEFAULT 'PENDING' NOT NULL,
    total_amount    NUMERIC(10,2) NOT NULL,
    currency        VARCHAR(3)    DEFAULT 'USD' NOT NULL,
    notes           VARCHAR(500),
    created_at      TIMESTAMP(6)  DEFAULT (now() AT TIME ZONE 'UTC') NOT NULL
);

-- ---------------------------------------------------------------------------------------------------------------------
-- Change-tracking table polled by Kafka Connect (mode = timestamp+incrementing on created_at + id)
--
-- created_at is always stored in UTC, whatever the client session's time zone is. A plain
-- CURRENT_TIMESTAMP into a TIMESTAMP column would use the session time zone, and a client in UTC+1
-- would write rows "in the future" that the connector skips until the clock catches up.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE change_tracking (
    id                  BIGSERIAL PRIMARY KEY,
    table_name          VARCHAR(100) NOT NULL,
    type                VARCHAR(20)  NOT NULL,   -- INSERT | UPDATE | DELETE
    data_content_type   VARCHAR(100),
    data                JSONB CHECK (jsonb_typeof(data) = 'object'),
    data_base64         TEXT,
    created_at          TIMESTAMP(6) DEFAULT (clock_timestamp() AT TIME ZONE 'UTC') NOT NULL
);

-- Supports the connector's query: WHERE created_at ... AND id ... ORDER BY created_at, id
CREATE INDEX ix_change_tracking_created_at_id ON change_tracking (created_at, id);

-- ---------------------------------------------------------------------------------------------------------------------
-- Trigger
-- ---------------------------------------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION trg_orders_change_tracking_fn()
RETURNS TRIGGER AS $$
DECLARE
    r           orders%ROWTYPE;
    v_json_data JSONB;
BEGIN
    -- NEW for INSERT/UPDATE, OLD for DELETE
    IF TG_OP = 'DELETE' THEN r := OLD; ELSE r := NEW; END IF;

    v_json_data := jsonb_build_object(
        'id',           r.id,
        'customer_id',  r.customer_id,
        'order_date',   to_char(r.order_date, 'YYYY-MM-DD'),
        'status',       r.status,
        'total_amount', r.total_amount,
        'currency',     r.currency,
        'notes',        r.notes,
        'created_at',   to_char(r.created_at, 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
    );

    INSERT INTO change_tracking (table_name, type, data_content_type, data, data_base64)
    VALUES (
        'ORDERS',
        TG_OP,
        'application/json',
        v_json_data,
        -- encode(..., 'base64') wraps lines every 76 chars: strip the newlines
        replace(encode(convert_to(v_json_data::text, 'UTF8'), 'base64'), E'\n', '')
    );

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_orders_change_tracking
AFTER INSERT OR UPDATE OR DELETE ON orders
FOR EACH ROW
EXECUTE FUNCTION trg_orders_change_tracking_fn();
