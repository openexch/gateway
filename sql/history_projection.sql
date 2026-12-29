-- History projection.
--
-- Written by oe-projector, the one process in this repository that writes a database. It follows the core's order
-- journal and writes the base tables below; oe-gateway reads the history through the read relations of this file,
-- which keep the exact names, columns and types of sql/history_read_contract_v1.sql (each relation may be a table or a
-- view; here they are views). The last part of the file is the retention delete.
--
-- oe-projector applies this file to an empty database at boot, in one transaction, under a transaction-scoped advisory
-- lock (N copies may start at once), and records it in oe_projection_schema with its sha256; a database that records
-- anything else (another sha256, another version, more than one row) refuses the start. The projector's role owns
-- every relation. The read relations are granted SELECT to the role oe_history_reader and nothing else is granted to
-- it; the gateway's login role is made a member of it (GRANT oe_history_reader TO <gateway role>). This file creates
-- oe_history_reader when it does not exist, which needs CREATEROLE; a projector role without it needs the role created
-- beforehand (CREATE ROLE oe_history_reader NOLOGIN).
--
-- Rules:
--   - a projected row is a function of the journal bytes only: no wall clock, host, source name or arrival order
--     reaches oe_order_events, oe_orders or oe_fills. Wall-clock columns live only in the three projector state
--     tables (oe_projection_state, oe_projection_source_memo, oe_projection_replay);
--   - no key, unique index or ordering uses a matching-engine field: ME sequences and positions are attributes,
--     always stored with me_epoch beside them; the only orderings are journal_seq and the read contract's keys;
--   - core_log_position is not unique (the FILL records of one trade batch share one);
--   - one writer: the state row holds a lease (writer_token, lease_until, both on the database's clock) and every
--     write transaction of the projector ends with a conditional UPDATE of this row on its own token; zero rows
--     updated aborts the transaction.

CREATE TABLE oe_projection_state (
    singleton             BOOLEAN     NOT NULL PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    epoch                 BIGINT      CHECK (epoch <> 0),           -- the core's genesisId; NULL: none learned yet
    applied_seq           BIGINT      NOT NULL DEFAULT 0 CHECK (applied_seq >= 0), -- the cursor: every journalSeq
                                                                    -- up to it is applied, in this transaction order
    applied_log_position  BIGINT      NOT NULL DEFAULT 0,
    applied_order_id      BIGINT      NOT NULL DEFAULT 0 CHECK (applied_order_id >= 0),
    head_seq              BIGINT,                                   -- the core's head at the last answered probe
    beat_at               TIMESTAMPTZ,                              -- NULL: this projection has not beaten yet
    writer_token          TEXT,                                     -- the lease holder's token; NULL: released
    lease_until           TIMESTAMPTZ,                              -- NULL: free
    halt_reason           TEXT,
    halt_detail           TEXT,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (applied_seq = 0 OR epoch IS NOT NULL)                    -- nothing is applied before the genesis is known
);
INSERT INTO oe_projection_state (singleton) VALUES (TRUE);

-- The start of a history that does not begin with record 1: written once by oe-projector --begin-at, on an empty history,
-- when no source holds the first records any more. No row: the history is complete from the first order. Nothing updates
-- it; the truncate of a rebuild removes it with every row (the trigger below).
CREATE TABLE oe_projection_start (
    singleton             BOOLEAN     NOT NULL PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    epoch                 BIGINT      NOT NULL CHECK (epoch <> 0),
    first_seq             BIGINT      NOT NULL CHECK (first_seq > 1), -- the first record of the history
    first_at_us           BIGINT      NOT NULL CHECK (first_at_us > 0), -- that record's own time
    reason                TEXT        NOT NULL CHECK (reason <> ''),
    set_at                TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- One resume memo per source (an archive control endpoint as configured): where the last committed record of that
-- source ended. A hint, never authority, never used on another source.
CREATE TABLE oe_projection_source_memo (
    source                TEXT        NOT NULL PRIMARY KEY,
    archive_id            BIGINT      NOT NULL,
    recording_id          BIGINT      NOT NULL,
    start_timestamp       BIGINT      NOT NULL,
    initial_term_id       INTEGER     NOT NULL,
    session_id            INTEGER     NOT NULL,
    term_buffer_length    INTEGER     NOT NULL,
    mtu_length            INTEGER     NOT NULL,
    stream_id             INTEGER     NOT NULL,
    end_position          BIGINT      NOT NULL,
    seq                   BIGINT      NOT NULL CHECK (seq > 0),
    epoch                 BIGINT      NOT NULL CHECK (epoch <> 0),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- One row per replay this projection started and has not stopped: recorded before any record of it is applied, so a
-- successor (a restart, or a standby taking over) can stop it by its session id.
CREATE TABLE oe_projection_replay (
    source                TEXT        NOT NULL,
    archive_id            BIGINT      NOT NULL,
    replay_session_id     BIGINT      NOT NULL,
    started_at            TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source, replay_session_id)
);

-- Every journal record, append only, with its 240 message bytes (order journal schema 5 version 2; the duplicate check compares them).
CREATE TABLE oe_order_events (
    journal_seq           BIGINT      NOT NULL PRIMARY KEY CHECK (journal_seq > 0),
    order_id              BIGINT      NOT NULL CHECK (order_id > 0),
    user_id               BIGINT      NOT NULL,
    event                 TEXT        NOT NULL,
    status                TEXT        NOT NULL,
    core_log_position     BIGINT      NOT NULL,
    liquidity             TEXT        NOT NULL,
    me_epoch              BIGINT      NOT NULL,
    me_journal_seq        BIGINT      NOT NULL,
    me_log_position       BIGINT      NOT NULL,
    me_timestamp_us       BIGINT      NOT NULL,
    trade_id              BIGINT      NOT NULL,
    last_price            BIGINT      NOT NULL,
    last_qty              BIGINT      NOT NULL,
    hold_remaining        BIGINT      NOT NULL,
    at_us                 BIGINT      NOT NULL,
    payload               BYTEA       NOT NULL CHECK (octet_length(payload) = 240)
);
CREATE INDEX oe_order_events_order_key ON oe_order_events (order_id, journal_seq);

-- Every order from its creation, updated in place from each record's full state (the read contract's 21 columns).
CREATE TABLE oe_orders (
    order_id              BIGINT      NOT NULL PRIMARY KEY CHECK (order_id > 0),
    user_id               BIGINT      NOT NULL,
    client_order_id       UUID,
    market_id             INTEGER     NOT NULL,
    side                  TEXT        NOT NULL CHECK (side IN ('BUY', 'SELL')),
    type                  TEXT        NOT NULL CHECK (type IN ('LIMIT', 'MARKET', 'LIMIT_MAKER', 'STOP_LOSS', 'STOP_LIMIT',
                                                               'TRAILING_STOP', 'ICEBERG')),
    time_in_force         TEXT        NOT NULL CHECK (time_in_force IN ('GTC', 'IOC', 'FOK', 'GTD')),
    price                 BIGINT,
    stop_price            BIGINT,
    quantity              BIGINT      NOT NULL,
    filled_quantity       BIGINT      NOT NULL,
    remaining_quantity    BIGINT      NOT NULL,
    status                TEXT        NOT NULL CHECK (status IN ('NEW', 'PARTIALLY_FILLED', 'FILLED', 'CANCELLED',
                                                                 'REJECTED', 'EXPIRED', 'PENDING_NEW', 'PENDING_TRIGGER',
                                                                 'PENDING_CANCEL', 'PENDING_REPLACE')),
    reason                TEXT,
    me_reason             SMALLINT    CHECK (me_reason BETWEEN 0 AND 254),
    me_order_id           BIGINT,
    hold_asset_id         INTEGER     NOT NULL,
    hold_amount           BIGINT      NOT NULL,
    hold_remaining        BIGINT      NOT NULL,                     -- every record carries it: never NULL here
    created_at_us         BIGINT      NOT NULL,
    updated_at_us         BIGINT      NOT NULL,
    last_event_seq        BIGINT      NOT NULL REFERENCES oe_order_events (journal_seq),
    last_log_position     BIGINT      NOT NULL
);
CREATE INDEX oe_orders_user_key ON oe_orders (user_id, updated_at_us DESC, order_id DESC);
CREATE INDEX oe_orders_user_market_key ON oe_orders (user_id, market_id, updated_at_us DESC, order_id DESC);
CREATE INDEX oe_orders_user_status_key ON oe_orders (user_id, status, updated_at_us DESC, order_id DESC);

-- One row per order side of a trade (a FILL record with tradeId > 0 and lastQty > 0).
CREATE TABLE oe_fills (
    trade_id              BIGINT      NOT NULL CHECK (trade_id > 0),
    order_id              BIGINT      NOT NULL CHECK (order_id > 0) REFERENCES oe_orders (order_id),
    user_id               BIGINT      NOT NULL,
    market_id             INTEGER     NOT NULL,
    side                  TEXT        NOT NULL CHECK (side IN ('BUY', 'SELL')),
    price                 BIGINT      NOT NULL,
    quantity              BIGINT      NOT NULL,
    maker                 BOOLEAN     NOT NULL,
    executed_at_us        BIGINT      NOT NULL,
    event_seq             BIGINT      NOT NULL REFERENCES oe_order_events (journal_seq),
    core_log_position     BIGINT      NOT NULL,
    me_epoch              BIGINT      NOT NULL,
    me_journal_seq        BIGINT      NOT NULL,
    me_log_position       BIGINT      NOT NULL,
    me_timestamp_us       BIGINT      NOT NULL,
    PRIMARY KEY (trade_id, order_id)
);
CREATE INDEX oe_fills_user_key ON oe_fills (user_id, executed_at_us DESC, trade_id DESC, order_id DESC);
CREATE INDEX oe_fills_user_market_key ON oe_fills (user_id, market_id, executed_at_us DESC, trade_id DESC, order_id DESC);
-- (one order's fills are read through oe_fills_order_key below: an order has one owner)

-- The read relations of sql/history_read_contract_v1.sql, as views.

CREATE VIEW gateway_order_history_v1 AS
    SELECT order_id, user_id, client_order_id, market_id, side, type, time_in_force, price, stop_price, quantity,
           filled_quantity, remaining_quantity, status, reason, me_reason, me_order_id, hold_asset_id, hold_amount,
           hold_remaining, created_at_us, updated_at_us
      FROM oe_orders;

CREATE VIEW gateway_fills_v1 AS
    SELECT trade_id, order_id, user_id, market_id, side, price, quantity, maker, executed_at_us
      FROM oe_fills;

-- One row per journal record of an order, ordered by event_seq and by nothing else (core_log_position is not unique).
-- oe_order_events_order_key (order_id, journal_seq) serves the gateway's trail read. me_log_position is the matching
-- engine's egress sequence of the causing record (the journal's field name), me_timestamp_us that record's ME time.
CREATE VIEW gateway_order_trail_v1 AS
    SELECT order_id, user_id, journal_seq AS event_seq, event, status, core_log_position, me_epoch, me_log_position,
           me_journal_seq, liquidity, trade_id, last_price, last_qty, hold_remaining, at_us, me_timestamp_us
      FROM oe_order_events;

-- No row until this projection's first beat: the gateway answers 503 HISTORY_UNAVAILABLE while there is none (also
-- for the whole of a rebuild, which clears beat_at in the same transaction as the truncate).
CREATE VIEW gateway_history_heartbeat_v1 AS
    SELECT s.singleton, s.beat_at, s.applied_order_id, s.applied_seq AS applied_event_seq, s.epoch,
           b.first_seq AS first_event_seq, b.first_at_us
      FROM oe_projection_state s LEFT JOIN oe_projection_start b ON true
     WHERE s.beat_at IS NOT NULL;

-- The reader role: SELECT on the four read relations, nothing else. Roles belong to the server, not the database, so
-- two projections on one server share it; a concurrent create by the other one is not an error.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'oe_history_reader') THEN
        BEGIN
            CREATE ROLE oe_history_reader NOLOGIN;
        EXCEPTION WHEN duplicate_object OR unique_violation THEN
            NULL;
        END;
    END IF;
END
$$;
GRANT SELECT ON gateway_order_history_v1, gateway_fills_v1, gateway_history_heartbeat_v1, gateway_order_trail_v1
    TO oe_history_reader;

-- Retention: what an age-based delete of old orders needs, and nothing the projector writes:
--   - the indexes the delete and its foreign key checks read (without them every deleted row would scan a table);
--   - oe_projection_pruned: the greatest journal_seq a delete has removed and the greatest cutoff it was called with
--     (the compare rule below);
--   - gateway_history_prune_v2: the delete, called by the operator's retention job, never by the projector;
--   - the role oe_history_pruner: EXECUTE on the delete and nothing else (no right on any table). The function runs
--     as its owner (SECURITY DEFINER) with a fixed search_path (pg_catalog, then the schema this file was applied in,
--     pg_temp last), so the only thing the role can do is what the function does. Make the retention job's login role
--     a member (GRANT oe_history_pruner TO <role>). Like oe_history_reader, this file creates the role when the
--     projector's role has CREATEROLE; otherwise create it first (CREATE ROLE oe_history_pruner NOLOGIN), or the schema
--     fails and the projector refuses to start, naming the role.
--
-- What one call deletes: gateway_history_prune_v2(before_us, max_orders) takes at most max_orders orders whose status
-- is terminal (FILLED, CANCELLED, REJECTED, EXPIRED) and whose updated_at_us is below before_us, oldest first, and
-- deletes each one with every fill row and every event row of it, in one statement: an order is deleted whole or not
-- at all. A non-terminal order, and every row of it, is never touched, however old. It returns the rows deleted
-- (orders_deleted, fills_deleted, events_deleted); zero orders means nothing older is left. The core removes an order
-- once it is terminal and journals nothing more for it, so a deleted order gets no later record.
--   Every row a journal record produces belongs to the order the record names (its event row, that order's row, at
-- most one fill row of that order), so the rows of one order reference no row of another and deleting whole orders
-- keeps every foreign key. The foreign keys are checked at the end of the statement: a row of another order that
-- referenced a deleted row would fail the statement and nothing would be deleted.
--   An order the projector is updating at that moment is locked by its transaction: the delete waits for it and then
-- tests the order again (a newer record changed its updated_at_us or its status, so it is kept).
--
-- The projector after a delete: it writes only the record after its cursor (oe_projection_state.applied_seq), which a
-- delete never moves, so it never writes a deleted order again, across restarts and replays. A record at or below the
-- cursor that a source delivers again (a read from the start of a source's journal) is compared with the stored bytes
-- of its journal_seq. When no row is stored, the record is a pruned skip (nothing written) only when all three hold:
--   - its journal_seq is at or below oe_projection_pruned.up_to_seq;
--   - its own time (at_us, the core's updatedAtUs of the record) is below oe_projection_pruned.max_before_us. The core
--     stamps every record with its log time, which never decreases along the journal, so every record of an order is
--     at or below the order's updated_at_us (the time of its last record), and a deleted order's updated_at_us is below
--     the cutoff it was deleted with;
--   - the order it names has no row.
-- A record below the start of the history (oe_projection_start.first_seq) is a skip too: it was never applied.
-- Any other missing row is a payload conflict, as before (a lost recent order among old deleted ones included). A
-- trigger keeps up_to_seq: it runs as the owner after every statement that deletes event rows, whoever runs it, and
-- resets the row when oe_order_events is truncated (a rebuild); it writes the row by upsert, so a deleted row comes
-- back (with max_before_us 0: every later missing row is a conflict until the next delete records its cutoff).
--
-- oe_projection_pruned is projector state, like oe_projection_state: its wall-clock column reaches no projected row.

CREATE TABLE oe_projection_pruned (
    singleton             BOOLEAN     NOT NULL PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    up_to_seq             BIGINT      NOT NULL DEFAULT 0 CHECK (up_to_seq >= 0), -- the greatest journal_seq deleted
    max_before_us         BIGINT      NOT NULL DEFAULT 0,                        -- the greatest cutoff of a delete
    updated_at            TIMESTAMPTZ                                            -- NULL: nothing deleted yet
);
INSERT INTO oe_projection_pruned (singleton) VALUES (TRUE);

CREATE FUNCTION oe_projection_note_pruned() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        INSERT INTO oe_projection_pruned (singleton, up_to_seq, max_before_us, updated_at) VALUES (TRUE, 0, 0, NULL)
            ON CONFLICT (singleton) DO UPDATE SET up_to_seq = 0, max_before_us = 0, updated_at = NULL;
        DELETE FROM oe_projection_start; -- the mark goes with the rows it speaks for
    ELSE
        INSERT INTO oe_projection_pruned (singleton, up_to_seq, updated_at)
            VALUES (TRUE, (SELECT coalesce(max(journal_seq), 0) FROM gone), clock_timestamp())
            ON CONFLICT (singleton) DO UPDATE SET up_to_seq = GREATEST(oe_projection_pruned.up_to_seq, EXCLUDED.up_to_seq),
                updated_at = EXCLUDED.updated_at;
    END IF;
    RETURN NULL;
END
$$;
REVOKE ALL ON FUNCTION oe_projection_note_pruned() FROM PUBLIC;
CREATE TRIGGER oe_order_events_pruned AFTER DELETE ON oe_order_events REFERENCING OLD TABLE AS gone
    FOR EACH STATEMENT EXECUTE FUNCTION oe_projection_note_pruned();
CREATE TRIGGER oe_order_events_truncated AFTER TRUNCATE ON oe_order_events
    FOR EACH STATEMENT EXECUTE FUNCTION oe_projection_note_pruned();

-- The delete's candidates, oldest first (a partial index: open orders are not in it).
CREATE INDEX oe_orders_terminal_age_key ON oe_orders (updated_at_us, order_id)
    WHERE status IN ('FILLED', 'CANCELLED', 'REJECTED', 'EXPIRED');
-- The foreign key checks of a deleted event row (oe_orders.last_event_seq, oe_fills.event_seq) and of a deleted order
-- (oe_fills.order_id), and the delete of an order's fills.
CREATE INDEX oe_orders_last_event_key ON oe_orders (last_event_seq);
CREATE INDEX oe_fills_order_key ON oe_fills (order_id);
CREATE INDEX oe_fills_event_key ON oe_fills (event_seq);

-- The delete (see above). STRICT: a NULL argument deletes nothing. The cutoff is recorded in the same transaction as
-- the rows it deleted.
CREATE FUNCTION gateway_history_prune_v2(before_us BIGINT, max_orders INTEGER,
    OUT orders_deleted BIGINT, OUT fills_deleted BIGINT, OUT events_deleted BIGINT)
    LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    WITH doomed AS (
        DELETE FROM oe_orders
         WHERE order_id IN (SELECT order_id FROM oe_orders
                             WHERE status IN ('FILLED', 'CANCELLED', 'REJECTED', 'EXPIRED') AND updated_at_us < before_us
                             ORDER BY updated_at_us, order_id
                             LIMIT greatest(max_orders, 0))
           AND status IN ('FILLED', 'CANCELLED', 'REJECTED', 'EXPIRED') AND updated_at_us < before_us
        RETURNING order_id
    ), fills AS (
        DELETE FROM oe_fills WHERE order_id IN (SELECT order_id FROM doomed) RETURNING 1
    ), events AS (
        DELETE FROM oe_order_events WHERE order_id IN (SELECT order_id FROM doomed) RETURNING 1
    )
    SELECT (SELECT count(*) FROM doomed), (SELECT count(*) FROM fills), (SELECT count(*) FROM events)
      INTO orders_deleted, fills_deleted, events_deleted;
    IF orders_deleted > 0 THEN
        INSERT INTO oe_projection_pruned (singleton, max_before_us) VALUES (TRUE, before_us)
            ON CONFLICT (singleton) DO UPDATE
            SET max_before_us = GREATEST(oe_projection_pruned.max_before_us, EXCLUDED.max_before_us);
    END IF;
END
$$;

-- The definer functions resolve names in pg_catalog, then the schema this file is applied in (the projection's own,
-- never a name a caller supplies), pg_temp last.
DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION oe_projection_note_pruned() SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
    EXECUTE format('ALTER FUNCTION gateway_history_prune_v2(BIGINT, INTEGER) SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
END
$$;

-- The pruner role: EXECUTE on the delete, nothing else. Roles belong to the server, so a concurrent create by another
-- database's schema is not an error.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'oe_history_pruner') THEN
        BEGIN
            CREATE ROLE oe_history_pruner NOLOGIN;
        EXCEPTION WHEN duplicate_object OR unique_violation THEN
            NULL;
        END;
    END IF;
END
$$;
REVOKE ALL ON FUNCTION gateway_history_prune_v2(BIGINT, INTEGER) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION gateway_history_prune_v2(BIGINT, INTEGER) TO oe_history_pruner;
