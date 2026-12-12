DROP TABLE IF EXISTS erp_applied, erp_bom, erp_offsets, log, outbox, plm_bom CASCADE;
-- PLM side: source of truth for BOM edges, and a transactional outbox written in the same transaction
CREATE TABLE plm_bom (
    parent_id integer NOT NULL, child_id integer NOT NULL,
    qty integer NOT NULL, version integer NOT NULL,
    PRIMARY KEY (parent_id, child_id)
);
CREATE TABLE outbox (
    id bigserial PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    payload jsonb NOT NULL,
    sent boolean NOT NULL DEFAULT false
);
CREATE INDEX outbox_unsent ON outbox (id) WHERE NOT sent;
-- Stand-in for a Kafka topic partition: append-only, offset assigned by the database
CREATE TABLE log (
    "offset" bigserial PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    payload jsonb NOT NULL
);
-- ERP side: consumer position, applied edges, and the set of applied event ids (for dedupe)
CREATE TABLE erp_offsets (consumer text PRIMARY KEY, "offset" bigint NOT NULL);
INSERT INTO erp_offsets VALUES ('erp', 0);
CREATE TABLE erp_bom (
    parent_id integer NOT NULL, child_id integer NOT NULL,
    qty integer NOT NULL, version integer NOT NULL,
    PRIMARY KEY (parent_id, child_id)
);
CREATE TABLE erp_applied (event_id uuid PRIMARY KEY);
