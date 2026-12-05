-- DataUse now holds the work areas of the resources (the 'type' of the creation request):
--   ASYNC_MESSAGE -> MESSAGING, DB_TABLE -> BBDD, REST_OBJ -> CONTRACT_HTTP,
--   plus FUNCTIONAL_CONTEXT, TECHNICAL_CONTEXT, TEMPLATE_CODE and TEMPLATE_VISUAL.
-- database/init.sql already creates the new type for NEW databases; run this only against databases created
-- before that change (e.g. an existing ./data_store volume). Idempotent. Needs PostgreSQL 12+ (ADD VALUE in a
-- transaction). Stop the service first, so no event is published while it runs:
--   psql -h localhost -U admin -d resourcesdb -f database/migrations/004_data_use_work_areas.sql
BEGIN;

DO $$
DECLARE
    renames CONSTANT text[][] := ARRAY[['ASYNC_MESSAGE', 'MESSAGING'], ['DB_TABLE', 'BBDD'], ['REST_OBJ', 'CONTRACT_HTTP']];
    pair text[];
BEGIN
    FOREACH pair SLICE 1 IN ARRAY renames LOOP
        IF EXISTS (SELECT 1 FROM pg_enum e JOIN pg_type t ON t.oid = e.enumtypid
                   WHERE t.typname = 'data_use' AND e.enumlabel = pair[1]) THEN
            EXECUTE format('ALTER TYPE data_use RENAME VALUE %L TO %L', pair[1], pair[2]);
        END IF;
    END LOOP;
END $$;

ALTER TYPE data_use ADD VALUE IF NOT EXISTS 'FUNCTIONAL_CONTEXT';
ALTER TYPE data_use ADD VALUE IF NOT EXISTS 'TECHNICAL_CONTEXT';
ALTER TYPE data_use ADD VALUE IF NOT EXISTS 'TEMPLATE_CODE';
ALTER TYPE data_use ADD VALUE IF NOT EXISTS 'TEMPLATE_VISUAL';

-- Events still waiting in the outbox carry the old values in their JSON (ResourceUpdatedEvent): translate them,
-- otherwise the relay would dead-letter them. The family follows the new rule (messaging / contract_http ->
-- communication, bbdd -> datas); the competence of the resource becomes the DataUse value.
UPDATE event_outbox o
SET payload = jsonb_set(jsonb_set(jsonb_set(o.payload,
                  '{data_use}', to_jsonb(m.new_use)),
                  '{family}', to_jsonb(m.family)),
                  '{resource,competence}', to_jsonb(m.new_use))
FROM (VALUES ('ASYNC_MESSAGE', 'messaging', 'communication'),
             ('DB_TABLE', 'bbdd', 'datas'),
             ('REST_OBJ', 'contract_http', 'communication')) AS m(old_use, new_use, family)
WHERE o.published_at IS NULL AND o.failed_at IS NULL AND o.payload->>'data_use' = m.old_use;

COMMIT;
