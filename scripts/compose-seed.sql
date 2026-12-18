-- Executed on each clean Compose shard after schema.sql.
-- Read the common JSON registry: { "id": "email" }.
INSERT INTO mail_user (id, email) OVERRIDING SYSTEM VALUE
SELECT key::bigint, value
FROM jsonb_each_text(pg_read_file('/docker-entrypoint-initdb.d/users.json')::jsonb)
ON CONFLICT (id) DO NOTHING;
SELECT setval(pg_get_serial_sequence('mail_user', 'id'),
              GREATEST(COALESCE((SELECT MAX(id) FROM mail_user), 1), 1));
