-- Ephemeral scoped tokens. Only HMAC digests are stored; the plaintext is
-- returned once at mint time.
CREATE TABLE IF NOT EXISTS tokens (
    id                UUID PRIMARY KEY,
    subject           TEXT        NOT NULL,
    label             TEXT        NOT NULL DEFAULT '',
    token_hash        TEXT        NOT NULL UNIQUE,
    operations        TEXT[]      NOT NULL,
    backends          TEXT[]      NOT NULL,
    certname_patterns TEXT[]      NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at        TIMESTAMPTZ NOT NULL,
    revoked_at        TIMESTAMPTZ,
    last_used_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS tokens_subject_idx ON tokens (subject);
CREATE INDEX IF NOT EXISTS tokens_expires_at_idx ON tokens (expires_at);
