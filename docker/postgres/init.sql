-- Source system for log-based CDC. Debezium reads the WAL (wal_level=logical),
-- so inserts, updates AND hard deletes all reach Kafka.

CREATE TABLE public.accounts (
    account_id        TEXT PRIMARY KEY,
    customer_name     TEXT        NOT NULL,
    province          TEXT        NOT NULL,
    risk_tier         TEXT        NOT NULL DEFAULT 'LOW',
    credit_limit_zar  NUMERIC(12, 2) NOT NULL,
    status            TEXT        NOT NULL DEFAULT 'ACTIVE',
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Full before-image on UPDATE/DELETE, so a delete event carries the whole row.
ALTER TABLE public.accounts REPLICA IDENTITY FULL;

INSERT INTO public.accounts (account_id, customer_name, province, risk_tier, credit_limit_zar) VALUES
    ('ACC100001', 'Thandi Nkosi',     'Gauteng',       'LOW',    25000.00),
    ('ACC100002', 'Pieter van Wyk',   'Western Cape',  'MEDIUM', 15000.00),
    ('ACC100003', 'Ayesha Patel',     'KwaZulu-Natal', 'LOW',    40000.00),
    ('ACC100004', 'Sipho Dlamini',    'Eastern Cape',  'HIGH',    5000.00),
    ('ACC100005', 'Lerato Mokoena',   'Limpopo',       'LOW',    30000.00);
