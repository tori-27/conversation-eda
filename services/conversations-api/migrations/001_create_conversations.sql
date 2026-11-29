CREATE TABLE IF NOT EXISTS conversations (
  id          text PRIMARY KEY,
  customer_id text NOT NULL,
  channel     text NOT NULL,
  status      text NOT NULL CHECK (status IN ('OPEN', 'WAITING', 'SOLVED', 'CLOSED')),
  agent_id    text,
  queue       text,
  updated_at  timestamptz NOT NULL DEFAULT now()
);
