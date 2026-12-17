-- Example least-privilege roles (run once as a superuser; change passwords).
-- ledger_owner owns the schema and runs migrations; ledger_app is what the
-- API and workers connect as: it can read/write rows but cannot DROP, ALTER
-- or DELETE from the ledger, so a bug or injection cannot erase history.
CREATE ROLE ledger_owner LOGIN PASSWORD 'change-me-owner';
CREATE ROLE ledger_app   LOGIN PASSWORD 'change-me-app';

CREATE SCHEMA IF NOT EXISTS ledger AUTHORIZATION ledger_owner;
GRANT USAGE ON SCHEMA ledger TO ledger_app;

ALTER DEFAULT PRIVILEGES FOR ROLE ledger_owner IN SCHEMA ledger
    GRANT SELECT, INSERT, UPDATE ON TABLES TO ledger_app;
ALTER DEFAULT PRIVILEGES FOR ROLE ledger_owner IN SCHEMA ledger
    GRANT USAGE, SELECT ON SEQUENCES TO ledger_app;
-- Opt-outs must be removable when a contact texts START again.
-- (Run after the schema exists.)
-- GRANT DELETE ON ledger.sms_opt_outs TO ledger_app;

ALTER ROLE ledger_app SET search_path = ledger;
ALTER ROLE ledger_app SET statement_timeout = '30s';
ALTER ROLE ledger_app SET idle_in_transaction_session_timeout = '60s';
