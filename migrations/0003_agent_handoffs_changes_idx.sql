ALTER TABLE agent_handoffs
    ADD COLUMN change_xid xid8 NOT NULL DEFAULT pg_current_xact_id();

CREATE FUNCTION agent_handoffs_stamp_xid() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.updated_at := GREATEST(NEW.updated_at, clock_timestamp());
    END IF;
    NEW.change_xid := pg_current_xact_id();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_agent_handoffs_stamp_xid
    BEFORE INSERT OR UPDATE ON agent_handoffs
    FOR EACH ROW EXECUTE FUNCTION agent_handoffs_stamp_xid();

CREATE INDEX idx_agent_handoffs_change_xid_id
    ON agent_handoffs (change_xid ASC, id ASC);
