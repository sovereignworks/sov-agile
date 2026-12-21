-- Metadata-only LISTEN/NOTIFY trigger for real-time Agent Inbox SSE delivery.
-- Runs AFTER trg_agent_handoffs_stamp_xid (BEFORE trigger in 0003) so
-- NEW.change_xid and NEW.updated_at hold their finalized transaction values.
-- Never include topic, body, or reply_text in the NOTIFY payload.
CREATE FUNCTION agent_handoffs_notify() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify(
        'sov_agile_handoffs',
        json_build_object(
            'id', NEW.id,
            'recipient', NEW.recipient,
            'sender_id', NEW.sender_id,
            'change_xid', NEW.change_xid::text,
            'updated_at', NEW.updated_at
        )::text
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_agent_handoffs_notify
    AFTER INSERT OR UPDATE ON agent_handoffs
    FOR EACH ROW EXECUTE FUNCTION agent_handoffs_notify();
