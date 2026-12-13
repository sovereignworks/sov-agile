CREATE INDEX idx_agent_handoffs_updated_id
    ON agent_handoffs (updated_at ASC, id ASC);
