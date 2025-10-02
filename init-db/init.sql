-- Create tables
CREATE TABLE servers (
    server_id SERIAL PRIMARY KEY,
    hostname VARCHAR(255) UNIQUE NOT NULL,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE check_templates (
    template_id SERIAL PRIMARY KEY,
    check_name VARCHAR(100) UNIQUE NOT NULL,
    command TEXT NOT NULL,
    description TEXT
);

CREATE TABLE configured_checks (
    config_id SERIAL PRIMARY KEY,
    server_id INT REFERENCES servers(server_id),
    template_id INT REFERENCES check_templates(template_id),
    run_interval_seconds INT NOT NULL DEFAULT 60,
    threshold_value FLOAT,
    threshold_operator VARCHAR(2) CHECK (threshold_operator IN ('>', '<', '>=', '<=', '==')),
    alert_severity VARCHAR(20) DEFAULT 'WARNING',
    is_enabled BOOLEAN DEFAULT TRUE,
    UNIQUE(server_id, template_id)
);

-- Insert sample data for the POC
-- Register a server that matches the AGENT_HOSTNAME in docker-compose.yml
INSERT INTO servers (hostname) VALUES ('server-alpha-01');

-- Define some check templates
-- Note: These commands are designed for a standard Linux environment (like the python:slim-buster image)
-- The 'awk' command extracts the CPU idle percentage, and we subtract from 100 to get usage.
INSERT INTO check_templates (check_name, command, description) VALUES
('cpu_usage', 'top -bn1 | grep "Cpu(s)" | sed "s/.*, *\([0-9.]*\)%* id.*/\1/" | awk ''{print 100 - $1}''', 'Calculates current CPU usage percentage.'),
('memory_usage', 'free -m | awk ''NR==2{printf "%.2f", $3*100/$2 }''', 'Calculates current memory usage percentage.');

-- Configure the checks for our server
-- Get the IDs for the server and templates
DO $$
DECLARE
    server_id_val INT;
    cpu_template_id_val INT;
    mem_template_id_val INT;
BEGIN
    SELECT server_id INTO server_id_val FROM servers WHERE hostname = 'server-alpha-01';
    SELECT template_id INTO cpu_template_id_val FROM check_templates WHERE check_name = 'cpu_usage';
    SELECT template_id INTO mem_template_id_val FROM check_templates WHERE check_name = 'memory_usage';

    -- Schedule a CPU check every 10 seconds with a threshold of 10% (low for easy testing)
    INSERT INTO configured_checks (server_id, template_id, run_interval_seconds, threshold_value, threshold_operator, alert_severity)
    VALUES (server_id_val, cpu_template_id_val, 10, 10.0, '>', 'CRITICAL');

    -- Schedule a Memory check every 10 seconds with a threshold of 75%
    INSERT INTO configured_checks (server_id, template_id, run_interval_seconds, threshold_value, threshold_operator, alert_severity)
    VALUES (server_id_val, mem_template_id_val, 10, 75.0, '>', 'WARNING');
END $$;
