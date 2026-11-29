CREATE TABLE IF NOT EXISTS worker_jobs (
    job_id VARCHAR(36) PRIMARY KEY,
    status VARCHAR(20) NOT NULL,
    result TEXT,
    error TEXT
);
