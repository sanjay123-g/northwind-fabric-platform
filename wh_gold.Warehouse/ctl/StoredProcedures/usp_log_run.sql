CREATE   PROCEDURE ctl.usp_log_run
    @run_id        VARCHAR(100),
    @source_name   VARCHAR(100),
    @started_at    DATETIME2(6),
    @finished_at   DATETIME2(6),
    @rows_read     BIGINT,
    @rows_written  BIGINT,
    @status        VARCHAR(20),
    @error_message VARCHAR(4000)
AS
BEGIN
    INSERT INTO ctl.run_log
        (run_id, source_name, started_at, finished_at, rows_read, rows_written, status, error_message)
    VALUES
        (@run_id, @source_name, @started_at, @finished_at, @rows_read, @rows_written, @status, @error_message);
END;

GO