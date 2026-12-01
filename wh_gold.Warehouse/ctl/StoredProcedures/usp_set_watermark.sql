-- Save a source's watermark after a successful load: records the new value, the run that set it, and the time.
CREATE   PROCEDURE ctl.usp_set_watermark
    @source_name     VARCHAR(100),   -- which source to update, e.g. 'usage_events'
    @watermark_value VARCHAR(50),    -- the new high-water mark, stored as text like the column
    @run_id          VARCHAR(100)    -- the pipeline run that loaded it
AS
BEGIN
    UPDATE ctl.watermark
    SET watermark_value = @watermark_value,   -- move the mark forward
        last_run_id     = @run_id,            -- remember which run did it
        status          = 'OK',               -- no longer INIT
        updated_at      = SYSUTCDATETIME()    -- UTC time of this update
    WHERE source_name = @source_name;         -- only this source's row
END;

GO