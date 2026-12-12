-- Seed the ingestion control table with the nine Northwind sources; run once per environment after deployment (deployment copies table definitions, not rows)
INSERT INTO ctl.source_config (source_name, source_system, landing_path, file_format, load_type, watermark_column, watermark_type, target_table, is_active, ingest_method) VALUES
('campaigns',     'marketing', 'Files/landing/marketing/campaigns',          'csv',     'full',        NULL,            NULL,   'brz_campaigns',     1, 'copy_csv_flat'),
('web_sessions',  'marketing', 'Files/landing/marketing/web_sessions',       'csv',     'incremental', 'session_date',  'date', 'brz_web_sessions',  1, 'notebook'),
('accounts',      'crm',       'Files/landing/crm/accounts',                 'csv',     'snapshot',    'snapshot_date', 'date', 'brz_accounts',      1, 'copy_csv'),
('contacts',      'crm',       'Files/landing/crm/contacts',                 'csv',     'snapshot',    'snapshot_date', 'date', 'brz_contacts',      1, 'copy_csv'),
('opportunities', 'crm',       'Files/landing/crm/opportunities',            'csv',     'snapshot',    'snapshot_date', 'date', 'brz_opportunities', 1, 'copy_csv'),
('usage_events',  'telemetry', 'Files/landing/telemetry/usage_events_history','parquet', 'incremental', 'ingest_date',   'date', 'brz_usage_events',  1, 'copy_parquet'),
('invoices',      'billing',   'Files/landing/billing/invoices',             'json',    'incremental', 'extract_date',  'date', 'brz_invoices',      1, 'notebook'),
('subscriptions', 'billing',   'Files/landing/billing/subscriptions',        'json',    'full',        'extract_date',  'date', 'brz_subscriptions', 1, 'copy_json'),
('ad_spend',      'marketing', 'Files/landing/marketing/ad_spend',           'csv',     'incremental', 'spend_date',    'date', 'brz_ad_spend',      1, 'copy_csv_incr');

-- Seed the watermark table with a starting value per source, so the first run in a new environment loads all history
INSERT INTO ctl.watermark (source_name, watermark_value, last_run_id, status, updated_at) VALUES
('usage_events',  '1900-01-01', NULL, 'INIT', SYSUTCDATETIME()),
('ad_spend',      '1900-01-01', NULL, 'INIT', SYSUTCDATETIME()),
('invoices',      '1900-01-01', NULL, 'INIT', SYSUTCDATETIME()),
('web_sessions',  '1900-01-01', NULL, 'INIT', SYSUTCDATETIME()),
('accounts',      '1900-01-01', NULL, 'INIT', SYSUTCDATETIME()),
('contacts',      '1900-01-01', NULL, 'INIT', SYSUTCDATETIME()),
('opportunities', '1900-01-01', NULL, 'INIT', SYSUTCDATETIME()),
('subscriptions', '1900-01-01', NULL, 'INIT', SYSUTCDATETIME());
