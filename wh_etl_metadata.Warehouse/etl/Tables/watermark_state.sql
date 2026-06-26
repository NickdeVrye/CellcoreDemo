CREATE TABLE [etl].[watermark_state] (

	[source_id] int NULL, 
	[last_watermark_value] datetime2(0) NULL, 
	[last_successful_run_id] int NULL, 
	[update_at] datetime2(0) NULL
);