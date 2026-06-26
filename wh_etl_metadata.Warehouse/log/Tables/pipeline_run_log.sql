CREATE TABLE [log].[pipeline_run_log] (

	[run_id] int NULL, 
	[source_id] int NULL, 
	[pipeline_name] varchar(256) NULL, 
	[run_start] datetime2(0) NULL, 
	[run_end] datetime2(0) NULL, 
	[status] varchar(64) NULL, 
	[rows_read] int NULL, 
	[rows_written] int NULL, 
	[error_message] varchar(max) NULL
);