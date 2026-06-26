CREATE TABLE [dbo].[ETL_AuditLog] (

	[ID_Run] bigint NOT NULL, 
	[ETL_RunTime] datetime2(3) NULL, 
	[PipelineRun] varchar(255) NULL, 
	[Transformed_Filename] varchar(500) NULL, 
	[Source] varchar(100) NULL, 
	[LogMessage] varchar(8000) NULL, 
	[Status] varchar(50) NULL, 
	[Start_Time] datetime2(3) NULL, 
	[End_Time] datetime2(3) NULL, 
	[Record_Count] bigint NULL, 
	[Duration] int NULL, 
	[Source_Table] varchar(255) NULL, 
	[Target_Table] varchar(255) NULL, 
	[Deduped_Rows] bigint NULL
);