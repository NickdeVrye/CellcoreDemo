CREATE TABLE [etl].[ingestion_config] (

	[ingestion_id] int NOT NULL, 
	[ingestion_name] int NOT NULL, 
	[ingestion_grp] varchar(256) NOT NULL, 
	[store_or_instance] varchar(256) NULL, 
	[source_type] varchar(64) NOT NULL, 
	[load_type] varchar(64) NULL, 
	[initial_load] bit NOT NULL, 
	[transformation_notebook] varchar(128) NULL, 
	[medallion_layer] varchar(64) NOT NULL, 
	[target_destination_type] varchar(32) NULL, 
	[target_destination] varchar(256) NOT NULL, 
	[is_active] bit NOT NULL
);