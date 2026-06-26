CREATE TABLE [etl].[graphql_source] (

	[ingestion_id] int NOT NULL, 
	[source_type] int NOT NULL, 
	[source_name] varchar(128) NOT NULL, 
	[http_method] varchar(32) NOT NULL, 
	[base_url] varchar(256) NOT NULL, 
	[api_version] varchar(64) NULL, 
	[relative_path] varchar(256) NULL, 
	[parameters] varchar(256) NULL, 
	[header] varchar(max) NULL, 
	[body] varchar(max) NULL, 
	[page_size] int NULL, 
	[graphql_operation_type] varchar(16) NULL, 
	[incremental_column] varchar(128) NULL, 
	[keyvault_name] varchar(64) NULL, 
	[keyvault_secret_name] varchar(128) NULL
);