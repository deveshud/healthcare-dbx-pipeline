USE CATALOG IDENTIFIER(:catalog);

GRANT USE CATALOG ON CATALOG IDENTIFIER(:catalog) to `data_engineer`;
GRANT USE CATALOG ON CATALOG IDENTIFIER(:catalog) to `data_analyst`;
GRANT USE SCHEMA, SELECT ON SCHEMA silver to `data_engineer`;
GRANT USE SCHEMA, SELECT ON SCHEMA gold to `data_engineer`;
GRANT USE SCHEMA, SELECT ON SCHEMA gold to `data_analyst`;