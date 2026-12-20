-- Bronze validation: total rows vs rows loaded today, per table
-- Parameters :catalog and :schema come from the job (sql_task.parameters)
SELECT 'patients'      AS entity, count(*) AS total_rows, count_if(ingested_at >= current_date()) AS loaded_today FROM IDENTIFIER(:catalog || '.' || :schema || '.patients_csv')
UNION ALL
SELECT 'encounters',    count(*), count_if(ingested_at >= current_date()) FROM IDENTIFIER(:catalog || '.' || :schema || '.encounters_csv')
UNION ALL
SELECT 'conditions',    count(*), count_if(ingested_at >= current_date()) FROM IDENTIFIER(:catalog || '.' || :schema || '.conditions_csv')
UNION ALL
SELECT 'observations',  count(*), count_if(ingested_at >= current_date()) FROM IDENTIFIER(:catalog || '.' || :schema || '.observations_csv')
UNION ALL
SELECT 'medications',   count(*), count_if(ingested_at >= current_date()) FROM IDENTIFIER(:catalog || '.' || :schema || '.medications_csv')
UNION ALL
SELECT 'claims',        count(*), count_if(ingested_at >= current_date()) FROM IDENTIFIER(:catalog || '.' || :schema || '.claims_csv')
UNION ALL
SELECT 'payers',        count(*), count_if(ingested_at >= current_date()) FROM IDENTIFIER(:catalog || '.' || :schema || '.payers_csv')
UNION ALL
SELECT 'providers',     count(*), count_if(ingested_at >= current_date()) FROM IDENTIFIER(:catalog || '.' || :schema || '.providers_csv')
ORDER BY entity;