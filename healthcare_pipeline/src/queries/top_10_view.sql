USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA gold;

CREATE OR REPLACE VIEW v_top10_patients_by_cost
COMMENT 'Top 10 patients by total encounter cost (computed at query time)'
AS
SELECT p.patient_id, p.first, p.last, round(sum(f.total_claim_cost), 2) AS total_cost
FROM fact_encounter f
JOIN dim_patient p USING (patient_sk)
GROUP BY ALL
ORDER BY total_cost DESC
LIMIT 10;