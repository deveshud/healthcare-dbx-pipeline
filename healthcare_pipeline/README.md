# healthcare_pipeline

Databricks Asset Bundle for the healthcare pipeline.

```
databricks.yml   bundle definition and targets (dev / tst / prd)
resources/       job and pipeline definitions (*.yml)
src/notebooks/   notebooks the jobs run
```

## Deploy

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run      <job_key> -t dev
```
