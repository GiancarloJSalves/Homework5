/* @bruin

# Docs:
# - Materialization: https://getbruin.com/docs/bruin/assets/materialization
# - Quality checks (built-ins): https://getbruin.com/docs/bruin/quality/available_checks
# - Custom checks: https://getbruin.com/docs/bruin/quality/custom

name: staging.trips

type: duckdb.sql

depends:
  - ingestion.trips
  - ingestion.payment_lookup


materialization:
 
  type: table
 
  strategy: time_interval
  
  incremental_key: pickup_date

  time_granularity: date


columns:
  - name: id_pk1
    type: string
    description: Unique identifier for each trip in staging
    primary_key: true
    nullable: false
    checks:
      - name: not_null
  - name: s_metric
    type: float
    description: Scaled metric for trip data in staging
    checks:
      - name: non_negative

custom_checks:
  - name: no_duplicates
    description: Ensure no duplicate trip IDs in staging
    query: |
      SELECT COUNT(*) AS value
      FROM (
        SELECT id_pk1
        FROM {{ this }}
        GROUP BY id_pk1
        HAVING COUNT(*) > 1
      ) dupes
    value: 0

@bruin */

SELECT *
FROM ingestion.trips
WHERE pickup_datetime >= '{{ start_datetime }}'
  AND pickup_datetime < '{{ end_datetime }}'
