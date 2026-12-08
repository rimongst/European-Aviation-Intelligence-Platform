-- Input annual_votes contains only explicit directional annual counts.
CREATE TEMP VIEW mirror AS
WITH sided AS (
  SELECT origin, destination, CAST(time_period AS INTEGER) AS year, unit,
    regexp_replace(tra_meas, '_(ARR|DEP)$', '') AS measure,
    count(*) FILTER (WHERE reporting_side='departure') AS n_dep,
    count(*) FILTER (WHERE reporting_side='arrival') AS n_arr,
    max(value::BIGINT) FILTER (WHERE reporting_side='departure') AS dep_candidate,
    max(value::BIGINT) FILTER (WHERE reporting_side='arrival') AS arr_candidate,
    count(*) FILTER (WHERE coalesce(observation_flag,'') <> '') AS flagged_rows
  FROM annual_votes GROUP BY ALL
), classified AS (
  SELECT *, CASE WHEN n_dep > 1 OR n_arr > 1 THEN 'unresolved'
    WHEN n_dep=0 THEN 'arrival_only'
    WHEN n_arr=0 THEN 'departure_only'
    WHEN dep_candidate=arr_candidate THEN 'agreement'
    ELSE 'discrepancy' END AS status
  FROM sided
)
SELECT origin, destination, year, unit, measure, n_dep, n_arr, flagged_rows, status,
  CASE WHEN n_dep=1 THEN dep_candidate END AS departure_value,
  CASE WHEN n_arr=1 THEN arr_candidate END AS arrival_value,
  CASE WHEN status <> 'unresolved' THEN coalesce(dep_candidate,arr_candidate) END AS candidate_value,
  CASE WHEN status <> 'unresolved' THEN
    CASE WHEN n_dep=1 THEN 'departure_precedence' ELSE 'arrival_fallback' END END AS selection_reason,
  CASE WHEN status IN ('agreement','discrepancy') THEN abs(dep_candidate-arr_candidate) END AS abs_gap,
  CASE WHEN status IN ('agreement','discrepancy') AND greatest(dep_candidate,arr_candidate)>0
    THEN abs(dep_candidate-arr_candidate)::DOUBLE/greatest(dep_candidate,arr_candidate) END AS symmetric_relative_gap
FROM classified;
