WITH sided AS (
  SELECT source_snapshot_id, origin_token, destination_token, frequency, period, year,
      measure_family, measurement_basis, unit, market,
      count(*) FILTER(WHERE reporting_side='departure' AND numeric_value IS NOT NULL) AS n_dep,
      count(*) FILTER(WHERE reporting_side='arrival' AND numeric_value IS NOT NULL) AS n_arr,
      count(*) FILTER(WHERE confidentiality_status <> 'None') AS restricted,
      count(*) FILTER(WHERE origin_airport_id IS NULL OR destination_airport_id IS NULL) AS unresolved_identity,
      min(numeric_value) FILTER(WHERE reporting_side='departure') AS dep,
      min(numeric_value) FILTER(WHERE reporting_side='arrival') AS arr,
      min(observation_id) FILTER(WHERE reporting_side='departure' AND numeric_value IS NOT NULL) AS dep_id,
      min(observation_id) FILTER(WHERE reporting_side='arrival' AND numeric_value IS NOT NULL) AS arr_id,
      min(quality_status) FILTER(WHERE reporting_side='departure' AND numeric_value IS NOT NULL) AS dep_quality,
      min(quality_status) FILTER(WHERE reporting_side='arrival' AND numeric_value IS NOT NULL) AS arr_quality
  FROM read_parquet($votes, hive_partitioning=true)
  GROUP BY ALL
), safe AS (
  SELECT * EXCLUDE(dep,arr,dep_id,arr_id),
      CASE WHEN n_dep=1 THEN dep_id END AS departure_observation_id,
      CASE WHEN n_arr=1 THEN arr_id END AS arrival_observation_id,
      CASE WHEN n_dep=1 AND restricted=0 THEN dep END AS departure_value,
      CASE WHEN n_arr=1 AND restricted=0 THEN arr END AS arrival_value
  FROM sided
), differences AS (
  SELECT *, abs(departure_value-arrival_value) AS absolute_difference,
      CASE WHEN departure_value=0 AND arrival_value=0 THEN 0.0
           ELSE abs(departure_value-arrival_value) / nullif(greatest(abs(departure_value),abs(arrival_value)),0)
      END AS relative_difference,
      sha256(to_json(list_value(source_snapshot_id, origin_token, destination_token, frequency, period,
                                measure_family, measurement_basis, unit))) AS canonical_observation_key
  FROM safe
), classified AS (
  SELECT *, CASE
      WHEN restricted>0 THEN 'Confidentiality blocked'
      WHEN n_dep>1 OR n_arr>1 THEN 'Unresolved duplicate'
      WHEN n_dep=0 AND n_arr=0 THEN 'No numerical candidate'
      WHEN n_dep=0 THEN 'Arrival only'
      WHEN n_arr=0 THEN 'Departure only'
      WHEN relative_difference=0 THEN 'Exact Match'
      WHEN relative_difference<=0.01 THEN 'Minor Difference'
      WHEN relative_difference<=0.05 THEN 'Moderate Difference'
      WHEN relative_difference<=0.10 THEN 'Material Difference'
      ELSE 'Major Conflict' END AS reconciliation_status,
      CASE WHEN dep_quality=arr_quality THEN coalesce(dep_quality,'no available quality')
           ELSE concat_ws(' / ',coalesce(dep_quality,'missing'),coalesce(arr_quality,'missing'))
      END AS quality_comparison,
      CASE WHEN restricted>0 THEN 'hold_confidentiality'
           WHEN unresolved_identity>0 THEN 'hold_identity'
           WHEN n_dep>1 OR n_arr>1 THEN 'hold_duplicate'
           WHEN coalesce(dep_quality,'unflagged')<>'unflagged' OR coalesce(arr_quality,'unflagged')<>'unflagged'
             THEN 'hold_quality'
           WHEN relative_difference>0.01 THEN 'hold_difference'
           WHEN n_dep=0 AND (n_arr=0 OR NOT $arrival_fallback) THEN 'hold_no_eligible_departure'
           WHEN n_arr=1 AND ($prefer_arrival OR n_dep=0) THEN 'arrival_candidate'
           ELSE 'departure_candidate' END AS selection_reason
  FROM differences
)
SELECT *, sha256(canonical_observation_key || ':' || $policy_version) AS reconciliation_id,
    CASE selection_reason WHEN 'arrival_candidate' THEN arrival_value
         WHEN 'departure_candidate' THEN departure_value END AS candidate_selected_value,
    CASE selection_reason WHEN 'arrival_candidate' THEN arrival_observation_id
         WHEN 'departure_candidate' THEN departure_observation_id END AS candidate_selected_source,
    $policy_version AS policy_version
FROM classified
