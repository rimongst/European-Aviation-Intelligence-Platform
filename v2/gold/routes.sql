CREATE TABLE dim_selection_policy(policy_id VARCHAR, relative_limit DOUBLE, absolute_limit DOUBLE, strategy VARCHAR);
INSERT INTO dim_selection_policy VALUES
  ('gold-2c-strict-v1',.01,NULL,'relative'),
  ('relative-0.5pct',.005,NULL,'relative'),('relative-2pct',.02,NULL,'relative'),
  ('relative-5pct',.05,NULL,'relative'),('relative-10pct',.10,NULL,'relative'),
  ('relative-1pct-and-100-units',.01,100,'relative_and_absolute');

CREATE TEMP TABLE resolved_icao AS
SELECT code, airport_id FROM sl.main.airport_icao_resolution WHERE candidates=1 AND airport_id IS NOT NULL;

CREATE TABLE dim_airport AS SELECT * FROM sl.main.dim_airport;
CREATE TABLE dim_country AS SELECT * FROM sl.main.dim_country;
CREATE TABLE dim_region AS SELECT region_code,vintage,region_name,level,country_code,source_file_id FROM sl.main.dim_region;

CREATE TABLE annual_candidate AS
WITH raw AS (
 SELECT m.*, a.airport_id origin_airport_id, b.airport_id destination_airport_id,
        ca.canonical_country origin_country, cb.canonical_country destination_country,
        max((restricted>0)::INT) OVER(PARTITION BY source_snapshot_id,origin_token,destination_token,year) token_year_block
 FROM silver_annual_mirrors m
 LEFT JOIN resolved_icao a ON a.code=right(m.origin_token,4)
 LEFT JOIN resolved_icao b ON b.code=right(m.destination_token,4)
 LEFT JOIN dim_country ca ON ca.code=left(m.origin_token,2)
 LEFT JOIN dim_country cb ON cb.code=left(m.destination_token,2)
 WHERE frequency='A' AND period=year::VARCHAR
), normalized AS (
 SELECT *,
   max(token_year_block) OVER(PARTITION BY source_snapshot_id,
         coalesce(origin_airport_id,origin_token),coalesce(destination_airport_id,destination_token),year) route_year_block,
   count(*) OVER(PARTITION BY source_snapshot_id,coalesce(origin_airport_id,origin_token),
         coalesce(destination_airport_id,destination_token),year,measure_family,measurement_basis,unit) entity_key_rows
 FROM raw
)
SELECT * EXCLUDE(token_year_block, departure_value, arrival_value, absolute_difference, relative_difference,
                  candidate_selected_value, candidate_selected_source),
 CASE WHEN route_year_block=0 THEN departure_value END AS departure_value,
 CASE WHEN route_year_block=0 THEN arrival_value END AS arrival_value,
 CASE WHEN route_year_block=0 THEN absolute_difference END AS absolute_difference,
 CASE WHEN route_year_block=0 THEN relative_difference END AS relative_difference,
 CASE WHEN route_year_block>0 THEN 'hold_confidentiality'
      WHEN unresolved_identity>0 OR origin_airport_id IS NULL OR destination_airport_id IS NULL
           OR origin_airport_id=destination_airport_id THEN 'hold_identity'
      WHEN entity_key_rows<>1 OR n_dep>1 OR n_arr>1 THEN 'hold_duplicate'
      WHEN (n_dep=1 AND coalesce(dep_quality,'unknown')<>'unflagged')
        OR (n_arr=1 AND coalesce(arr_quality,'unknown')<>'unflagged') THEN 'hold_quality'
      WHEN NOT (
        (measure_family='PAS_CRD' AND unit='PAS' AND measurement_basis='B1 On-Flight Origin/Destination')
        OR (measure_family='PAS_BRD' AND unit='PAS' AND measurement_basis='A1 Flight Stage')
        OR (measure_family='ST_PAS' AND unit='SEAT' AND measurement_basis='A1 available passenger seats')
        OR (measure_family='CAF_PAS' AND unit='FLIGHT' AND measurement_basis='A1 commercial passenger flights')
      ) THEN 'hold_definition'
      WHEN n_dep=1 AND (departure_value IS NULL OR departure_observation_id IS NULL)
        OR n_arr=1 AND (arrival_value IS NULL OR arrival_observation_id IS NULL) THEN 'hold_lineage'
      WHEN n_dep=0 AND n_arr=0 THEN 'hold_unavailable'
      ELSE 'eligible_for_policy' END AS pre_policy_status
FROM normalized;

CREATE TEMP VIEW strategy_candidates AS
SELECT a.*, p.policy_id,
       CASE WHEN pre_policy_status <> 'eligible_for_policy' THEN pre_policy_status
         WHEN n_dep=1 AND n_arr=1 AND
              (relative_difference IS NULL OR relative_difference>p.relative_limit
               OR (p.absolute_limit IS NOT NULL AND absolute_difference>p.absolute_limit))
           THEN 'hold_difference'
         WHEN n_dep=1 AND n_arr=1 AND relative_difference=0 THEN 'dual_agreement_departure'
         WHEN n_dep=1 AND n_arr=1 THEN 'dual_within_threshold_departure'
         WHEN n_dep=1 THEN 'single_departure'
         ELSE 'single_arrival_fallback' END AS decision
FROM annual_candidate a CROSS JOIN dim_selection_policy p;

CREATE TABLE route_annual_decision AS
SELECT canonical_observation_key, policy_id, decision
FROM strategy_candidates WHERE policy_id='gold-2c-strict-v1';

CREATE TABLE fact_route_measure_year AS
SELECT canonical_observation_key, origin_airport_id,destination_airport_id,origin_token,destination_token,
       origin_country,destination_country,year,measure_family,measurement_basis,unit,market,source_snapshot_id,
       policy_id, decision, 'published_annual' AS annual_origin,
       CASE WHEN n_dep=1 THEN departure_observation_id ELSE arrival_observation_id END AS silver_observation_id,
       CASE WHEN n_dep=1 THEN departure_value ELSE arrival_value END AS value,
       CASE WHEN n_dep=1 THEN 'departure' ELSE 'arrival' END AS selected_side,
       absolute_difference, relative_difference, 'normalized_observed_partial' AS result_scope
FROM strategy_candidates WHERE policy_id='gold-2c-strict-v1' AND decision NOT LIKE 'hold_%';

CREATE VIEW vw_route_year AS
WITH measures AS (
 SELECT origin_airport_id,destination_airport_id,year,market,any_value(origin_country) AS origin_country,
        any_value(destination_country) AS destination_country,
        max(value) FILTER(WHERE measure_family='PAS_CRD') AS passengers_carried,
        max(value) FILTER(WHERE measure_family='PAS_BRD') AS passengers_on_board,
        max(value) FILTER(WHERE measure_family='CAF_PAS') AS flights,
        max(value) FILTER(WHERE measure_family='ST_PAS') AS available_seats
 FROM fact_route_measure_year GROUP BY ALL
)
SELECT m.*,
  CASE WHEN a.latitude BETWEEN -90 AND 90 AND b.latitude BETWEEN -90 AND 90
             AND a.longitude BETWEEN -180 AND 180 AND b.longitude BETWEEN -180 AND 180
  THEN 6371.0088 * 2 * asin(sqrt(least(1.0,
      pow(sin(radians(b.latitude-a.latitude)/2),2)+cos(radians(a.latitude))*cos(radians(b.latitude))
        *pow(sin(radians(b.longitude-a.longitude)/2),2)))) END AS distance_km_snapshot_coordinates,
  'normalized_observed_partial' AS result_scope
FROM measures m JOIN dim_airport a ON a.airport_id=m.origin_airport_id
JOIN dim_airport b ON b.airport_id=m.destination_airport_id;

CREATE TABLE route_load_factor_input AS
SELECT p.origin_airport_id,p.destination_airport_id,p.year,p.market,
    p.silver_observation_id AS passenger_observation_id,s.silver_observation_id AS seats_observation_id,
    CASE WHEN coalesce(pc.period_complete,false) AND p.selected_side=s.selected_side
          AND p.source_snapshot_id=s.source_snapshot_id AND s.value>0 THEN p.value/s.value END AS load_factor,
    CASE WHEN NOT coalesce(pc.period_complete,false) THEN 'coverage_unverified'
         WHEN p.selected_side<>s.selected_side THEN 'different_reporting_side'
         WHEN p.source_snapshot_id<>s.source_snapshot_id THEN 'snapshot_mismatch'
         WHEN s.value<=0 THEN 'nonpositive_seats'
         WHEN p.value>s.value THEN 'out_of_range'
         ELSE 'valid' END AS load_factor_status
FROM fact_route_measure_year p
JOIN fact_route_measure_year s ON p.origin_airport_id=s.origin_airport_id
  AND p.destination_airport_id=s.destination_airport_id AND p.year=s.year AND p.market=s.market
LEFT JOIN (
 SELECT reporting_airport,year,dataset_id,source_snapshot_id,bool_and(period_complete IS TRUE) AS period_complete
 FROM sl.main.reporting_coverage GROUP BY ALL
) pc ON pc.reporting_airport=CASE WHEN p.selected_side='departure' THEN p.origin_token ELSE p.destination_token END
    AND pc.year=p.year AND pc.source_snapshot_id=p.source_snapshot_id
    AND pc.dataset_id='avia_par_' || lower(left(pc.reporting_airport,2))
WHERE p.measure_family='PAS_BRD' AND p.unit='PAS' AND s.measure_family='ST_PAS' AND s.unit='SEAT';

CREATE VIEW vw_route_load_factor AS
SELECT r.origin_airport_id,r.destination_airport_id,r.year,r.market,x.* EXCLUDE(origin_airport_id,destination_airport_id,year,market,load_factor_status),
       coalesce(x.load_factor_status,'missing_compatible_measures') AS load_factor_status
FROM vw_route_year r LEFT JOIN route_load_factor_input x
  USING(origin_airport_id,destination_airport_id,year,market);

CREATE VIEW vw_route_growth AS
SELECT f.*, p.year AS previous_year,p.value AS previous_value,
 CASE WHEN p.year IS NULL THEN 'missing_previous_year'
      WHEN p.value=0 THEN 'zero_denominator'
      WHEN p.selected_side<>f.selected_side THEN 'reporting_side_changed'
      ELSE 'adjacent_comparable_observations' END AS comparability,
 CASE WHEN p.value>0 AND p.selected_side=f.selected_side THEN f.value/p.value-1 END AS growth_rate
FROM fact_route_measure_year f LEFT JOIN fact_route_measure_year p
 ON f.origin_airport_id=p.origin_airport_id AND f.destination_airport_id=p.destination_airport_id
 AND f.market=p.market AND f.measure_family=p.measure_family AND f.measurement_basis=p.measurement_basis
 AND f.unit=p.unit AND f.source_snapshot_id=p.source_snapshot_id AND f.year=p.year+1;

CREATE VIEW vw_market_year AS
SELECT year,market,measure_family,unit,count(*) AS observed_route_years,
       count(DISTINCT origin_airport_id) AS originating_airports,sum(value) AS observed_value,
       'partial normalized observed subtotal; local_only' AS result_scope
FROM fact_route_measure_year GROUP BY ALL;

CREATE TABLE fact_route_status_year AS
WITH history AS (
 SELECT a.origin_airport_id,a.destination_airport_id,min(a.year) first_year,max(a.year) last_year
 FROM annual_candidate a
 WHERE a.origin_airport_id IS NOT NULL AND a.destination_airport_id IS NOT NULL
   AND a.origin_airport_id<>a.destination_airport_id AND a.measure_family='PAS_CRD'
 GROUP BY 1,2
), annual AS (
 SELECT c.origin_airport_id,c.destination_airport_id,c.year,
        bool_or(c.route_year_block>0) AS suppressed,
        max(f.value) AS passenger_value
 FROM annual_candidate c LEFT JOIN fact_route_measure_year f USING(canonical_observation_key)
 WHERE c.measure_family='PAS_CRD' AND c.origin_airport_id IS NOT NULL AND c.destination_airport_id IS NOT NULL
 GROUP BY 1,2,3
), spine AS (
 SELECT h.origin_airport_id,h.destination_airport_id,y.year::INTEGER AS year
 FROM history h, LATERAL generate_series(h.first_year,h.last_year+1) y(year)
), observations AS (
 SELECT s.*, a.passenger_value,
   CASE WHEN a.suppressed THEN 'Suppressed'
        WHEN a.passenger_value>0 THEN 'Observed Active'
        WHEN a.passenger_value=0 THEN 'Observed Zero Passengers'
        WHEN s.year>(SELECT max(year) FROM annual_candidate WHERE measure_family='PAS_CRD') THEN 'Censored'
        ELSE 'Unknown' END observation_status
 FROM spine s LEFT JOIN annual a USING(origin_airport_id,destination_airport_id,year)
), transitions AS (
 SELECT *,lag(observation_status) OVER w AS prior_status,
        min(year) FILTER(WHERE observation_status='Observed Active') OVER w AS first_active_seen
 FROM observations WINDOW w AS (PARTITION BY origin_airport_id,destination_airport_id ORDER BY year)
)
SELECT * EXCLUDE(prior_status,first_active_seen),
   CASE WHEN observation_status='Observed Active' AND first_active_seen=year THEN 'First Observed'
        WHEN observation_status='Observed Active' AND prior_status='Observed Active' THEN 'Observed Retained'
        WHEN observation_status='Observed Active' THEN 'Re-observed'
        WHEN observation_status='Censored' THEN 'Censored'
        ELSE 'Unknown' END AS transition_status,
   'PAS_CRD' AS status_measure
FROM transitions;
