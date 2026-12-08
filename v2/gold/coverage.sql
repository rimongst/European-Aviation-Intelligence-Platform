CREATE TABLE reporting_obligation_evidence_rollup AS
SELECT reporting_country,icao,year,
 CASE WHEN count(DISTINCT category)>1 THEN NULL ELSE max(category) END AS category,
 CASE WHEN count(DISTINCT category)>1 THEN 'Conflicting category evidence'
      WHEN count(*) FILTER(WHERE derogation IS NOT NULL)>0 THEN 'Derogation recorded'
      WHEN count(DISTINCT obligation)>1 THEN 'Conflicting obligation evidence'
      ELSE min(obligation) END AS obligation,
 list(DISTINCT source ORDER BY source) AS evidence_sources,
 count(*) AS evidence_rows
FROM reporting_obligation_evidence GROUP BY ALL;

CREATE TABLE fact_reporting_coverage AS
SELECT s.* EXCLUDE(reporting_category, reporting_obligation, coverage_status),s.reporting_category AS silver_category,
 s.reporting_obligation AS silver_obligation,s.coverage_status AS silver_coverage_status,
 CASE WHEN e.obligation LIKE 'Conflicting%' THEN 'Unknown'
      ELSE coalesce(e.category,s.reporting_category) END AS reporting_category,
 coalesce(e.obligation,s.reporting_obligation) AS reporting_obligation,
 e.evidence_sources,e.evidence_rows,
 CASE WHEN s.period_complete IS TRUE THEN 'verified_complete'
      WHEN s.period_complete IS FALSE THEN 'verified_incomplete' ELSE 'Unknown' END AS reporting_completeness,
 'Unknown' AS dissemination_coverage,
 CASE WHEN s.numeric_cells>0 THEN 'numeric_observed' ELSE 'numeric_unavailable' END AS observation_availability,
 'Unknown' AS route_activity
FROM sl.main.reporting_coverage s LEFT JOIN reporting_obligation_evidence_rollup e
 ON s.reporting_country=e.reporting_country AND right(s.reporting_airport,4)=e.icao AND s.year=e.year;

CREATE VIEW vw_reporting_coverage AS SELECT * FROM fact_reporting_coverage;

CREATE TABLE fact_reporting_measure_coverage AS
SELECT reporting_country, reporting_airport, year,transport_measure AS metric_id,
       unit,source_dataset_id,count(*) AS explicit_annual_slots,
       count(numeric_value) AS numeric_cells,
       count(*) FILTER(WHERE coalesce(raw_flag,'')<>'') AS flagged_cells,
       count(*) FILTER(WHERE confidentiality_status<>'None') AS restricted_cells
FROM annual_source WHERE reporting_airport IS NOT NULL GROUP BY ALL;

CREATE TABLE fact_data_quality_year AS
SELECT year,market,measure_family,unit,
 count(*) AS annual_candidate_keys,count(*) FILTER(WHERE n_dep=1 AND n_arr=1) AS dual_keys,
 count(*) FILTER(WHERE n_dep+n_arr=1) AS single_keys,
 count(*) FILTER(WHERE relative_difference>.01) AS over_one_percent,
 count(*) FILTER(WHERE route_year_block>0) AS protected_keys,
 count(*) FILTER(WHERE pre_policy_status='hold_identity') AS unresolved_identity_keys,
 count(*) FILTER(WHERE pre_policy_status='hold_quality') AS reviewed_quality_keys,
 count(*) FILTER(WHERE d.decision NOT LIKE 'hold_%') AS selected
FROM annual_candidate a JOIN route_annual_decision d USING(canonical_observation_key)
GROUP BY ALL;

CREATE VIEW vw_reconciliation_quality AS
SELECT *, dual_keys/nullif(annual_candidate_keys,0) AS dual_fraction,
       single_keys/nullif(annual_candidate_keys,0) AS single_fraction,
       selected/nullif(annual_candidate_keys,0) AS selected_fraction
FROM fact_data_quality_year;

CREATE VIEW vw_metric_coverage AS
SELECT year,market,measure_family AS metric_id,unit,annual_candidate_keys AS denominator,selected AS numerator,
       selected/nullif(annual_candidate_keys,0) AS valid_fraction,'strict_selection' AS statistic
FROM fact_data_quality_year
UNION ALL
SELECT year,market,measure_family,unit,count(*),count(growth_rate),count(growth_rate)/nullif(count(*),0),
       'route_growth' FROM vw_route_growth GROUP BY ALL
UNION ALL
SELECT year,market,'passenger_load_factor','ratio',count(*),count(load_factor),count(load_factor)/nullif(count(*),0),
       'compatible_load_factor' FROM vw_route_load_factor GROUP BY ALL;

CREATE TABLE reconciliation_sensitivity AS
WITH grouped AS (
 SELECT policy_id,year,market,measure_family,unit,
        CASE WHEN greatest(departure_value,arrival_value)>=100000 THEN '100000+'
             WHEN greatest(departure_value,arrival_value)>=1000 THEN '1000–99999'
             WHEN greatest(departure_value,arrival_value) IS NULL THEN 'unavailable'
             ELSE '<1000' END AS scale_band,
        count(*) AS candidate_keys, count(*) FILTER(WHERE decision NOT LIKE 'hold_%') AS included,
        count(DISTINCT (origin_airport_id,destination_airport_id)) FILTER(WHERE decision NOT LIKE 'hold_%') AS routes,
        count(DISTINCT origin_airport_id) FILTER(WHERE decision NOT LIKE 'hold_%') AS origins,
        count(DISTINCT destination_airport_id) FILTER(WHERE decision NOT LIKE 'hold_%') AS destinations,
        sum(CASE WHEN decision NOT LIKE 'hold_%' THEN coalesce(departure_value,arrival_value) END) AS subtotal_value,
        quantile_cont(absolute_difference::DOUBLE,[.5,.9,.99]) AS absolute_percentiles
 FROM strategy_candidates GROUP BY ALL
)
SELECT *,'normalized_observed_partial; local_only' AS result_scope FROM grouped;

CREATE VIEW vw_sensitivity_growth AS
SELECT c.*,p.subtotal_value AS previous_subtotal_value,
 CASE WHEN p.subtotal_value>0 THEN c.subtotal_value/p.subtotal_value-1 END AS observed_subtotal_change
FROM reconciliation_sensitivity c LEFT JOIN reconciliation_sensitivity p
 ON c.policy_id=p.policy_id AND c.market=p.market AND c.measure_family=p.measure_family AND c.unit=p.unit
 AND c.scale_band=p.scale_band AND c.year=p.year+1;
