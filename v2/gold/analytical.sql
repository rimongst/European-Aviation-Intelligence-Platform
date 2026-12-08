CREATE TEMP TABLE annual_source AS
SELECT observation_id, source_dataset_id, source_snapshot_id, airport_token, region_code, year,
       unit, transport_measure, infrastructure_type, numeric_value, raw_flag, quality_status,
       reporting_airport, reporting_country, measure_family,
       confidentiality_status, endpoint_status
FROM sl.main.silver_observation
WHERE frequency='A' AND period_frequency='A' AND period=year::VARCHAR
  AND (reporting_country IS NOT NULL OR source_dataset_id IN
       ('avia_pana','avia_if_typ','tran_r_avpa_nm','demo_r_d3dens','nama_10r_3gdp'));

CREATE TABLE fact_airport_facility_year AS
WITH staged AS (
 SELECT a.airport_id,o.year,o.infrastructure_type, 'COUNT' AS unit,o.numeric_value AS value,
        o.observation_id AS silver_observation_id,o.raw_flag,o.source_snapshot_id,
        count(*) OVER(PARTITION BY a.airport_id,o.year,o.infrastructure_type,o.source_snapshot_id) AS key_rows
 FROM annual_source o JOIN resolved_icao a ON a.code=right(o.airport_token,4)
 WHERE o.source_dataset_id='avia_if_typ' AND o.infrastructure_type IS NOT NULL
)
SELECT * EXCLUDE(key_rows) FROM staged
WHERE key_rows=1 AND value>=0 AND silver_observation_id IN
 (SELECT observation_id FROM annual_source WHERE confidentiality_status='None');

CREATE VIEW vw_route_airport_contribution AS
SELECT origin_airport_id AS airport_id, destination_airport_id AS other_airport_id,year,market,measure_family,
       unit, 'departure' AS direction,value,canonical_observation_key,silver_observation_id,source_snapshot_id
FROM fact_route_measure_year
UNION ALL
SELECT destination_airport_id,origin_airport_id,year,market,measure_family,unit,'arrival',value,
       canonical_observation_key,silver_observation_id,source_snapshot_id
FROM fact_route_measure_year;

CREATE TABLE fact_airport_year AS
WITH source AS (
 SELECT a.airport_id,o.year,transport_measure AS metric_id,o.unit,'all_reported' AS market,
     'official_airport_observation' AS provenance,o.numeric_value value,o.raw_flag,
     o.observation_id AS silver_observation_id,o.source_snapshot_id,1::BIGINT AS contributors,
     count(*) OVER (PARTITION BY a.airport_id,o.year,o.transport_measure,o.unit,o.source_snapshot_id) AS key_rows
 FROM annual_source o JOIN resolved_icao a ON a.code=right(o.airport_token,4)
 WHERE o.source_dataset_id='avia_pana' AND o.transport_measure IS NOT NULL AND o.unit IS NOT NULL
), observed AS (
 SELECT airport_id,year,measure_family || '_' || direction AS metric_id,unit,market,
        'route_observed_partial' AS provenance,sum(value)::DECIMAL(38,8) AS value,
        '' AS raw_flag,NULL::VARCHAR AS silver_observation_id,source_snapshot_id,count(*) AS contributors
 FROM vw_route_airport_contribution GROUP BY ALL
)
SELECT * EXCLUDE(key_rows) FROM source WHERE key_rows=1 AND value>=0 AND silver_observation_id IN
 (SELECT observation_id FROM annual_source WHERE confidentiality_status='None')
UNION ALL BY NAME SELECT * FROM observed;

CREATE VIEW vw_airport_connectivity AS
SELECT airport_id,year,market,direction,count(DISTINCT other_airport_id) AS observed_airport_connections,
       count(*) AS contributing_routes,'route_observed_partial' AS result_scope
FROM vw_route_airport_contribution WHERE measure_family='PAS_CRD' AND unit='PAS' AND value>0
GROUP BY ALL;

CREATE VIEW vw_airport_growth AS
SELECT c.*, p.value AS previous_value,
 CASE WHEN p.year IS NULL THEN 'missing_previous_year'
      WHEN p.value=0 THEN 'zero_denominator'
      WHEN coalesce(c.raw_flag,'')<>'' OR coalesce(p.raw_flag,'')<>'' THEN 'quality_review'
      ELSE 'adjacent_comparable_observations' END AS comparability,
 CASE WHEN p.value>0 AND coalesce(c.raw_flag,'')='' AND coalesce(p.raw_flag,'')='' THEN c.value/p.value-1 END AS growth_rate
FROM fact_airport_year c LEFT JOIN fact_airport_year p
 ON c.airport_id=p.airport_id AND c.metric_id=p.metric_id AND c.unit=p.unit AND c.market=p.market
 AND c.provenance=p.provenance AND c.source_snapshot_id=p.source_snapshot_id AND c.year=p.year+1
WHERE c.provenance='official_airport_observation';

CREATE TEMP TABLE region_reference_unique AS
SELECT region_code FROM dim_region WHERE vintage='2021' AND level=2 GROUP BY 1 HAVING count(*)=1;

CREATE TABLE airport_region_2021 AS
SELECT airport_id,min(region_code) AS region_code
FROM sl.main.dim_airport_region_mapping
WHERE vintage='2021' AND status='Exact Match' AND airport_id IS NOT NULL
GROUP BY 1 HAVING count(*)=1;

CREATE VIEW vw_region_network_contribution AS
SELECT m.region_code,r.* FROM vw_route_airport_contribution r JOIN airport_region_2021 m USING(airport_id)
WHERE r.year=2021 AND r.direction='departure' AND r.measure_family IN ('PAS_CRD','ST_PAS') AND r.value>0;

CREATE TABLE fact_region_year AS
WITH raw AS (
 SELECT o.region_code,o.year,o.source_dataset_id AS dataset_id,
        CASE WHEN o.source_dataset_id='tran_r_avpa_nm' THEN o.transport_measure
             WHEN o.source_dataset_id='demo_r_d3dens' THEN 'population_density' ELSE 'GDP' END AS metric_id,
        o.unit,o.numeric_value AS value,o.observation_id AS silver_observation_id,o.source_snapshot_id,o.raw_flag,
        CASE WHEN ref.region_code IS NULL THEN 'source_geography_unclassified'
             ELSE 'exact_2021_code_candidate_unharmonized' END AS geography_scope,
        'Unknown' AS region_vintage,'official_source_geography' AS provenance,1::BIGINT AS contributors,
        count(*) OVER(PARTITION BY o.region_code,o.year,o.source_dataset_id,o.transport_measure,
              o.unit,o.source_snapshot_id) AS key_rows
 FROM annual_source o LEFT JOIN region_reference_unique ref ON ref.region_code=o.region_code
 WHERE o.source_dataset_id IN ('tran_r_avpa_nm','demo_r_d3dens','nama_10r_3gdp')
   AND o.region_code IS NOT NULL AND o.unit IS NOT NULL
), observed_connections AS (
 SELECT region_code,year, 'silver_route_observations' AS dataset_id,
        'observed_departure_connections' AS metric_id,'COUNT' AS unit,count(*)::DECIMAL(38,8) AS value,
        NULL::VARCHAR AS silver_observation_id,source_snapshot_id,'' AS raw_flag,
        'point_mapped_2021_snapshot' AS geography_scope,'2021' AS region_vintage,
        'route_observed_partial' AS provenance,count(*) AS contributors
 FROM vw_region_network_contribution WHERE measure_family='PAS_CRD' GROUP BY ALL
), observed_airports AS (
 SELECT region_code,year,'silver_route_observations' AS dataset_id,
        'airports_with_observed_departures' AS metric_id,'COUNT' AS unit,count(DISTINCT airport_id)::DECIMAL(38,8) AS value,
        NULL::VARCHAR AS silver_observation_id,source_snapshot_id,'' AS raw_flag,
        'point_mapped_2021_snapshot' AS geography_scope,'2021' AS region_vintage,
        'route_observed_partial' AS provenance,count(*) AS contributors
 FROM vw_region_network_contribution WHERE measure_family='PAS_CRD' GROUP BY ALL
), observed_capacity AS (
 SELECT region_code,year,'silver_route_observations' AS dataset_id,
        'observed_departure_seats' AS metric_id,'SEAT' AS unit,sum(value)::DECIMAL(38,8) AS value,
        NULL::VARCHAR AS silver_observation_id,source_snapshot_id,'' AS raw_flag,
        'point_mapped_2021_snapshot' AS geography_scope,'2021' AS region_vintage,
        'route_observed_partial' AS provenance,count(*) AS contributors
 FROM vw_region_network_contribution WHERE measure_family='ST_PAS' GROUP BY ALL
)
SELECT * EXCLUDE(key_rows) FROM raw WHERE key_rows=1 AND value IS NOT NULL AND metric_id IS NOT NULL
   AND silver_observation_id IN (SELECT observation_id FROM annual_source WHERE confidentiality_status='None')
UNION ALL BY NAME SELECT * FROM observed_connections
UNION ALL BY NAME SELECT * FROM observed_airports
UNION ALL BY NAME SELECT * FROM observed_capacity;

CREATE VIEW vw_region_aviation AS SELECT * FROM fact_region_year
 WHERE dataset_id IN ('tran_r_avpa_nm','silver_route_observations');
CREATE VIEW vw_region_economic AS SELECT *, (metric_id='GDP' AND unit='PPS_EU27_2020_HAB') AS pps_per_inhabitant_candidate
 FROM fact_region_year WHERE dataset_id IN ('nama_10r_3gdp','demo_r_d3dens');

CREATE VIEW vw_region_growth AS
SELECT c.*, p.value AS previous_value,
 CASE WHEN p.year IS NULL THEN 'missing_previous_year'
      WHEN p.value=0 THEN 'zero_denominator'
      WHEN coalesce(c.raw_flag,'')<>'' OR coalesce(p.raw_flag,'')<>'' THEN 'quality_review'
      WHEN c.region_vintage='Unknown' THEN 'geography_vintage_unresolved'
      ELSE 'adjacent_comparable_observations' END AS comparability,
 CASE WHEN p.value>0 AND coalesce(c.raw_flag,'')='' AND coalesce(p.raw_flag,'')='' AND c.region_vintage<>'Unknown'
      THEN c.value/p.value-1 END AS growth_rate
FROM fact_region_year c LEFT JOIN fact_region_year p
 ON c.region_code=p.region_code AND c.dataset_id=p.dataset_id AND c.metric_id=p.metric_id AND c.unit=p.unit
 AND c.geography_scope=p.geography_scope AND c.region_vintage=p.region_vintage AND c.source_snapshot_id=p.source_snapshot_id
 AND c.year=p.year+1;
