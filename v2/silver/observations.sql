CREATE OR REPLACE VIEW sparse_cell AS
SELECT c.*, regexp_extract(filename, '/assets/([^/]+)/cells.parquet$', 1) AS source_file_id
FROM read_parquet($cell_paths, filename=true) c;

CREATE OR REPLACE VIEW source_series AS
SELECT s.*, regexp_extract(filename, '/assets/([^/]+)/series.parquet$', 1) AS source_file_id
FROM read_parquet($series_paths, filename=true) s;

CREATE OR REPLACE VIEW bronze_cell AS
SELECT s.source_file_id, s.source_row, s.source_key, s.dimensions, p.column_index,
       p.raw_period, p.period, s.frequency, p.period_frequency, coalesce(c.raw_value, ': ') AS raw_value,
       c.source_row IS NULL AS implicit_colon
FROM source_series s JOIN dim_time p USING (source_file_id)
LEFT JOIN sparse_cell c USING (source_file_id, source_row, column_index);

CREATE OR REPLACE VIEW silver_observation AS
WITH base AS (
  SELECT concat_ws(':', c.source_file_id, c.source_row, c.column_index) AS observation_id,
         c.source_file_id, c.source_row, c.column_index, f.dataset_id AS source_dataset_id,
         f.snapshot_id AS source_snapshot_id, f.reporting_country, s.* EXCLUDE(source_file_id,source_row),
         t.* EXCLUDE (source_file_id, column_index), c.raw_value,
         trim(c.raw_value) AS token_value,
         CASE WHEN regexp_full_match(s.raw_airport_pair,'[A-Z]{2}_[A-Z0-9]{4}_[A-Z]{2}_[A-Z0-9]{4}')
              THEN substr(s.raw_airport_pair,1,7) END AS reporting_airport,
         CASE WHEN regexp_full_match(s.raw_airport_pair,'[A-Z]{2}_[A-Z0-9]{4}_[A-Z]{2}_[A-Z0-9]{4}')
              THEN substr(s.raw_airport_pair,9,7) END AS partner_airport
  FROM sparse_cell c JOIN source_series s USING(source_file_id,source_row)
  JOIN dim_time t USING(source_file_id,column_index)
  JOIN source_file f USING(source_file_id)
), lexical AS (
  SELECT *, regexp_extract(token_value,'^([^[:space:]]+)',1) AS number_token,
         CASE WHEN token_value='0n' THEN 'n'
              ELSE regexp_extract(token_value,'^[^[:space:]]+[[:space:]]+(.+)$',1) END AS raw_flag
  FROM base
), typed AS (
  SELECT *, CASE WHEN number_token IN ('0','0n') AND regexp_matches(raw_flag,'(^|[[:space:]])n($|[[:space:]])') THEN NULL
                 WHEN regexp_full_match(number_token,'[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)')
                 THEN try_cast(number_token AS DECIMAL(28,8)) END AS numeric_value,
         CASE WHEN regexp_matches(raw_flag,'(^|[[:space:]@])[CNPc]($|[[:space:]])')
              THEN upper(regexp_extract(raw_flag,'(?:^|[[:space:]@])([CNPc])(?:$|[[:space:]])',1))
              WHEN regexp_matches(raw_flag,'[A-Z@]') THEN 'Unknown'
              ELSE 'None' END AS confidentiality_status,
         nullif(trim(regexp_replace(raw_flag,'(?:^|[[:space:]])@?[CNPc](?:$|[[:space:]])',' ', 'g')),'') AS observation_status
  FROM lexical
), classified AS (
  SELECT x.*, m.family AS measure_family,
         CASE WHEN reporting_country IS NOT NULL THEN coalesce(m.basis,'Unresolved')
              WHEN starts_with(source_dataset_id,'avia_pana') THEN 'Airport Statistics dissemination'
              WHEN source_dataset_id='tran_r_avpa_nm' THEN 'Regional Airport Statistics'
              WHEN starts_with(source_dataset_id,'avia_') THEN 'Published auxiliary aggregate'
              ELSE 'Regional economic or demographic' END AS measurement_basis,
         CASE WHEN reporting_country IS NOT NULL AND m.unit=x.unit THEN coalesce(m.side,'Unresolved')
              ELSE 'Unresolved' END AS reporting_side,
         CASE WHEN reporting_country IS NULL THEN 'not_route'
              WHEN reporting_airport IS NULL THEN 'unparsed_pair'
              WHEN right(reporting_airport,4)='ZZZZ' OR right(partner_airport,4)='ZZZZ' THEN 'unknown_airport'
              WHEN regexp_matches(reporting_airport || partner_airport,'[0-9]') THEN 'airport_set_or_numeric'
              WHEN left(reporting_airport,2)<>reporting_country THEN 'reporting_country_conflict'
              WHEN right(reporting_airport,4)=right(partner_airport,4) THEN 'same_endpoint'
              ELSE 'individual_tokens' END AS endpoint_status,
         CASE WHEN token_value='' THEN 'blank' WHEN number_token='0n' OR (number_token='0' AND raw_flag='n') THEN 'rounded_below_half'
              WHEN number_token=':' THEN 'unavailable'
              WHEN numeric_value IS NULL THEN 'invalid' ELSE 'numeric' END AS parse_status,
         CASE WHEN reporting_country IS NULL THEN 'not_applicable'
              WHEN m.family IS NULL THEN 'unverified_measure'
              WHEN m.unit IS DISTINCT FROM x.unit THEN 'unit_conflict' ELSE 'verified' END AS measure_status
  FROM typed x LEFT JOIN measure_registry m ON x.transport_measure=m.code
)
SELECT x.* EXCLUDE (token_value, number_token),
       CASE WHEN endpoint_status='individual_tokens' AND reporting_side='departure' THEN reporting_airport
            WHEN endpoint_status='individual_tokens' AND reporting_side='arrival' THEN partner_airport END AS origin_token,
       CASE WHEN endpoint_status='individual_tokens' AND reporting_side='departure' THEN partner_airport
            WHEN endpoint_status='individual_tokens' AND reporting_side='arrival' THEN reporting_airport END AS destination_token,
       CASE WHEN endpoint_status='individual_tokens' AND reporting_side='departure' THEN report_id.airport_id
            WHEN endpoint_status='individual_tokens' AND reporting_side='arrival' THEN partner_id.airport_id END AS origin_airport_id,
       CASE WHEN endpoint_status='individual_tokens' AND reporting_side='departure' THEN partner_id.airport_id
            WHEN endpoint_status='individual_tokens' AND reporting_side='arrival' THEN report_id.airport_id END AS destination_airport_id,
       report_id.airport_id AS reporting_airport_id,
       CASE WHEN a.code IS NULL OR b.code IS NULL THEN 'Unknown'
            WHEN a.fixed_eu27 AND b.fixed_eu27 AND a.canonical_country=b.canonical_country THEN 'Domestic EU'
            WHEN a.fixed_eu27 AND b.fixed_eu27 THEN 'Intra-EU'
            WHEN a.fixed_eu27 <> b.fixed_eu27 THEN 'Extra-EU' ELSE 'Non-EU' END AS market,
       CASE WHEN confidentiality_status <> 'None' THEN 'restricted_or_unresolved_confidentiality'
            WHEN parse_status <> 'numeric' THEN parse_status WHEN frequency<>period_frequency THEN 'frequency_conflict'
            WHEN numeric_value<0 AND reporting_country IS NOT NULL THEN 'negative_route_count'
            WHEN observation_status IS NULL THEN 'unflagged'
            WHEN regexp_full_match(observation_status,'[bdefimnpsuz]( [bdefimnpsuz])*') THEN 'flagged'
            ELSE 'unknown_flag' END AS quality_status,
       CASE WHEN confidentiality_status <> 'None' THEN 'Blocked: confidentiality'
            WHEN parse_status <> 'numeric' OR frequency<>period_frequency THEN 'Quarantine or unavailable'
            WHEN reporting_country IS NOT NULL AND (measure_status <> 'verified' OR endpoint_status <> 'individual_tokens'
                   OR reporting_side NOT IN ('arrival','departure') OR report_id.airport_id IS NULL
                   OR partner_id.airport_id IS NULL OR numeric_value<0) THEN 'Unresolved'
            WHEN observation_status IS NOT NULL THEN 'Review flags'
            ELSE 'Silver retained' END AS eligibility_status,
       'Unknown' AS coverage_status, NULL::BOOLEAN AS period_complete,
       CASE WHEN frequency='A' THEN 'published_annual' ELSE 'published_subannual' END AS period_origin,
       observation_id AS lineage_reference
FROM classified x
LEFT JOIN dim_country a ON a.code=left(reporting_airport,2)
LEFT JOIN dim_country b ON b.code=left(partner_airport,2)
LEFT JOIN airport_icao_resolution report_id ON report_id.code=right(reporting_airport,4)
LEFT JOIN airport_icao_resolution partner_id ON partner_id.code=right(partner_airport,4);

CREATE OR REPLACE VIEW silver_route_observation AS SELECT * FROM silver_observation WHERE reporting_country IS NOT NULL;
CREATE OR REPLACE VIEW silver_regional_passenger AS SELECT * FROM silver_observation WHERE source_dataset_id='tran_r_avpa_nm';
CREATE OR REPLACE VIEW silver_regional_economic AS SELECT * FROM silver_observation WHERE source_dataset_id IN ('nama_10r_3gdp','demo_r_d3dens');
CREATE OR REPLACE VIEW silver_airport_facility AS SELECT * FROM silver_observation WHERE source_dataset_id='avia_if_typ';
CREATE OR REPLACE VIEW silver_auxiliary AS SELECT * FROM silver_observation WHERE reporting_country IS NULL
    AND source_dataset_id NOT IN ('tran_r_avpa_nm','nama_10r_3gdp','demo_r_d3dens','avia_if_typ');
CREATE OR REPLACE VIEW quarantine_observation AS SELECT * FROM silver_observation
    WHERE parse_status='invalid' OR frequency<>period_frequency OR eligibility_status LIKE 'Blocked:%'
       OR endpoint_status IN ('unparsed_pair','unknown_airport','airport_set_or_numeric','reporting_country_conflict','same_endpoint')
       OR measure_status IN ('unit_conflict','unverified_measure') OR quality_status IN ('unknown_flag','negative_route_count');
