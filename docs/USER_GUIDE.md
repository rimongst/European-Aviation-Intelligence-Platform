# EAIP user guide

## Architecture and installation

Start with the [README quick start](../README.md#quick-start). `v2.demo` writes invented Eurostat-shaped inputs, verifies their registry and invokes the Silver and Gold CLIs. Silver creates sparse Parquet projections and DuckDB views. Gold reads the verified Silver inventory and creates a self-contained DuckDB file with selected Parquet exports. See the [synthetic workflow source](../v2/demo.py).

## Data model and metric catalog

| Layer | Key and interpretation |
|---|---|
| Bronze | Source file ID, source row and period column identify a logical source cell. |
| Silver | Observation ID identifies a source cell with a statistical measure, unit, period, role and provenance. The reporting reconciliation view matches departure and arrival candidates across equivalent dimensions. |
| Gold route | Airport pair, year, market, measure and unit for selected measures. The wide view pivots to one row per directed airport-pair × year × market. |
| Gold airport | Airport, metric, year, market, unit, provenance and snapshot. Source observations and route-derived sums use different provenance values. |
| Gold region | Region code, year, dataset, measure, unit, provenance and snapshot. Historical source geography stays unsynchronized with the 2021 map. |
| Gold quality | Reporting coverage at reporter and year level and route reconciliation quality at year × market × measure × unit. |

The [machine-readable Gold contract](../v2/contracts/gold_contract.json) and [metric catalog](../v2/contracts/gold_metrics.json) specify grains, sources and formulas. PAS_CRD is B1 passengers carried. PAS_BRD is A1 passengers on board. Seats use A1 available passenger seats and flights use commercial passenger flights.

## Data quality

Gold applies reference resolution, annual frequency, quality, duplicate, lineage and confidentiality checks before selecting a mirror. Zero remains zero, while missing or excluded observations remain absent or NULL. The demo checks a known reconciliation disagreement and publishes a quality report. Research snapshots, source audit records, and granular disclosures stay in the local archive.

## Analytical queries

Use a synthetic Gold DB from the [quick start](../README.md#quick-start). Each block is independently runnable with `python -m v2.gold.cli query "$GOLD" '<SQL>'`.

```sql
SELECT year, passengers_carried
FROM vw_route_year ORDER BY year
```

```sql
SELECT year, value, previous_value, growth_rate, comparability
FROM vw_route_growth WHERE measure_family = 'PAS_CRD' ORDER BY year
```

```sql
SELECT year, market, direction, observed_airport_connections
FROM vw_airport_connectivity ORDER BY year, direction
```

```sql
SELECT year, market, dual_keys, single_keys, selected_fraction
FROM vw_reconciliation_quality ORDER BY year
```

## Research limitations

A positive annual observation supports measured activity. A missing year does not establish cessation. The warehouse preserves report-side changes and historical geographic uncertainty when growth is unsafe to compute. Route-derived subtotals cover selected observations and are sensitive to source coverage and policy.

## Data sources and licensing

See [sources](../DATA_SOURCES.md) and [third-party notices](../THIRD_PARTY_NOTICES.md). An author-approved license is required before representing the code as open source.
