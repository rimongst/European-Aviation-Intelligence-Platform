# European Aviation Intelligence Platform (EAIP)

[![V2 synthetic validation](https://github.com/rimongst/European-Aviation-Intelligence-Platform/actions/workflows/v2.yml/badge.svg?branch=main)](https://github.com/rimongst/European-Aviation-Intelligence-Platform/actions/workflows/v2.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Project Overview

**v2.0.0 · European Aviation Data Engineering & Analytics Framework**

EAIP is an independent personal research and engineering project for European air transport analysis. It grew out of Shitan Gao's master's research at EDHEC Business School. The original implementation and research history remain in the separate Airline-Route archive.

The GitHub repository is [rimongst/European-Aviation-Intelligence-Platform](https://github.com/rimongst/European-Aviation-Intelligence-Platform). EAIP has no affiliation with or endorsement from IATA, Eurostat or another aviation or statistical organisation.

## Aviation Business Problem

The two airports on a route can report different counts for the same direction and period. Passenger statistics also describe different events. Flight-stage passengers on board and on-flight origin/destination passengers carried answer different questions. Publication thresholds and confidential cells affect how much of a market an analyst can observe.

## Key Achievements

EAIP preserves source cells with row and period coordinates, reconciles direction-specific reports in Silver, and builds traceable annual route measures in Gold. The wide view is keyed by directed airport pair, year and market. Counting unique directed airport-pair/year combinations omits the market dimension and can give a different result. The public walkthrough uses invented inputs and reports only synthetic results.

## System Architecture

```mermaid
flowchart LR
    A["Registered TSV + reference inputs"] --> B["Bronze: sparse Parquet + source coordinates"]
    B --> C["Silver: typed observations, dimensions, mirror reconciliation"]
    C --> D["Gold: annual facts, coverage and quality views"]
    D --> E["Local SQL and synthetic walkthrough"]
```

## Data Engineering Pipeline

Bronze preserves row positions, period columns and cell markings. Silver assigns measure, direction, unit and geography while retaining source identifiers. Gold builds analytical tables and views for routes, airports, regions and reporting coverage. Every selected route measure can be traced to a Silver observation ID.

## Reporting Reconciliation

Gold takes an eligible departure-side value when reports agree or differ by at most 1% under the project policy. Eligible single-side reports have explicit provenance. Larger conflicts and protected route-years are held out. The 1% threshold is a candidate policy. Sensitivity views compare it with alternative cutoffs.

## Data Quality & Governance

Published annual observations drive Gold. Monthly and quarterly inputs stay separate. Growth requires consecutive, compatible observations and a positive prior value. Route statuses describe what the source supports, including observed activity, unknown periods and censoring. The workflow retains checks and artifact digests locally.

## Technology Stack

Python 3.12, DuckDB, SQL, PyArrow, Parquet, pytest, Docker and GitHub Actions.

## Quick Start

In a checkout of the reviewed source snapshot, use Python 3.12 on Linux or macOS.

```bash
python3.12 -m venv .venv-v2
source .venv-v2/bin/activate
python -m pip install -r v2/requirements.lock.txt
python -m v2.demo --output results/demo
python -m pytest -q v2/tests
```

Use a new output directory for each walkthrough. The command prints both release directories. The Docker walkthrough uses the same invented inputs.

```bash
docker build -f Dockerfile.v2c -t airline-route-demo .
docker run --rm --network none airline-route-demo
```

## Example Analytical Queries

Set `GOLD` to the Gold directory printed by the demo and use the read-only CLI.

```bash
python -m v2.gold.cli query "$GOLD" \
  'SELECT year, passengers_carried FROM vw_route_year ORDER BY year'
```

The example returns four market-specific route-year rows from two invented directed airport pairs. The [analytical guide](docs/USER_GUIDE.md#analytical-queries) includes growth, airport connectivity and quality checks.

## Validation & Reproducibility

The separate research archive was validated against full local Silver and Gold snapshots. The public reproducibility check uses synthetic inputs on macOS and Linux Docker. It builds both layers and exercises read-only analytical SQL without access to the research archive. The V2 tests in this repository are independently runnable. Historical V1 tests belong to the separate Airline-Route archive. The first GitHub-hosted run passed the synthetic Linux workflow and automated tests.

## Data Sources & Licensing

The research snapshot includes Eurostat aviation and regional statistics and separately sourced reference geographies. The walkthrough requires no upstream data. See [Data sources](DATA_SOURCES.md) and [Third-party notices](THIRD_PARTY_NOTICES.md) for attribution and outstanding provenance checks. The [MIT License](LICENSE) applies only to project code and accompanying documentation that Shitan Gao has the right to license. Third-party data, reference assets and the original thesis are outside its scope.

## Known Limitations

Route-level coverage depends on reporting and dissemination. Synthetic records do not establish period completeness for any real market. Historical NUTS vintages are unresolved for official regional growth, and route absence does not establish closure. The warehouse uses frozen snapshots and fixed EU27 market categories.

## Roadmap

v2.0.0 provides the frozen framework, reproducible walkthrough and documentation. Future milestones may address historical geography, revised research definitions and further analytical products after author approval.

## Author

[Shitan Gao](https://github.com/rimongst) · MSc in Data Analytics & Artificial Intelligence, EDHEC Business School.


## AI-assisted development

Shitan Gao designed the aviation business questions, selected the measurement and reconciliation criteria, directed the engineering work, and reviewed the validation results. AI tools assisted with implementation, tests, audit work and documentation.
