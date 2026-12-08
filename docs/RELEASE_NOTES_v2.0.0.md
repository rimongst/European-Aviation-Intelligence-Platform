# European Aviation Data Engineering & Analytics Framework

**v2.0.0 release notes draft**

EAIP turns the original EDHEC master's research project into a versioned local aviation analytics workflow. The original implementation remains in the research archive. The V2 pipeline adds sparse Bronze Parquet ingestion, Silver source standardization and a Gold warehouse for annual directed routes, airports, regions and data quality.

Dual-end reports are matched by direction, period, unit and measure. The Gold policy records source provenance, holds conflicts and propagates applicable confidentiality. Reporting obligations, publication coverage and observed activity are stored separately. The synthetic walkthrough exercises reconciliation and emits quality checks without requiring research data.

## Compatibility and known limitations

Use Python 3.12 with the pinned V2 requirements on Linux or macOS. The historical Python 3.8 environment is separately archived. Silver views refer to the Parquet paths used during the build and should be rebuilt when relocating the workflow. Gold can be queried locally as a self-contained file. Docker exercised synthetic data. GitHub-hosted CI is pending.

Historical NUTS vintages, reporting completeness and confirmed closure evidence remain unresolved. Gold aggregates represent observed data under the selected policy. The proposed package contains source code, contracts, documentation and an invented example. The project code and accompanying documentation that the author has the right to license are under the MIT License. Public release awaits author authorization.
