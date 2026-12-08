# Data sources

The public workflow generates its own invented airport, route and regional observations. It uses no downloaded traffic data, airport directory, reporting-category extract or geographic geometry.

The separate Airline-Route research archive used Eurostat detailed reporting-country routes (`avia_par_*`), official airport and infrastructure statistics (`avia_pana` and `avia_if_typ`), regional aviation (`tran_r_avpa_nm`), density (`demo_r_d3dens`) and GDP (`nama_10r_3gdp`). The archive also references historical airport reporting annexes, an OpenFlights-compatible airport table, GISCO-compatible boundaries and a local airport-to-region lookup. Source revision, attribution and version-specific conditions must be checked before redistributing any of those assets or their derivatives. The public package holds back real datasets, derived results and the transcribed reporting categories.

The source contract retains aviation definitions and source links to explain the data model. See [Third-party notices](THIRD_PARTY_NOTICES.md) for reuse considerations. [Eurostat aviation metadata](https://ec.europa.eu/eurostat/cache/metadata/en/avia_pa_esms.htm) · [Eurostat copyright and reuse](https://ec.europa.eu/eurostat/help/copyright-notice)

The [project MIT License](LICENSE) applies to author-licensable project code and accompanying documentation. It does not cover third-party datasets, reference assets or the original thesis.
