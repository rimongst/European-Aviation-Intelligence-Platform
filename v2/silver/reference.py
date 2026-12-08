"""Reproducible reference tables for the available coordinate and boundary vintage."""
import csv
import json

import pyarrow as pa
from shapely import Point, STRtree
from shapely.geometry import shape

META = "https://ec.europa.eu/eurostat/cache/metadata/en/avia_pa_esms.htm"
# ISO 3166 alpha-2, with Eurostat labels EL and UK and separately declared XK.
COUNTRIES = """AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BL BM BN BO
BQ BR BS BT BV BW BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV CW CX CY CZ DE DJ DK DM DO DZ
EC EE EG EH EL ER ES ET FI FJ FK FM FO FR GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY
HK HM HN HR HT HU ID IE IL IM IN IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB
LC LI LK LR LS LT LU LV LY MA MC MD ME MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ NA
NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA
SB SC SD SE SG SH SI SJ SK SL SM SN SO SR SS ST SV SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR TT
TV TW TZ UA UG UK UM US UY UZ VA VC VE VG VI VN VU WF WS XK YE YT ZA ZM ZW""".split()


def table(con, name, records, schema):
    con.register("_reference", pa.Table.from_pylist(records, schema=pa.schema(schema)))
    con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM _reference")
    con.unregister("_reference")


def build_references(con, root, files):
    paths = {f["filename"]: f["source_file_id"] for f in files}
    code_map = {"EL": "GR", "UK": "GB"}
    eu = set("AT BE BG CY CZ DE DK EE ES FI FR GR HR HU IE IT LT LU LV MT NL PL PT RO SE SI SK".split())
    table(con, "dim_country", [
        {"code": country, "canonical_country": code_map.get(country, country),
         "fixed_eu27": code_map.get(country, country) in eu} for country in COUNTRIES
    ], [("code", pa.string()), ("canonical_country", pa.string()), ("fixed_eu27", pa.bool_())])
    airports = []
    identifiers = []
    points = {}
    if "airports.dat" in paths:
        with (root / "airports.dat").open(newline="", encoding="utf-8") as source:
            for n, row in enumerate(csv.reader(source), 1):
                key, name, city, country, iata, icao, latitude, longitude, *other = row
                identifier = f"openflights:{key}"
                lat, lon = float(latitude), float(longitude)
                airports.append({"airport_id": identifier, "name": name, "city": city,
                                 "country_name": country, "latitude": lat, "longitude": lon,
                                 "source_file_id": paths["airports.dat"], "source_row": n})
                for scheme, code in (("IATA", iata), ("ICAO", icao)):
                    if code in {"", r"\N"}:
                        continue
                    identifiers.append({"airport_id": identifier, "scheme": scheme, "code": code,
                                        "valid_from": None, "valid_to": None,
                                        "source_file_id": paths["airports.dat"]})
                points[identifier] = Point(lon, lat)
    strings = pa.string()
    table(con, "dim_airport", airports, [
        ("airport_id", strings), ("name", strings), ("city", strings), ("country_name", strings),
        ("latitude", pa.float64()), ("longitude", pa.float64()), ("source_file_id", strings),
        ("source_row", pa.int32()),
    ])
    table(con, "dim_airport_identifier", identifiers, [
        ("airport_id", strings), ("scheme", strings), ("code", strings), ("valid_from", pa.date32()),
        ("valid_to", pa.date32()), ("source_file_id", strings),
    ])
    con.execute("""CREATE OR REPLACE VIEW airport_icao_resolution AS
        SELECT code, CASE WHEN count(DISTINCT airport_id)=1 THEN min(airport_id) END AS airport_id,
               count(DISTINCT airport_id) AS candidates
        FROM dim_airport_identifier WHERE scheme='ICAO' AND regexp_full_match(code,'[A-Z]{4}')
          AND code <> 'ZZZZ' GROUP BY code""")
    lookup = dict(con.execute("SELECT code, airport_id FROM airport_icao_resolution").fetchall())
    boundaries = []
    geometries = []
    if "nuts2_boundaries.geojson" in paths:
        payload = json.loads((root / "nuts2_boundaries.geojson").read_text())
        vintage = "2021" if "_2021_" in payload.get("name", "") else "Unknown"
        for feature in payload["features"]:
            p = feature["properties"]
            geometry = shape(feature["geometry"])
            geometries.append(geometry)
            boundaries.append({"region_code": p["NUTS_ID"], "vintage": vintage,
                               "region_name": p.get("NUTS_NAME"), "level": p.get("LEVL_CODE"),
                               "country_code": p.get("CNTR_CODE"), "geometry_wkb": geometry.wkb,
                               "source_file_id": paths["nuts2_boundaries.geojson"]})
    table(con, "dim_region", boundaries, [
        ("region_code", strings), ("vintage", strings), ("region_name", strings), ("level", pa.int32()),
        ("country_code", strings), ("geometry_wkb", pa.binary()), ("source_file_id", strings),
    ])
    tree = STRtree(geometries)
    mappings = []
    lookup_path = "airport_to_nuts2_mapping.csv"
    if lookup_path in paths:
        with (root / lookup_path).open(newline="", encoding="utf-8") as source:
            for row in csv.DictReader(source):
                icao, region = row["airport_code"], row["nuts2_region"]
                airport = lookup.get(icao)
                matching = ([boundaries[i]["region_code"] for i in
                             tree.query(points[airport], predicate="covered_by")] if airport else [])
                status = ("Ambiguous Match" if len(matching) > 1 else "Exact Match" if matching == [region]
                          else "Unmapped")
                mappings.append({"airport_id": airport, "icao": icao, "declared_region": region,
                                 "region_code": region if status == "Exact Match" else None,
                                 "vintage": boundaries[0]["vintage"] if boundaries else "Unknown",
                                 "status": status, "matching_codes": sorted(matching),
                                 "source_file_id": paths[lookup_path]})
    table(con, "dim_airport_region_mapping", mappings, [
        ("airport_id", strings), ("icao", strings), ("declared_region", strings), ("region_code", strings),
        ("vintage", strings), ("status", strings), ("matching_codes", pa.list_(strings)),
        ("source_file_id", strings),
    ])
    con.execute("""CREATE OR REPLACE TABLE historical_region_crosswalk(
        source_code VARCHAR, source_vintage VARCHAR, target_code VARCHAR, target_vintage VARCHAR,
        allocation_weight DOUBLE, status VARCHAR, evidence_source VARCHAR)""")
