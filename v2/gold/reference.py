"""Parse official coverage evidence at the source airport-year grain."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
from xml.etree import ElementTree
from zipfile import ZipFile

COUNTRY = dict(zip(
    ("BELGIUM|BULGARIA|CZECHIA|DENMARK|GERMANY|ESTONIA|IRELAND|GREECE|SPAIN|FRANCE|"
     "CROATIA|ITALY|CYPRUS|LATVIA|LITHUANIA|LUXEMBOURG|HUNGARY|MALTA|NETHERLANDS|AUSTRIA|"
     "POLAND|PORTUGAL|ROMANIA|SLOVENIA|SLOVAKIA|FINLAND|SWEDEN|UNITED KINGDOM|ICELAND|NORWAY|"
     "SWITZERLAND|BOSNIA AND HERZEGOVINA|MONTENEGRO|NORTH MACEDONIA|SERBIA|TŪRKIYE").split("|"),
    "BE BG CZ DK DE EE IE EL ES FR HR IT CY LV LT LU HU MT NL AT PL PT RO SI SK FI SE UK IS NO CH BA ME MK RS TR".split(),
    strict=True,
))
ANNEX = "https://ec.europa.eu/eurostat/cache/metadata/Annexes/"
SOURCES = {
    "airport-categories.xls": ("avia_pa_esms_an_List_of_reporting_airports_TS.xls", "2003–2026 workbook"),
    "reporting-airports-2025.docx": ("avia_pa_esms_an_List_of_reporting_airports_25.docx", "2025 reference list"),
    "country-notes.doc": ("avia_pa_esms_an_Country_Specific_Notes_2026_05.doc", "2026-05-17"),
    "reference-year-link.pdf": ("avia_pa_esms_an_List_of_reporting_airports_for.pdf", "2008 document served by 2026 link"),
}
LICENSE = "https://ec.europa.eu/eurostat/help/copyright-notice"
WORD = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"


def category(raw):
    text = " ".join(str(raw).split())
    match = re.match(r"^([0-3])(?:\.0)?(?:\b|$)", text)
    # Derogations with superscripts, comma-separated variants and free-form notes all remain visible.
    total = bool(re.search(r"(?:^|[, ])T\s*\(", text))
    partial = bool(re.search(r"(?:^|[, ])P\s*\(", text))
    if total:
        obligation = "Derogation recorded"
    elif partial:
        obligation = "Partial derogation recorded"
    elif re.fullmatch(r"[23](?:\.0)?", text):
        obligation = "Required (A1/B1)"
    elif re.fullmatch(r"[01](?:\.0)?", text):
        obligation = "No A1/B1 category requirement"
    else:
        obligation = "Unknown obligation"
    return (match[1] if match else None), obligation, text if total or partial else None


def workbook(path):
    import xlrd

    sheet = xlrd.open_workbook(path).sheet_by_name("Airport categories")
    nation, columns = None, {}
    output = []
    for row in range(13, sheet.nrows):
        cells = sheet.row_values(row)
        first = str(cells[0]).strip().strip("* ")
        if first in COUNTRY:
            nation, columns = COUNTRY[first], {}
        if str(cells[2]).strip() in {"2003", "2003.0"}:
            columns = {}
            for i, value in enumerate(cells[2:], 2):
                match = re.fullmatch(r"(20[0-9][0-9])(?:\.0|\*)?", str(value).strip())
                if match:
                    columns[i] = int(match[1])
            if not nation or tuple(columns.values()) != tuple(range(2003,2021 if nation=="UK" else 2027)):
                raise ValueError(f"Unverified workbook country/year grid at row {row+1}")
        if not columns or not re.fullmatch("[A-Z]{4}", first) or not cells[1]:
            continue
        for col, year in columns.items():
            raw = cells[col]
            if str(raw).strip():
                output.append(entry(nation, first, year, raw, "airport-categories.xls", f"Airport categories R{row+1}C{col+1}"))
    return output


def entry(country, icao, year, raw, source, pointer):
    cat, obligation, derogation = category(raw)
    return {"reporting_country": country, "icao": icao, "year": year, "category": cat,
            "obligation": obligation, "derogation": derogation, "raw": str(raw),
            "source": source, "pointer": pointer, "valid_from_year": year, "valid_to_year": year}


def annual_list(path, historical):
    countries = defaultdict(set)
    for row in historical:
        countries[row["icao"]].add(row["reporting_country"])
    with ZipFile(path) as archive:
        xml = ElementTree.fromstring(archive.read("word/document.xml"))
    tables = list(xml.iter(WORD+"tbl"))
    output = []
    def text(node):
        return " ".join(" ".join(n.text or "" for n in node.iter(WORD+"t")).split())
    for i, table in enumerate(tables, 1):
        for j, row in enumerate(table.findall(WORD+"tr"), 1):
            cells = [text(x) for x in row.findall(WORD+"tc")]
            if len(cells) >= 3 and re.fullmatch("[A-Z]{4}", cells[0]) and cells[0] in countries:
                candidates = countries[cells[0]]
                if len(candidates)==1:
                    output.append(entry(next(iter(candidates)), cells[0], 2025, cells[-1],
                                        "reporting-airports-2025.docx", f"table {i} row {j}"))
    return output


def extract(directory, downloaded):
    history = workbook(directory/"airport-categories.xls")
    records = history + (annual_list(directory/"reporting-airports-2025.docx", history)
                         if (directory/"reporting-airports-2025.docx").exists() else [])
    files = []
    for name,(url,version) in SOURCES.items():
        path=directory/name
        if path.is_file():
            files.append({"file":name,"source_url":ANNEX+url,"downloaded_on":downloaded,"version":version,
                          "sha256":hashlib.sha256(path.read_bytes()).hexdigest(),"license_url":LICENSE,
                          "reuse_note":"Attribute Eurostat, identify transformations and review third-party and country exceptions."})
    out={"status":"Verified source transcription; coverage completeness unresolved",
         "applicable_years":[2003,2026],"files":files,"records":records}
    (directory/"reporting-evidence.json").write_text(json.dumps(out,ensure_ascii=False,indent=2)+"\n")
    print(f"{len(history)} historical cells and {len(records)-len(history)} 2025 corroboration cells")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory",type=Path)
    p.add_argument("--downloaded-on",required=True)
    a=p.parse_args()
    extract(a.directory,a.downloaded_on)
