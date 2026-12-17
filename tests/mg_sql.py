from tests.sql_helpers import DBT, render_sql

MG = DBT / "models/mg/2020"
COMMON = ["cvegeo", "cve_mun", "cve_loc", "cve_ageb", "cve_mza"]
COLUMNS = {
    "fm": [
        *COMMON,
        "cvevial",
        "cveseg",
        "cveft",
        "nomvial",
        "tipovial",
        "cvevial1",
        "cveseg1",
        "cveref1",
        "tipovr1",
        "nomref1",
        "cvevial2",
        "cveseg2",
        "cveref2",
        "tipovr2",
        "nomref2",
        "cvevial3",
        "cveseg3",
        "cveref3",
        "tipovr3",
        "nomref3",
        "geometry",
    ],
    "sip": [
        *COMMON,
        "condicion",
        "geografico",
        "nomserv",
        "tipo",
        "cve_serv",
        "ambito",
        "geometry",
    ],
}
INTEGERS = {"cveft", "cveref1", "cveref2", "cveref3", "cve_serv"}


def sql_type(name: str) -> str:
    if name == "geometry":
        return "geometry"
    return "integer" if name in INTEGERS else "text"


def public_columns(layer: str) -> list[str]:
    return ["cvegeo", *COLUMNS[layer][len(COMMON) :]]


def model_sql(layer: str) -> str:
    template = (MG / layer / f"mg_2020_{layer}.sql").read_text()
    # Index configuration is checked separately.
    return render_sql(template.split("}}", 1)[1])
