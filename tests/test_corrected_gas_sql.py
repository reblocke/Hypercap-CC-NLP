"""Opt-in BigQuery execution of the notebook query on synthetic tables only.

Exercise LAB specimen identity, typed ICU sites, ambiguity and exact elapsed time,
then verify full-stay nested threshold flags against hand-calculated admissions.
"""
import ast
import json
import os
import re
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]


def fixture_gas_query():
    notebook = (ROOT / "MIMICIV_hypercap_EXT_cohort.qmd").read_text()
    raw = notebook.split('SQL["co2_thresholds_sql"] = ', 1)[1].split('\n"""', 1)[0] + '\n"""'
    manifest = json.loads((ROOT / "specs/blood_gas_itemids.json").read_text())
    params = dict(PHYS="mock", ED="ed", HOSP="hosp", ICU="icu", LAB_BLOOD_FLUID_SQL_LIST="'blood'")
    for domain in ("lab", "icu"):
        for kind in ("pco2", "pco2_abg", "pco2_vbg", "pco2_unknown", "ph", "ph_abg", "ph_vbg", "specimen_type"):
            name = kind.replace("specimen_type", "specimen")
            values = manifest[domain].get(f"{kind}_itemids", [])
            params[f"{domain}_{name}_SQL_ARRAY".upper()] = f"ARRAY<INT64>{values}"
    query = eval(compile(ast.parse(raw, mode="eval"), "qualifying gas SQL", "eval"), {}, params)
    return re.sub(r"`mock\.\w+\.(\w+)`", r"\1", query)


@pytest.mark.skipif(os.environ.get("HYPERCAP_TEST_BIGQUERY") != "1", reason="requires authorized BigQuery engine")
def test_production_qualifying_gas_sql_on_synthetic_tables():
    from dotenv import dotenv_values
    from google.cloud import bigquery

    # Offsets are microseconds relative to the first ED anchor. No real tables or identifiers.
    inputs = """
    CREATE TEMP FUNCTION t(us INT64) AS (TIMESTAMP_MICROS(1700000000000000 + us));
    CREATE TEMP TABLE admissions AS
      SELECT id AS hadm_id, t(0) AS admittime, t(200000000000) AS dischtime
      FROM UNNEST(GENERATE_ARRAY(1, 17)) id;
    CREATE TEMP TABLE edstays AS SELECT hadm_id, admittime AS intime FROM admissions;
    CREATE TEMP TABLE icustays AS SELECT hadm_id, hadm_id AS stay_id FROM admissions;
    CREATE TEMP TABLE d_items AS SELECT itemid, '' AS label FROM UNNEST([220235,226062]) itemid;
    CREATE TEMP TABLE d_labitems AS SELECT itemid, 'blood' AS fluid FROM UNNEST([50818,50820]) itemid;
    CREATE TEMP TABLE chartevents AS
      SELECT id AS stay_id, t(us) AS charttime, itemid, val AS valuenum, CAST(val AS STRING) AS value, unit AS valueuom
      FROM UNNEST(ARRAY<STRUCT<id INT64, us INT64, itemid INT64, val FLOAT64, unit STRING>>[
        (1,0,220235,45,'mmHg'),(1,0,223830,7.10,''),(1,0,220274,7.4,''),
        (1,100000000000,220235,55,'mmHg'),(2,0,226062,55,'mmHg'),(2,0,220274,7.28,''),
        (3,0,220235,50,'mmHg'),(3,0,220274,7.11,''),(3,0,999999,7.13,''),
        (4,0,226062,60,'mmHg'),(4,600000000,220274,7.30,''),
        (5,0,226062,50,'mmHg'),(5,600000001,220274,7.31,''),
        (6,0,220235,46,'mmHg'),(6,0,223830,7.11,''),(6,0,223830,7.25,''),
        (7,0,220235,46,'mmHg'),(7,0,223830,7.20,''),(7,0,223830,7.20,''),
        (8,0,226062,50,'mmHg'),(8,0,220274,7.81,''),(8,-1,226062,88,'mmHg'),
        (8,200000000001,226062,99,'mmHg'),(9,0,220235,42,'mmHg'),(9,1,220235,46,'mmHg'),
        (9,200000000000,220235,8,'kPa'),(10,0,220235,44.9,'mmHg'),
        (13,0,220235,46,'mmHg'),(13,0,223830,7.25,''),
        (15,600000000,220235,45,'mmHg'),(15,0,223830,7.1,''),
        (16,600000001,220235,45,'mmHg'),(16,0,223830,7.1,'')
      ]);
    CREATE TEMP TABLE labevents AS
      SELECT id AS hadm_id, specimen_id, t(us) AS charttime, itemid, val AS valuenum, txt AS value, 'mmHg' AS valueuom
      FROM UNNEST(ARRAY<STRUCT<id INT64, specimen_id INT64, us INT64, itemid INT64, val FLOAT64, txt STRING>>[
        (11,1,0,50818,55,NULL),(11,1,0,50820,7.19,NULL),(11,2,0,50820,7.4,NULL),
        (12,3,0,50818,60,NULL),(12,3,600000001,50820,7.3,NULL),
        (13,4,0,50818,46,NULL),(13,4,0,52033,NULL,'arterial'),(13,4,0,50820,7.35,NULL),
        (13,5,1,50818,59,NULL),(14,6,0,50818,49.9,NULL)
      ]);
    """
    client = bigquery.Client(project=os.environ.get("WORK_PROJECT") or dotenv_values(ROOT / ".env")["WORK_PROJECT"])
    rows = {r.hadm_id: dict(r) for r in client.query(inputs + fixture_gas_query()).result()}
    expected = {
        1: (7.10, 1, 1), 2: (7.28, 1, 0), 3: (None, 1, 0), 4: (7.30, 1, 1),
        5: (None, 0, 0), 6: (None, 0, 0), 7: (7.20, 0, 0), 8: (None, 0, 0),
        9: (None, 1, 1), 11: (7.19, 1, 0), 12: (None, 1, 1), 13: (7.35, 1, 0),
        15: (7.1, 0, 0), 16: (None, 0, 0),
    }
    assert rows.keys() == expected.keys()
    assert {k: r["qualifying_ph"] for k, r in rows.items()} == {k: v[0] for k, v in expected.items()}
    assert {k: (r["pco2_threshold_50_55"], r["pco2_threshold_55_60"]) for k, r in rows.items()} == {
        k: v[1:] for k, v in expected.items()
    }
    assert rows[9]["qualifying_pco2_mmhg"] == 46
    assert rows[13]["qualifying_source_branch"] == "LAB" and rows[13]["unknown_hypercap_threshold"] == 1
