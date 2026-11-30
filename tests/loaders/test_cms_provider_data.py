import csv

import pytest

from loaders.registry import load_sources
from loaders.sources import cms_provider_data as cms


def _entry(urls=("https://data.cms.gov/provider-data/sites/default/files/resources/abc_1/Hospital_General_Information.csv",),
           modified="2026-10-26"):
    return {"modified": modified, "distribution": [{"identifier": "x", "data": {"downloadURL": url}} for url in urls]}


def _tidy(tmp_path, text, **kwargs):
    source, target = tmp_path / "in.csv", tmp_path / "out.csv"
    source.write_text(text, encoding="utf-8-sig")
    options = {"table": "t", "required": ["facility_id"], "minimum_rows": 1, **kwargs}
    schema, rows = cms.tidy(source, target, **options)
    return schema, rows, list(csv.reader(target.open(encoding="utf-8")))


def test_snake_turns_a_heading_into_a_column_name():
    assert cms.snake("Facility ID") == "facility_id"
    assert cms.snake("City/Town") == "city_town"
    assert cms.snake(" Count of Facility MORT Measures ") == "count_of_facility_mort_measures"


def test_release_reads_the_file_address_and_names_the_edition():
    url, edition = cms.release(_entry(), dataset_id="xubh-q36u")
    assert url.endswith("/Hospital_General_Information.csv")
    assert edition == "2026-10-26 (Hospital_General_Information.csv)"


def test_release_refuses_an_entry_without_exactly_one_csv():
    with pytest.raises(ValueError, match="expected one CSV"):
        cms.release(_entry(urls=()), dataset_id="xubh-q36u")
    with pytest.raises(ValueError, match="expected one CSV"):
        cms.release(_entry(urls=("https://x/a.csv", "https://x/b.csv")), dataset_id="xubh-q36u")


def test_release_refuses_an_entry_without_a_modified_date():
    with pytest.raises(ValueError, match="no modified date"):
        cms.release(_entry(modified=None), dataset_id="xubh-q36u")


def test_tidy_drops_the_header_and_keeps_every_column_as_text(tmp_path):
    schema, rows, written = _tidy(tmp_path, 'Facility ID,Facility Name,Score\n010001,"SOUTHEAST HEALTH, DOTHAN",Not Available\n\n010005,MARSHALL, 4.5 \n')
    assert schema == [("facility_id", "STRING"), ("facility_name", "STRING"), ("score", "STRING")]
    assert rows == 2
    assert written == [["010001", "SOUTHEAST HEALTH, DOTHAN", "Not Available"], ["010005", "MARSHALL", "4.5"]]


def test_tidy_refuses_a_file_missing_a_column_the_models_read(tmp_path):
    with pytest.raises(ValueError, match="no longer has the columns \\['score'\\]"):
        _tidy(tmp_path, "Facility ID\n010001\n", required=["facility_id", "score"])


def test_tidy_refuses_two_columns_with_the_same_name(tmp_path):
    with pytest.raises(ValueError, match="repeated column names"):
        _tidy(tmp_path, "Facility ID,Facility-ID\n010001,010001\n")


def test_tidy_refuses_a_row_of_the_wrong_width(tmp_path):
    with pytest.raises(ValueError, match="row 1 has 1 cells"):
        _tidy(tmp_path, "Facility ID,Score\n010001\n")


def test_tidy_refuses_a_truncated_file(tmp_path):
    with pytest.raises(ValueError, match="looks truncated"):
        _tidy(tmp_path, "Facility ID\n010001\n", minimum_rows=5)


def test_every_source_in_the_registry_has_a_loader_with_an_edition_and_a_load():
    import importlib

    for source in load_sources():
        module = importlib.import_module(source.module)
        assert callable(module.edition) and callable(module.load), source.id
