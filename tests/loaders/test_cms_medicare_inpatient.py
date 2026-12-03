import pytest

from loaders.sources import cms_medicare_inpatient as inpatient


def _entry(title, modified, *urls):
    return {"title": title, "modified": modified, "distribution": [{"downloadURL": u} for u in urls]}


def test_files_reads_the_year_from_the_file_name_and_keeps_the_newest():
    catalogue = {"dataset": [
        _entry("Medicare Inpatient Hospitals - by Provider and Service : 2013-12-31", "2023-05-10",
               "https://x/MUP_IHP_RY23_P03_V10_DY13_PRVSVC.CSV", "https://x/api/data"),
        _entry("Medicare Inpatient Hospitals - by Provider and Service : 2022-12-01", "2024-06-04",
               "https://x/MUP_INP_RY24_P03_V10_DY22_PrvSvc.CSV"),
        _entry("Medicare Inpatient Hospitals - by Provider and Service : 2022-12-31", "2025-01-01",
               "https://x/MUP_INP_RY25_P03_V10_DY22_PrvSvc.CSV"),
        _entry("Medicare Inpatient Hospitals - by Provider : 2013-12-02", "2024-06-04",
               "https://x/MUP_INP_RY24_P04_V10_DY13_Prv.CSV"),
    ]}
    services = inpatient.files(catalogue, inpatient.SERVICE_TITLE)
    assert services == {2013: ("https://x/MUP_IHP_RY23_P03_V10_DY13_PRVSVC.CSV", "2023-05-10"),
                        2022: ("https://x/MUP_INP_RY25_P03_V10_DY22_PrvSvc.CSV", "2025-01-01")}
    providers = inpatient.files(catalogue, inpatient.PROVIDER_TITLE)
    assert list(providers) == [2013]


def test_check_years_refuses_a_gap():
    with pytest.raises(ValueError, match=r"\[2014\]"):
        inpatient.check_years({2013: ("a", ""), 2015: ("b", "")}, "t")


def test_read_picks_columns_by_name_whatever_their_order(tmp_path):
    path = tmp_path / "f.csv"
    path.write_text(
        "Rndrng_Prvdr_CCN,Rndrng_Prvdr_Org_Name,Rndrng_Prvdr_St,Rndrng_Prvdr_City,Rndrng_Prvdr_State_Abrvtn,DRG_Cd,"
        "DRG_Desc,Tot_Dschrgs,Avg_Submtd_Cvrd_Chrg,Avg_Tot_Pymt_Amt,Avg_Mdcr_Pymt_Amt\n"
        "010001,Southeast Health,1 Road,Dothan,AL,291,HEART FAILURE AND SHOCK WITH MCC,40,50000.5,12000,10000.25\n"
    )
    rows = inpatient.read(path, 2023, inpatient.SERVICE_COLUMNS, table="t")
    assert rows == [["2023", "010001", "Southeast Health", "Dothan", "AL", "291", "HEART FAILURE AND SHOCK WITH MCC",
                     "40", "50000.5", "12000", "10000.25"]]


def test_read_refuses_a_missing_column_and_a_bad_number(tmp_path):
    path = tmp_path / "f.csv"
    path.write_text("Rndrng_Prvdr_CCN,DRG_Cd\n010001,291\n")
    with pytest.raises(ValueError, match="no longer has the columns"):
        inpatient.read(path, 2023, inpatient.SERVICE_COLUMNS, table="t")
    path.write_text(
        "Rndrng_Prvdr_CCN,Rndrng_Prvdr_Org_Name,Rndrng_Prvdr_City,Rndrng_Prvdr_State_Abrvtn,DRG_Cd,DRG_Desc,"
        "Tot_Dschrgs,Avg_Submtd_Cvrd_Chrg,Avg_Tot_Pymt_Amt,Avg_Mdcr_Pymt_Amt\n"
        "010001,A,B,AL,291,D,many,1,2,3\n"
    )
    with pytest.raises(ValueError, match="not a number"):
        inpatient.read(path, 2023, inpatient.SERVICE_COLUMNS, table="t")


PROVIDER_HEADER = ("Rndrng_Prvdr_CCN,Rndrng_Prvdr_Org_Name,Rndrng_Prvdr_City,Rndrng_Prvdr_State_Abrvtn,Tot_Benes,Tot_Dschrgs,"
                   "Tot_Cvrd_Days,Tot_Days,Tot_Submtd_Cvrd_Chrg,Tot_Pymt_Amt,Tot_Mdcr_Pymt_Amt,Bene_Avg_Age,Bene_Avg_Risk_Scre\n")


def test_read_allows_a_few_suppressed_hospital_totals(tmp_path):
    path = tmp_path / "f.csv"
    rows = [f"{i:06d},A,B,AL,30,40,100,110,1000,500,400,75,1.2\n" for i in range(150)]
    path.write_text(PROVIDER_HEADER + "".join(rows) + "999999,A,B,AL,,11,,,,,,,\n")
    out = inpatient.read(path, 2013, inpatient.PROVIDER_COLUMNS, table="t")
    assert len(out) == 151 and out[-1][11] == ""


def test_read_refuses_many_hospitals_without_a_payment_or_a_blank_discharge_count(tmp_path):
    path = tmp_path / "f.csv"
    path.write_text(PROVIDER_HEADER + "010001,A,B,AL,30,40,100,110,1000,500,,75,1.2\n")
    with pytest.raises(ValueError, match="no Medicare payment"):
        inpatient.read(path, 2023, inpatient.PROVIDER_COLUMNS, table="t")
    path.write_text(PROVIDER_HEADER + "010001,A,B,AL,30,,100,110,1000,500,400,75,1.2\n")
    with pytest.raises(ValueError, match="tot_dschrgs is blank"):
        inpatient.read(path, 2023, inpatient.PROVIDER_COLUMNS, table="t")
