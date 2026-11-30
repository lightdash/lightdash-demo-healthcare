import pytest

from loaders.sources import cms_readmission_penalties as penalties

CONDITION_NAMES = ["AMI", "COPD", "HF", "pneumonia", "CABG", "THA/TKA"]


def _header(conditions=CONDITION_NAMES, hospital=("  Payment adjustment factor ", "Payment reduction percentage",
                                                   "Dual proportion", "Peer group assignment", "Neutrality modifier ")):
    cells = ["Hospital CCN", *hospital]
    for name in conditions:
        cells += [f"Number of eligible discharges for {name}", f"ERR for {name}", f"Peer group median ERR for {name}",
                  f"Penalty indicator for {name}", f"DRG payment ratio for {name}"]
    return tuple(cells)


def _row(ccn, factor=0.9988, conditions=CONDITION_NAMES):
    cells = [ccn, factor, 0.0012, 0.1819, 2, 0.9627]
    for _ in conditions:
        cells += [273, 0.937, 0.9964, "N", 0.0273]
    return tuple(cells)


def _sheets(rows, year=2026, header=None):
    return {"Variable Description": [("Variable Name",)], f"FR FY {year}": [("FY title",), header or _header(), *rows],
            f"FR FY {year} Case Info": [("Hospital CCN",)]}


def _many(count=penalties.MINIMUM_HOSPITALS, **kwargs):
    return [_row(f"{n:06d}", **kwargs) for n in range(1, count + 1)]


def test_read_results_makes_a_hospital_row_and_a_row_per_condition():
    hospitals, measures = penalties.read_results(_sheets(_many()), year=2026)
    assert hospitals[0] == [2026, "000001", "0.9988", "0.1819", "2", "0.9627"]
    assert measures[0] == [2026, "000001", "AMI", "273", "0.937", "0.9964", "N", "0.0273"]
    assert [m[2] for m in measures[:6]] == ["AMI", "COPD", "HF", "PN", "CABG", "HIP-KNEE"]
    assert len(measures) == 6 * len(hospitals)


def test_read_results_pads_a_hospital_number_that_lost_its_leading_zero():
    rows = [_row(10001), *_many()[1:]]
    assert penalties.read_results(_sheets(rows), year=2026)[0][0][1] == "010001"


def test_read_results_blanks_the_dot_cms_uses_for_no_cases():
    row = list(_row("000001"))
    row[6:11] = [".", ".", 1.0008, "N", "."]
    _, measures = penalties.read_results(_sheets([tuple(row), *_many()[1:]]), year=2026)
    assert measures[0] == [2026, "000001", "AMI", "", "", "1.0008", "N", ""]


def test_read_results_reads_a_year_with_a_condition_left_out():
    five = [name for name in CONDITION_NAMES if name != "pneumonia"]
    _, measures = penalties.read_results(_sheets(_many(conditions=five), header=_header(five)), year=2026)
    assert {m[2] for m in measures} == {"AMI", "COPD", "HF", "CABG", "HIP-KNEE"}


def test_read_results_reads_the_older_capitalised_headings_without_a_percentage_column():
    header = tuple(cell.title() if cell != "Hospital CCN" else cell
                   for cell in _header(hospital=("Payment adjustment factor", "Dual proportion", "Peer group assignment", "Neutrality modifier")))
    rows = [tuple(c for i, c in enumerate(row) if i != 2) for row in _many()]
    hospitals, _ = penalties.read_results(_sheets(rows, header=header), year=2026)
    assert hospitals[0] == [2026, "000001", "0.9988", "0.1819", "2", "0.9627"]


def test_read_results_refuses_a_factor_outside_the_legal_range():
    with pytest.raises(ValueError, match="not between 0.97 and 1"):
        penalties.read_results(_sheets([_row("000001", factor=0.95), *_many()[1:]]), year=2026)


def test_read_results_stops_at_the_end_of_worksheet_row():
    rows = [*_many(), ("End of worksheet",), ("A note CMS adds below the table",)]
    assert len(penalties.read_results(_sheets(rows), year=2026)[0]) == penalties.MINIMUM_HOSPITALS


def test_read_results_refuses_a_row_that_is_not_a_hospital():
    with pytest.raises(ValueError, match="not a six-character hospital number"):
        penalties.read_results(_sheets([*_many(), ("Total",)]), year=2026)


def test_read_results_refuses_a_short_file():
    with pytest.raises(ValueError, match="only 10 hospitals"):
        penalties.read_results(_sheets(_many(10)), year=2026)


def test_read_results_refuses_a_hospital_listed_twice():
    with pytest.raises(ValueError, match="repeated key"):
        penalties.read_results(_sheets([*_many(), _row("000001")]), year=2026)


def test_read_results_refuses_a_workbook_without_the_years_sheet():
    with pytest.raises(ValueError, match="expected one sheet named 'FR FY 2027'"):
        penalties.read_results(_sheets(_many()), year=2027)


def test_read_results_refuses_a_sheet_missing_a_hospital_column():
    header = tuple("Something else" if cell == "Dual proportion" else cell for cell in _header())
    with pytest.raises(ValueError, match="dual proportion"):
        penalties.read_results(_sheets(_many(), header=header), year=2026)


def test_find_link_reads_the_supplemental_file_and_ignores_table_15():
    page = ('<a href="/files/zip/fy-2028-hospital-readmissions-reduction-program-payment-adjustment-factors.zip">Table 15</a>'
            '<a href="/files/zip/fy-2028-hospital-readmissions-reduction-program-supplemental-data-file.zip">Supplemental</a>')
    assert penalties.find_link(page) == "https://www.cms.gov/files/zip/fy-2028-hospital-readmissions-reduction-program-supplemental-data-file.zip"
    assert penalties.find_link("<a href='/somewhere'>nothing yet</a>") is None


def test_the_fixed_list_runs_without_a_gap():
    assert sorted(penalties.FILES) == list(range(2019, 2028))
