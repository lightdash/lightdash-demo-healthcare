import pytest

from loaders.sources import (
    census_counties,
    census_sahie,
    census_saipe,
    cdc_places,
    chr_rankings,
    cms_clinicians,
    cms_geographic_variation,
    usda_ers_county,
)


def _saipe_line(state, county, poverty, pct, income, name, abbr):
    line = [" "] * census_saipe.WIDTH
    line[0:2] = state
    line[3:6] = county.rjust(3)
    for (start, end), value in ((census_saipe.FIELDS["people_in_poverty"], poverty), (census_saipe.FIELDS["poverty_pct"], pct),
                                (census_saipe.FIELDS["median_household_income"], income)):
        line[start:end] = value.rjust(end - start)
    line[193:193 + len(name)] = name
    line[239:241] = abbr
    return "".join(line)


def test_saipe_reads_the_fixed_width_layout_and_blanks_dots(monkeypatch):
    monkeypatch.setattr(census_saipe, "MINIMUM_COUNTIES", 2)
    text = "\n".join([
        _saipe_line("01", "0", "700000", "15.6", "62000", "Alabama", "AL"),
        _saipe_line("01", "1", "6000", "10.7", "69000", "Autauga County", "AL"),
        _saipe_line("15", "5", ".", ".", ".", "Kalawao County", "HI"),
    ])
    rows = census_saipe.parse(text, 2024)
    assert rows[0][:6] == [2024, "01", "000", "01000", "Alabama", "AL"]
    assert rows[1][3] == "01001" and rows[1][6] == "6000" and rows[1][7] == "10.7" and rows[1][-1] == "69000"
    assert rows[2][6:] == ["", "", "", "", ""]


def test_saipe_refuses_a_line_of_the_wrong_width():
    with pytest.raises(ValueError, match="characters wide"):
        census_saipe.parse("01 001 short", 2024)


SAHIE = """Small Area Health Insurance Estimates
layout notes,
year,version,statefips,countyfips,geocat,agecat,racecat,sexcat,iprcat,NIPR,nipr_moe,NUI,nui_moe,NIC,nic_moe,PCTUI,pctui_moe,PCTIC,pctic_moe,PCTELIG,pctelig_moe,PCTLIIC,pctliic_moe,state_name,county_name
2023,,01,001,50,0,0,0,0,50000,10,4000,300,46000,300,8.0,0.6,92.0,0.6,,,,,Alabama,Autauga County
2023,,01,001,50,1,0,0,0,40000,10,3500,300,36500,300,8.7,0.7,91.3,0.7,,,,,Alabama,Autauga County
2023,,01,001,50,0,1,0,0,30000,10,2000,300,28000,300,6.6,0.6,93.4,0.6,,,,,Alabama,Autauga County
2023,,15,005,50,0,0,0,0,.,.,.,.,.,.,.,.,.,.,,,,,Hawaii,Kalawao County
"""


def test_sahie_keeps_all_races_sexes_and_incomes_for_each_age(monkeypatch):
    monkeypatch.setattr(census_sahie, "MINIMUM_COUNTIES", 2)
    rows = census_sahie.parse(SAHIE, 2023)
    assert [(row[3], row[5]) for row in rows] == [("01001", "0"), ("01001", "1"), ("15005", "0")]
    assert rows[0][4] == "County" and rows[0][6] == "Under 65" and rows[0][7] == "50000" and rows[0][11] == "8.0"
    assert rows[2][7:14] == ["", "", "", "", "", "", ""]


def test_sahie_needs_the_header_line():
    with pytest.raises(ValueError, match="header"):
        census_sahie.parse("nothing here\n", 2023)


def test_ers_finds_one_link_per_file_and_reads_long_rows():
    page = ('<a href="/media/5491/unemployment-and-median-household-income-for-the-united-states-states-and-counties-2000-23.csv?v=1">x</a>'
            '<a href="/media/5492/educational-attainment-for-adults-age-25-and-older-for-the-united-states-states-and-counties-1970-2023.csv?v=2">y</a>')
    found = usda_ers_county.links(page)
    assert found["ers_unemployment"].startswith("https://www.ers.usda.gov/media/5491/")
    rows = usda_ers_county.parse('FIPS_Code,State,Area_Name,Attribute,Value\n1001,AL,Autauga County,Unemployment_rate_2023,"2.7"\n'
                                 '1001,AL,Autauga County,Median_Household_Income_2022,"68,315"\n', "ers_unemployment")
    assert rows[0] == ["01001", "AL", "Autauga County", "Unemployment_rate_2023", "2.7"]
    assert rows[1][4] == "68315"


def test_ers_decodes_windows_text():
    assert usda_ers_county._decode("Do\xf1a Ana".encode("cp1252")) == "Do\xf1a Ana"


def test_places_picks_the_newest_county_releases():
    results = [
        {"resource": {"id": "aaaa-1111", "name": "PLACES: Local Data for Better Health, County Data 2024 release", "data_updated_at": "a"}},
        {"resource": {"id": "bbbb-2222", "name": "PLACES: Local Data for Better Health, County Data, 2025 release", "data_updated_at": "b"}},
        {"resource": {"id": "cccc-3333", "name": "PLACES: Local Data for Better Health, Place Data 2025 release"}},
        {"resource": {"id": "dddd-4444", "name": "PLACES: Local Data for Better Health, County Data 2023 release"}},
    ]
    assert cdc_places.newest(results, 2) == [("bbbb-2222", 2025, "b"), ("aaaa-1111", 2024, "a")]


def test_places_tags_rows_with_their_release():
    header = ",".join(cdc_places.COLUMNS.values())
    row = "2023,AL,Alabama,Autauga,01001,Health Outcomes,COPD,COPD among adults,CrdPrv,Crude prevalence,7.5,6.9,8.1,59759,45000"
    rows = cdc_places.parse(f"{header}\n{row}\n", 2025)
    assert rows[0][0] == 2025 and rows[0][5] == "01001" and rows[0][11] == "7.5"


def test_counties_add_connecticut_planning_regions_once():
    counties = census_counties.parse_counties("STATE|STATEFP|COUNTYFP|COUNTYNS|COUNTYNAME|CLASSFP|FUNCSTAT\n"
                                              "CT|09|001|00212794|Fairfield County|H4|N\n")
    gazetteer = ("USPS\tGEOID\tANSICODE\tNAME\n"
                 "CT\t09001\t1\tFairfield County\nCT\t09110\t2\tCapitol Planning Region\n")
    added = census_counties.parse_gazetteer(gazetteer, {row[0] for row in counties})
    assert counties == [["09001", "CT", "09", "001", "Fairfield County", "2020"]]
    assert added == [["09110", "CT", "09", "110", "Capitol Planning Region", "2024"]]


def test_connecticut_towns_lose_the_word_town():
    text = ("USPS\tGEOID\tANSICODE\tNAME\n"
            "CT\t0911001080\t1\tAndover town\nCT\t0911000000\t2\tCounty subdivisions not defined\nMA\t2500100000\t3\tBarnstable Town city\n")
    assert census_counties.parse_ct_towns(text) == [["Andover", "09110"]]


def test_zcta_pairs_skip_land_outside_any_zip_code():
    text = ("OID_ZCTA5_20|GEOID_ZCTA5_20|NAMELSAD_ZCTA5_20|AREALAND_ZCTA5_20|AREAWATR_ZCTA5_20|MTFCC_ZCTA5_20|CLASSFP_ZCTA5_20|FUNCSTAT_ZCTA5_20|"
            "OID_COUNTY_20|GEOID_COUNTY_20|NAMELSAD_COUNTY_20|AREALAND_COUNTY_20|AREAWATR_COUNTY_20|MTFCC_COUNTY_20|CLASSFP_COUNTY_20|"
            "FUNCSTAT_COUNTY_20|AREALAND_PART|AREAWATR_PART\n"
            "1|36003|ZCTA5 36003|1|0|G6350|B5|S|2|01001|Autauga County|1|0|G4020|H1|A|250|0\n"
            "||||||||2|01001|Autauga County|1|0|G4020|H1|A|10|0\n")
    assert census_counties.parse_zctas(text) == [["36003", "01001", 250]]


def test_clinicians_count_each_clinician_once_per_zip_and_specialty():
    lines = ["NPI,Ind_PAC_ID,pri_spec,State,ZIP Code",
             "1,a,FAMILY PRACTICE,AL,360031234", "1,a,FAMILY PRACTICE,AL,36003", "2,b,FAMILY PRACTICE,AL,36003",
             "1,a,FAMILY PRACTICE,AL,36067", "3,c,PSYCHIATRY,AL,bad"]
    rows, clinicians = cms_clinicians.count(lines)
    assert rows == [["36003", "AL", "FAMILY PRACTICE", 2], ["36067", "AL", "FAMILY PRACTICE", 1]]
    assert clinicians == 2


def test_clinicians_need_their_columns():
    with pytest.raises(ValueError, match="columns"):
        cms_clinicians.count(["NPI,State"])


def test_geographic_variation_takes_the_newest_csv():
    catalogue = {"dataset": [
        {"title": cms_geographic_variation.TITLE, "modified": "2025-01-01",
         "distribution": [{"downloadURL": "https://x/old.csv"}, {"downloadURL": "https://x/api"}]},
        {"title": cms_geographic_variation.TITLE, "modified": "2026-03-01", "distribution": [{"downloadURL": "https://x/new.csv"}]},
        {"title": "Something else", "modified": "2027-01-01", "distribution": [{"downloadURL": "https://x/other.csv"}]},
    ]}
    assert cms_geographic_variation.release(catalogue) == "https://x/new.csv"


CHR_NAMES = "State FIPS Code,County FIPS Code,5-digit FIPS Code,State Abbreviation,Name,Release Year,{measures}"
CHR_CODES = "statecode,countycode,fipscode,state,county,year,{codes}"


def _chr_file(rows):
    names = ["Premature Death raw value", "Premature Death numerator", "Adult Smoking raw value", "Life Expectancy raw value",
             "Preventable Hospital Stays raw value", "Primary Care Physicians raw value", "Dentists raw value", "Mental Health Providers raw value"]
    codes = ["v001_rawvalue", "v001_numerator", "v009_rawvalue", "v147_rawvalue", "v005_rawvalue", "v004_rawvalue", "v088_rawvalue", "v062_rawvalue"]
    return "\n".join([CHR_NAMES.format(measures=",".join(names)), CHR_CODES.format(codes=",".join(codes)), *rows]) + "\n"


def test_chr_keeps_measures_not_covered_elsewhere_and_writes_out_exponents(monkeypatch):
    monkeypatch.setattr(chr_rankings, "MINIMUM_COUNTIES", 1)
    rows = chr_rankings.parse(_chr_file(["01,001,01001,AL,Autauga County,2025,9000,500,0.15,75.1,3000,2.3282051E-4,,0.001"]))
    by_code = {row[4]: row for row in rows}
    assert "v009" not in by_code  # Adult Smoking comes from CDC PLACES
    assert "v088" not in by_code  # blank values are left out
    assert by_code["v001"][6:8] == ["9000", "500"]
    assert by_code["v004"][6] == "0.00023282051"


def test_chr_needs_its_key_measures():
    text = "a,b,c,d,e,f,Adult Smoking raw value\nstatecode,countycode,fipscode,state,county,year,v009_rawvalue\n01,001,01001,AL,X,2025,0.1\n"
    with pytest.raises(ValueError, match="measures missing"):
        chr_rankings.parse(text)


def test_chr_finds_the_newest_analytic_file():
    page = ('href="/sites/default/files/media/document/analytic_data2024.csv" '
            'href="/sites/default/files/media/document/analytic_data2025_v2.csv" '
            'href="/sites/default/files/media/document/analytic_data2025_v3.csv"')
    assert chr_rankings.newest(page).endswith("analytic_data2025_v3.csv")
