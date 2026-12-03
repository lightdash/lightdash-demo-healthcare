"""Writes every chart, dashboard and space file in this folder. Change this script, not the files it writes."""

import csv
import pathlib
import uuid

import yaml

OUT = pathlib.Path(__file__).resolve().parent
SPACE = "us-hospitals"
OWNER = "josh@lightdash.com"
INK, RED, AMBER, GREEN, GREY, PURPLE = "#1f6f8b", "#d64545", "#f2a600", "#00a37a", "#9c9c9c", "#6a4ce2"
DEFAULT_HOSPITAL = "CLEVELAND CLINIC (Cleveland, OH)"


def fid(seed):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, "hospitals/" + seed))


def flt(slug, rules):
    if not rules:
        return {}
    out = [{"id": fid(f"{slug}/{i}"), "operator": op, "target": {"fieldId": field}, "values": values}
           for i, (field, op, values) in enumerate(rules)]
    return {"dimensions": {"and": out, "id": fid(slug)}}


def chart(slug, name, desc, table, dims, metrics, config, dash, rules=(), sorts=(), limit=500):
    if table == "dim_counties":
        # Connecticut is in the county hub twice, as its 2020 counties and its 2022 planning regions; count it once.
        rules = [("dim_counties_is_current_geography", "equals", [True]), *rules]
    doc = {
        "chartConfig": config, "contentType": "chart", "dashboardSlug": dash, "description": desc,
        "metricQuery": {"additionalMetrics": [], "customDimensions": [], "dimensions": dims, "exploreName": table,
                        "filters": flt(slug, rules), "limit": limit, "metricOverrides": {}, "metrics": metrics,
                        "sorts": [{"descending": d, "fieldId": f} for f, d in sorts], "tableCalculations": [],
                        "timezone": "project_timezone"},
        "name": name, "slug": slug, "spaceSlug": SPACE, "tableConfig": {"columnOrder": dims + metrics},
        "tableName": table, "verification": None, "version": 1}
    (OUT / "charts" / f"{slug}.yml").write_text(yaml.safe_dump(doc, sort_keys=True, allow_unicode=True, width=100))


def cart(x, m, split=None, **opts):
    fm = {"x": x}
    for i, f in enumerate(m if isinstance(m, list) else [m], start=1):
        fm[f"m{i}"] = f
    if split:
        fm["splitBy"] = split
    return {"type": "data_app_viz", "config": {"dataAppVizSlug": "customizable-cartesian-chart",
                                                 "fieldMapping": fm, "optionValues": opts}}


def headline(value, time, label, cmp_label, fmt="raw", color=INK, **extra):
    opts = {"colorSparklineByTrend": False, "comparisonFormat": fmt, "comparisonLabel": cmp_label, "comparisonSource": "previousPeriod",
            "comparisonDecimals": 2, "label": label, "labelTransform": "none", "showCardBorder": False, "showCardShadow": False,
            "sparklineColor": color, "valueAggregation": "latest", "flipColors": True}
    opts.update(extra)
    return {"type": "data_app_viz", "config": {"dataAppVizSlug": "big-number-with-sparkline-trend",
                                                 "fieldMapping": {"value": value, "time": time}, "optionValues": opts}}


def big_number(field, label):
    return {"type": "big_number", "config": {"label": label, "selectedField": field, "showBigNumberLabel": True, "showComparison": False}}


def table(columns):
    return {"type": "table", "config": {"columns": {f: {"name": n, "visible": True} for f, n in columns.items()}, "hideRowNumbers": True,
                                        "showColumnCalculation": False, "showResultsTotal": False, "showTableNames": False}}


for folder in ("charts", "dashboards"):
    for old in (OUT / folder).glob("*.yml"):
        old.unlink()

RP, RC, HM, DH = "fct_readmission_penalties", "fct_readmission_conditions", "fct_hospital_measures", "dim_hospitals"
P, C, M, H = RP + "_", RC + "_", HM + "_", DH + "_"
HAC, VBP = "fct_hac_program_", "fct_value_based_purchasing_"
YEAR, YEAR_LABEL = P + "fiscal_year_date_year", P + "fiscal_year_label"
HAC_YEAR = (HAC + "is_latest_year", "equals", [True])
VBP_YEAR = (VBP + "is_latest_year", "equals", [True])
SCORED = (HAC + "penalty_label", "notEquals", ["Not scored"])
JOINED = (" Readmission penalties, hospital-acquired conditions and value-based purchasing are joined on hospital and fiscal year in the semantic layer."
          " The year is the newest one CMS has published for all three, fiscal year 2026, and only hospitals in the readmissions programme are counted.")
LATEST = (P + "is_latest_year", "equals", [True])
CONDITION_COLOURS = ("Heart failure=heart failure=#d64545; Pneumonia=pneumonia=#1f6f8b; COPD=copd=#f2a600; Heart attack=heart attack=#6a4ce2; "
                     "Hip or knee replacement=hip=#00a37a; Heart bypass surgery=heart bypass=#8d6e63")
BAND_COLOURS = ("No penalty=1.=#cfd8dc; Under 0.25%=2.=#f9d99a; 0.25% to 0.5%=3.=#f2a600; 0.5% to 1%=4.=#e8743b; 1% to 3%=5.=#b3261e")

# ---------- Dashboard 1: readmission penalties ----------
D1 = "readmission-penalties"


def penalty_headline(slug, name, metric, label, cmp_label, desc, color, **extra):
    chart(slug, name, desc, RP, [YEAR], [P + metric],
          headline(P + metric, YEAR, label + ", fiscal year {" + YEAR + "}", cmp_label, color=color, **extra),
          D1, sorts=[(YEAR, True)])


penalty_headline("share-penalised-headline", "Share of hospitals penalised, latest fiscal year", "share_penalised", "Hospitals penalised", "points on the year before",
                 "Hospitals whose Medicare payments are cut for excess readmissions, as a share of the hospitals in the programme, in the newest fiscal year CMS has published. The comparison is with the year before. The line runs from fiscal year 2019.", RED, comparisonDecimals=1)
penalty_headline("average-penalty-headline", "Average penalty, latest fiscal year", "average_penalty", "Average penalty", "on the year before",
                 "The average cut to base Medicare inpatient payments across every hospital in the programme, counting hospitals with no penalty as zero. The most the law allows is 3%.", INK, fmt="percentage", comparisonDecimals=1)
penalty_headline("average-penalty-among-penalised-headline", "Average penalty among penalised hospitals, latest fiscal year", "average_penalty_among_penalised", "Average among penalised hospitals", "on the year before",
                 "The average cut across only the hospitals that were penalised.", AMBER, fmt="percentage", comparisonDecimals=1)
penalty_headline("penalised-hospitals-headline", "Hospitals penalised, latest fiscal year", "penalised_hospitals", "Penalised hospitals", "on the year before",
                 "How many hospitals are penalised in the newest fiscal year.", PURPLE, comparisonDecimals=0)

chart("share-penalised-by-year", "Share of hospitals penalised, each fiscal year since 2019",
      "Penalised hospitals as a share of the hospitals in the programme. The share fell in fiscal year 2023, when CMS left pneumonia out and dropped the first half of 2020 from the measurement window because of COVID-19.",
      RP, [YEAR_LABEL], [P + "share_penalised"],
      cart(YEAR_LABEL, P + "share_penalised", seriesType="bar", showDataLabels=True, showLegend=False, m1Color=RED, m1Name="Hospitals penalised", xAxisType="category",
           xName="Fiscal year", yName="Share of hospitals (%)", yMax="100", barBorderRadius=4),
      D1, sorts=[(YEAR_LABEL, False)])
chart("average-penalty-by-year", "Average penalty, each fiscal year since 2019",
      "The bars are the average cut across every hospital in the programme. The line is the average across only the hospitals that were penalised. Both fell by about four tenths in fiscal year 2023 and have crept up since.",
      RP, [YEAR_LABEL], [P + "average_penalty", P + "average_penalty_among_penalised"],
      cart(YEAR_LABEL, [P + "average_penalty", P + "average_penalty_among_penalised"], seriesType="bar", m2Type="line", showDataLabels=True, showLegend=True, legendPosition="top",
           m1Color=INK, m2Color=AMBER, m1Name="All hospitals", m2Name="Penalised hospitals only", xAxisType="category", xName="Fiscal year", yName="Cut to payments (%)", barBorderRadius=4),
      D1, sorts=[(YEAR_LABEL, False)])
chart("penalty-size-by-year", "How big the penalties are, each fiscal year since 2019",
      "Hospitals in the programme split by the size of their cut. Most penalties are small: in every year more than half of hospitals lose less than a quarter of one percent, or nothing.",
      RP, [YEAR_LABEL, P + "penalty_band"], [P + "hospitals"],
      cart(YEAR_LABEL, P + "hospitals", P + "penalty_band", seriesType="bar", stack="percent", showLegend=True, legendPosition="top", legendMode="groups", splitColorGroups=BAND_COLOURS,
           xAxisType="category", xName="Fiscal year", yName="Share of hospitals (%)", m1Name="Hospitals", tooltipStackPercent=True),
      D1, sorts=[(YEAR_LABEL, False), (P + "penalty_band", False)], limit=500)

chart("average-penalty-by-state", "Average penalty by state, latest fiscal year",
      "The average cut across the hospitals in each state, highest first. Maryland is missing because its hospitals are paid under a separate state system and are not in the programme.",
      RP, [P + "state"], [P + "average_penalty"],
      cart(P + "state", P + "average_penalty", seriesType="bar", showLegend=False, m1Color=INK, m1Name="Average penalty", xAxisType="category", xName="", yName="Cut to payments (%)",
           barBorderRadius=3, xLabelAutoRotate=False),
      D1, rules=[LATEST], sorts=[(P + "average_penalty", True)], limit=100)
chart("share-penalised-by-state", "Share of hospitals penalised by state, latest fiscal year",
      "Penalised hospitals as a share of each state's hospitals in the programme, highest first. A state with few hospitals can sit at either end on the strength of one or two.",
      RP, [P + "state"], [P + "share_penalised", P + "hospitals"],
      cart(P + "state", P + "share_penalised", seriesType="bar", showLegend=False, m1Color=RED, m1Name="Hospitals penalised", xAxisType="category", xName="", yName="Share of hospitals (%)",
           yMax="100", barBorderRadius=3, xLabelAutoRotate=False),
      D1, rules=[LATEST], sorts=[(P + "share_penalised", True)], limit=100)


def by_group(slug, name, desc, dim, x_name, order=None, rules=()):
    opts = {"xCustomOrder": order} if order else {}
    chart(slug, name, desc, RP, [P + dim], [P + "average_penalty", P + "share_penalised"],
          cart(P + dim, [P + "average_penalty", P + "share_penalised"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True, showDataLabels=True, showLegend=True, legendPosition="top",
               m1Color=INK, m2Color=RED, m1Name="Average penalty", m2Name="Share penalised", xAxisType="category", xName=x_name, yName="Cut to payments (%)",
               yRightName="Share of hospitals (%)", barBorderRadius=4, **opts),
          D1, rules=[LATEST, *rules], sorts=[(P + dim, False)])


by_group("penalty-by-star-rating", "Penalty by overall star rating, latest fiscal year",
         "Hospitals grouped by the overall star rating CMS gives them. Readmissions are one of the five things the rating is built from, so one-star hospitals are penalised most. Hospitals CMS has not rated are left out.",
         "overall_rating", "Overall star rating", rules=[(P + "overall_rating", "notNull", [])])
by_group("penalty-by-peer-group", "Penalty by share of low-income patients, latest fiscal year",
         "CMS sorts hospitals into five equal groups by the share of their patients who are on both Medicare and Medicaid, and compares each hospital only with its own group. The grouping was brought in for fiscal year 2019 so that hospitals serving poorer patients were not penalised for it.",
         "peer_group_label", "Peer group, by share of low-income patients")
by_group("penalty-by-owner", "Penalty by owner, latest fiscal year",
         "Hospitals grouped by who owns them. Non-profit includes church and other voluntary hospitals. Government covers state, local and hospital district hospitals. For-profit includes physician-owned hospitals.",
         "ownership_group", "", order="Non-profit,For-profit,Government", rules=[(P + "ownership_group", "notEquals", ["Not listed"])])

chart("share-penalised-by-condition", "Share of hospitals penalised on each condition, latest fiscal year",
      "Of the hospitals with at least 25 cases of a condition, the share whose readmissions were above their peer group's median. It is close to half by design: a hospital is penalised on a condition whenever it is worse than the middle of its group.",
      RC, [C + "condition"], [C + "share_penalised", C + "hospitals_penalised"],
      cart(C + "condition", C + "share_penalised", seriesType="bar", orientation="horizontal", showDataLabels=True, showLegend=False, m1Color=RED, m1Name="Hospitals penalised",
           xAxisType="category", xName=" ", yName="Share of measured hospitals (%)", barBorderRadius=4),
      D1, rules=[(C + "is_latest_year", "equals", [True])], sorts=[(C + "share_penalised", True)])
chart("hospitals-penalised-by-condition-by-year", "Hospitals penalised on each condition, each fiscal year since 2019",
      "How many hospitals were penalised on each condition. Heart failure, pneumonia and COPD catch the most hospitals because nearly every hospital treats enough of them to be measured. Pneumonia was left out in fiscal year 2023. Hip and knee replacement has fallen as the operation has moved to outpatient clinics.",
      RC, [C + "fiscal_year_label", C + "condition"], [C + "hospitals_penalised"],
      cart(C + "fiscal_year_label", C + "hospitals_penalised", C + "condition", seriesType="line", lineWidth=2.5, showSymbols=True, showLegend=True, legendPosition="top",
           splitColorGroups=CONDITION_COLOURS, xAxisType="category", xName="Fiscal year", yName="Hospitals penalised", m1Name="Hospitals penalised"),
      D1, sorts=[(C + "fiscal_year_label", False)], limit=500)

chart("largest-penalties", "The 50 largest penalties, latest fiscal year",
      "The hospitals with the biggest cuts in the newest fiscal year. Conditions penalised is how many of the six conditions the hospital did worse than its peer group on. Low-income patients is the share of its Medicare patients who are also on Medicaid.",
      RP, [P + "hospital", P + "state", P + "ownership_group", P + "overall_rating", P + "penalty_pct", P + "conditions_penalised", P + "low_income_patient_pct"], [],
      table({P + "hospital": "Hospital", P + "state": "State", P + "ownership_group": "Owner", P + "overall_rating": "Star rating", P + "penalty_pct": "Penalty",
             P + "conditions_penalised": "Conditions penalised", P + "low_income_patient_pct": "Low-income patients"}),
      D1, rules=[LATEST], sorts=[(P + "penalty_pct", True), (P + "hospital", False)], limit=50)

# ---------- Dashboard 2: compare a hospital ----------
D2 = "compare-a-hospital"
chart("hospital-penalty-headline", "This hospital's penalty, latest fiscal year",
      "The cut to the chosen hospital's base Medicare inpatient payments in the newest fiscal year. The comparison is with the year before. The line runs from fiscal year 2019. Blank when the hospital is not in the programme.",
      RP, [YEAR], [P + "average_penalty"],
      headline(P + "average_penalty", YEAR, "Penalty, fiscal year {" + YEAR + "}", "points on the year before", color=RED),
      D2, sorts=[(YEAR, True)])
chart("hospital-star-rating", "This hospital's overall star rating",
      "The overall star rating CMS gives the chosen hospital, from 1 to 5. Blank when CMS has too few measures to rate it.",
      DH, [], [H + "average_overall_rating"], big_number(H + "average_overall_rating", "Overall star rating, out of 5"), D2)
chart("hospital-years-penalised", "Years this hospital has been penalised since 2019",
      "How many of the nine fiscal years from 2019 to 2027 the chosen hospital was penalised in.",
      DH, [], [H + "total_years_penalised"], big_number(H + "total_years_penalised", "Years penalised, of nine since 2019"), D2)
chart("hospital-details", "About this hospital",
      "Where the chosen hospital is, what kind of hospital it is and who owns it, as CMS lists it. Peer group is its group by share of low-income patients, 1 (fewest) to 5 (most).",
      DH, [H + "city", H + "state", H + "hospital_type", H + "hospital_ownership", H + "has_emergency_services", H + "peer_group"], [],
      table({H + "city": "City", H + "state": "State", H + "hospital_type": "Type", H + "hospital_ownership": "Owner", H + "has_emergency_services": "Emergency department", H + "peer_group": "Peer group"}),
      D2, limit=5)
chart("hospital-penalty-by-year", "This hospital's penalty against its peers, each fiscal year since 2019",
      "The bars are the chosen hospital's cut. The lines are the average cut across hospitals with a similar share of low-income patients (its peer group), across its state, and across the country.",
      RP, [YEAR_LABEL], [P + "average_penalty", P + "peer_group_average_penalty", P + "state_average_penalty", P + "national_average_penalty"],
      cart(YEAR_LABEL, [P + "average_penalty", P + "peer_group_average_penalty", P + "state_average_penalty", P + "national_average_penalty"], seriesType="bar", m2Type="line", m3Type="line", m4Type="line",
           m3LineStyle="dashed", m4LineStyle="dotted", showLegend=True, legendPosition="top", m1Color=RED, m2Color=INK, m3Color=AMBER, m4Color=GREY,
           m1Name="This hospital", m2Name="Peer group average", m3Name="State average", m4Name="National average", xAxisType="category", xName="Fiscal year", yName="Cut to payments (%)", barBorderRadius=4),
      D2, sorts=[(YEAR_LABEL, False)])
chart("hospital-ratio-by-condition", "This hospital against its peer group on each condition, latest fiscal year",
      "For each condition, the chosen hospital's excess readmission ratio less the median of its peer group. A bar above zero means more readmissions than the middle of its group, which is what CMS penalises. A condition is missing when the hospital had no cases.",
      RC, [C + "condition"], [C + "average_ratio_above_peer_median"],
      cart(C + "condition", C + "average_ratio_above_peer_median", seriesType="bar", orientation="horizontal", showDataLabels=True, showLegend=False, m1Color=INK, m1Name="Ratio above the peer median", xAxisType="category",
           xName=" ", yName="Below the peer median (better)  |  above it (penalised)", barBorderRadius=4, markLineType="custom", markLineValue="0", markLineStyle="solid", markLineLabel="none",
           xCustomOrder="Heart failure,Pneumonia,COPD,Heart attack,Heart bypass surgery,Hip or knee replacement"),
      D2, rules=[(C + "is_latest_year", "equals", [True]), (C + "excess_readmission_ratio", "notNull", [])], sorts=[(C + "condition", False)])
chart("hospital-ratio-by-year", "This hospital's excess readmission ratio on each condition, each fiscal year since 2019",
      "The chosen hospital's ratio of predicted to expected readmissions. Above 1, the dashed line, means more readmissions than an average hospital would have with the same patients. Click a condition in the legend to hide or show it.",
      RC, [C + "fiscal_year_label", C + "condition"], [C + "average_excess_readmission_ratio"],
      cart(C + "fiscal_year_label", C + "average_excess_readmission_ratio", C + "condition", seriesType="line", lineWidth=2.5, showSymbols=True, showLegend=True, legendPosition="top",
           splitColorGroups=CONDITION_COLOURS, xAxisType="category", xName="Fiscal year", yName="Excess readmission ratio", yRange="tight", m1Name="Excess readmission ratio",
           markLineType="custom", markLineValue="1", markLineStyle="dashed", markLineLabel="none"),
      D2, rules=[(C + "excess_readmission_ratio", "notNull", [])], sorts=[(C + "fiscal_year_label", False)], limit=500)

chart("hospital-quality-programmes", "This hospital in Medicare's three quality programmes",
      "For the newest fiscal year CMS has published for all three programmes: the chosen hospital's readmission penalty, whether its payments were also cut by 1% for "
      "hospital-acquired conditions (infections and avoidable harm), its combined score for those (0 is average, higher is worse), and its value-based purchasing score out of 100 "
      "(higher is better). Blank when the hospital is not in a programme, such as a critical access or Maryland hospital.",
      RP, [P + "fiscal_year_label", P + "penalty_pct", HAC + "penalty_label", HAC + "total_hac_score", VBP + "total_performance_score", VBP + "score_quarter"], [],
      table({P + "fiscal_year_label": "Fiscal year", P + "penalty_pct": "Readmission penalty", HAC + "penalty_label": "Hospital-acquired condition cut",
             HAC + "total_hac_score": "Hospital-acquired condition score", VBP + "total_performance_score": "Value-based purchasing score (of 100)",
             VBP + "score_quarter": "Among all hospitals"}),
      D2, rules=[HAC_YEAR], limit=5)

# ---------- Dashboard 4: Medicare's three quality programmes ----------
D4 = "quality-programmes"
chart("cut-by-both-programmes-headline", "Hospitals cut for both readmissions and hospital-acquired conditions",
      "Hospitals whose Medicare payments were cut under both programmes in the same fiscal year: for too many readmissions, and by a further 1% for being in the worst quarter on infections and avoidable harm." + JOINED,
      RP, [], [P + "penalised_hospitals"], big_number(P + "penalised_hospitals", "Hospitals cut by both programmes, fiscal year 2026"),
      D4, rules=[HAC_YEAR, (P + "is_penalised", "equals", [True]), (HAC + "is_penalised", "equals", [True])])
chart("hac-share-cut-headline", "Share of hospitals cut for hospital-acquired conditions",
      "Hospitals whose Medicare payments were cut by 1% for infections and avoidable harm, as a share of the hospitals CMS scored. The programme cuts the worst-scoring quarter by design, so this sits near 25%." + JOINED,
      RP, [], [HAC + "hac_share_penalised"], big_number(HAC + "hac_share_penalised", "Cut for hospital-acquired conditions, fiscal year 2026"), D4, rules=[HAC_YEAR])
chart("average-vbp-score-headline", "Average value-based purchasing score",
      "The average Total Performance Score out of 100. Medicare holds back 2% of each hospital's payments and pays it back out by this score, so hospitals above the middle gain and those below it lose." + JOINED,
      RP, [], [VBP + "average_total_performance_score"], big_number(VBP + "average_total_performance_score", "Average score out of 100, fiscal year 2026"), D4, rules=[VBP_YEAR])
chart("readmission-and-hac-cuts-overlap", "How the readmission and hospital-acquired condition cuts overlap",
      "Hospitals by whether they were penalised for readmissions (the two groups of bars) and whether they were also cut for hospital-acquired conditions (the colours). "
      "Most hospitals are penalised for readmissions, so most hospitals cut for hospital-acquired conditions are penalised for both: 564 of the 710." + JOINED,
      RP, [P + "penalty_label", HAC + "penalty_label"], [P + "hospitals"],
      cart(P + "penalty_label", P + "hospitals", HAC + "penalty_label", seriesType="bar", showDataLabels=True, showLegend=True, legendPosition="top",
           splitColorGroups="No cut=no cut=#cfd8dc; Cut by 1%=cut by=#d64545", xAxisType="category", xName="Readmissions", yName="Hospitals", m1Name="Hospitals",
           xCustomOrder="Not penalised,Penalised", barBorderRadius=4),
      D4, rules=[HAC_YEAR, SCORED], sorts=[(P + "penalty_label", False), (HAC + "penalty_label", True)])
chart("programmes-by-star-rating", "Penalties under both programmes by overall star rating",
      "The share of hospitals penalised for readmissions and the share cut for hospital-acquired conditions, by the overall star rating CMS gives the hospital. "
      "The programmes and the stars agree: 51% of one-star hospitals are cut for hospital-acquired conditions against 6% of five-star hospitals, and nearly every one-star hospital is penalised for readmissions. "
      "Hospitals CMS has not rated are left out." + JOINED,
      RP, [P + "overall_rating"], [P + "share_penalised", HAC + "hac_share_penalised"],
      cart(P + "overall_rating", [P + "share_penalised", HAC + "hac_share_penalised"], seriesType="bar", showDataLabels=True, showLegend=True, legendPosition="top",
           m1Color=RED, m2Color=PURPLE, m1Name="Penalised for readmissions", m2Name="Cut for hospital-acquired conditions", xAxisType="category", xName="Overall star rating",
           yName="Share of hospitals (%)", yMax="100", barBorderRadius=4),
      D4, rules=[HAC_YEAR, SCORED, (P + "overall_rating", "notNull", [])], sorts=[(P + "overall_rating", False)])
chart("penalties-by-vbp-score", "Penalties by value-based purchasing score",
      "Hospitals split into four equal groups by their value-based purchasing score, lowest first. The bars are the average readmission penalty and the line is the share cut for hospital-acquired conditions. "
      "Hospitals in the lowest quarter are cut for hospital-acquired conditions about twice as often as those in the top two quarters, and carry larger readmission penalties." + JOINED,
      RP, [VBP + "score_quarter"], [P + "average_penalty", HAC + "hac_share_penalised"],
      cart(VBP + "score_quarter", [P + "average_penalty", HAC + "hac_share_penalised"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True, showDataLabels=True,
           showLegend=True, legendPosition="top", m1Color=INK, m2Color=PURPLE, m1Name="Average readmission penalty", m2Name="Share cut for hospital-acquired conditions",
           xAxisType="category", xName="Value-based purchasing score", yName="Cut to payments (%)", yRightName="Share of hospitals (%)", barBorderRadius=4),
      D4, rules=[VBP_YEAR, HAC_YEAR, SCORED], sorts=[(VBP + "score_quarter", False)])
chart("vbp-score-by-owner", "What the value-based purchasing score is made of, by owner",
      "The average of each of the four parts of the score, each out of 25, for hospitals grouped by who owns them. For-profit hospitals score highest on safety but lowest on patient experience and on cost, so they finish lowest overall." + JOINED,
      RP, [P + "ownership_group"], [VBP + "average_clinical_outcomes_score", VBP + "average_patient_experience_score", VBP + "average_safety_score", VBP + "average_efficiency_score"],
      cart(P + "ownership_group", [VBP + "average_clinical_outcomes_score", VBP + "average_patient_experience_score", VBP + "average_safety_score", VBP + "average_efficiency_score"],
           seriesType="bar", stack="normal", showLegend=True, legendPosition="top", m1Color=INK, m2Color=GREEN, m3Color=PURPLE, m4Color=AMBER,
           m1Name="Clinical outcomes", m2Name="Patient experience", m3Name="Safety", m4Name="Efficiency and cost", xAxisType="category", xName="",
           yName="Average score (of 100)", xCustomOrder="Non-profit,For-profit,Government"),
      D4, rules=[VBP_YEAR, (P + "ownership_group", "notEquals", ["Not listed"])], sorts=[(P + "ownership_group", False)])
chart("cut-by-both-largest-penalties", "Hospitals cut by both programmes, largest readmission penalties first",
      "The 50 hospitals with the largest readmission penalties among those also cut for hospital-acquired conditions, with their combined hospital-acquired condition score "
      "(0 is average, higher is worse) and their value-based purchasing score out of 100 (blank when CMS did not score them)." + JOINED,
      RP, [P + "hospital", P + "state", P + "ownership_group", P + "overall_rating", P + "penalty_pct", HAC + "total_hac_score", VBP + "total_performance_score"], [],
      table({P + "hospital": "Hospital", P + "state": "State", P + "ownership_group": "Owner", P + "overall_rating": "Star rating", P + "penalty_pct": "Readmission penalty",
             HAC + "total_hac_score": "Hospital-acquired condition score", VBP + "total_performance_score": "Value-based purchasing score"}),
      D4, rules=[HAC_YEAR, (P + "is_penalised", "equals", [True]), (HAC + "is_penalised", "equals", [True])], sorts=[(P + "penalty_pct", True), (P + "hospital", False)], limit=50)

with (OUT.parent / "seeds" / "measure_catalogue.csv").open() as handle:
    MEASURES = [row["measure"] for row in csv.DictReader(handle)]
assert not any("," in measure for measure in MEASURES), "a comma in a measure name would break the chart's custom order"
chart("hospital-rank-by-measure", "Where this hospital ranks on each quality measure",
      "For each measure, the share of hospitals the chosen hospital does better than. 50, the dashed line, is the middle of the pack and 90 is near the top, whether the measure is one where lower or higher is better. A measure is missing when CMS could not score the hospital on it.",
      HM, [M + "measure"], [M + "average_better_than_pct"],
      cart(M + "measure", M + "average_better_than_pct", seriesType="bar", orientation="horizontal", showDataLabels=True, showLegend=False, m1Color=GREEN, m1Name="Better than this share of hospitals",
           xAxisType="category", xName=" ", yName="Better than this share of hospitals (%)", yMax="100", barBorderRadius=3, markLineType="custom", markLineValue="50", markLineStyle="dashed",
           markLineLabel="none", xCustomOrder=",".join(MEASURES)),
      D2, sorts=[(M + "measure", False)], limit=100)
chart("hospital-measures-table", "This hospital's score on each quality measure",
      "The chosen hospital's score next to the average hospital in the country and in its state. The average counts every hospital once, whatever its size, so it is not the same as the national rate CMS quotes. Better when says which way is good.",
      HM, [M + "sort_order", M + "measure_group", M + "measure", M + "unit", M + "better_when", M + "cms_comparison", M + "period_end_day"],
      [M + "average_score", M + "national_average_score", M + "state_average_score", M + "average_better_than_pct"],
      {"type": "table", "config": {"columns": {
          M + "sort_order": {"name": "Order", "visible": False}, M + "measure_group": {"name": "Group", "visible": True}, M + "measure": {"name": "Measure", "visible": True},
          M + "unit": {"name": "Unit", "visible": True}, M + "better_when": {"name": "Better when", "visible": True}, M + "average_score": {"name": "This hospital", "visible": True},
          M + "national_average_score": {"name": "Average hospital", "visible": True}, M + "state_average_score": {"name": "Average in its state", "visible": True},
          M + "average_better_than_pct": {"name": "Better than", "visible": True}, M + "cms_comparison": {"name": "CMS verdict", "visible": True},
          M + "period_end_day": {"name": "Measured to", "visible": True}},
          "hideRowNumbers": True, "showColumnCalculation": False, "showResultsTotal": False, "showTableNames": False}},
      D2, sorts=[(M + "sort_order", False)], limit=100)
doc = yaml.safe_load((OUT / "charts" / "hospital-measures-table.yml").read_text())
doc["tableConfig"]["columnOrder"] = [M + f for f in ("sort_order", "measure_group", "measure", "unit", "better_when", "average_score", "national_average_score", "state_average_score",
                                                    "average_better_than_pct", "cms_comparison", "period_end_day")]
(OUT / "charts" / "hospital-measures-table.yml").write_text(yaml.safe_dump(doc, sort_keys=True, allow_unicode=True, width=100))

# ---------- Dashboard 5: where patients come from ----------
D5 = "where-patients-come-from"
DC = "dim_counties"
HP, CO, CM, CP, CI, CL = "fct_county_health_profile_", "fct_county_outcomes_", "fct_county_medicare_", "fct_county_poverty_", "fct_county_insurance_", "fct_county_clinicians_"
CHRR = " Life expectancy, preventable hospital stays and primary care physicians: University of Wisconsin Population Health Institute. County Health Rankings & Roadmaps. www.countyhealthrankings.org."
COUNTY = (" Counties are split into five equal groups by the share of their adults with COPD, heart disease and diabetes, age-adjusted, from CDC PLACES. "
          "Readmission rates are for each county's Original Medicare patients in the newest year, from CMS Medicare Geographic Variation, averaged across counties.")
SICKEST, HEALTHIEST = (HP + "chronic_illness_quintile", "equals", [5]), (HP + "chronic_illness_quintile", "equals", [1])
HAS_HEALTH = (HP + "chronic_illness_quintile", "notNull", [])

chart("sickest-counties-readmission-headline", "Readmission rate in the sickest fifth of counties",
      "Of Medicare hospital stays by people living in the fifth of counties with the most COPD, heart disease and diabetes, the share followed by another stay within 30 days." + COUNTY,
      DC, [], [CM + "average_readmission_rate_pct"], big_number(CM + "average_readmission_rate_pct", "Readmitted within 30 days, sickest fifth of counties"), D5, rules=[SICKEST])
chart("healthiest-counties-readmission-headline", "Readmission rate in the healthiest fifth of counties",
      "The same for the fifth of counties with the least COPD, heart disease and diabetes." + COUNTY,
      DC, [], [CM + "average_readmission_rate_pct"], big_number(CM + "average_readmission_rate_pct", "Readmitted within 30 days, healthiest fifth of counties"), D5, rules=[HEALTHIEST])
chart("sickest-counties-stars-headline", "Star rating of hospitals in the sickest fifth of counties",
      "The average CMS overall star rating, out of 5, of the hospitals in the readmissions programme that stand in the fifth of counties with the most COPD, heart disease and diabetes. Hospitals CMS has not rated are left out.",
      RP, [], [P + "average_overall_rating"], big_number(P + "average_overall_rating", "Hospital star rating, sickest fifth of counties"), D5, rules=[LATEST, SICKEST])
chart("healthiest-counties-stars-headline", "Star rating of hospitals in the healthiest fifth of counties",
      "The same for hospitals in the fifth of counties with the least COPD, heart disease and diabetes.",
      RP, [], [P + "average_overall_rating"], big_number(P + "average_overall_rating", "Hospital star rating, healthiest fifth of counties"), D5, rules=[LATEST, HEALTHIEST])

chart("readmissions-and-life-expectancy-by-county-health", "Readmissions and life expectancy, by how sick the county is",
      "Counties from the healthiest fifth (1) to the sickest (5). The bars are the share of Medicare hospital stays followed by another within 30 days; the line is life expectancy at birth. "
      "People in the sickest fifth are readmitted about 2.5 points more often and die about eight years sooner than people in the healthiest fifth." + COUNTY + CHRR,
      DC, [HP + "chronic_illness_quintile"], [CM + "average_readmission_rate_pct", CO + "average_life_expectancy"],
      cart(HP + "chronic_illness_quintile", [CM + "average_readmission_rate_pct", CO + "average_life_expectancy"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True,
           showDataLabels=True, showLegend=True, legendPosition="top", m1Color=RED, m2Color=INK, m1Name="Readmitted within 30 days", m2Name="Life expectancy",
           xAxisType="category", xName="Fifth of counties, healthiest (1) to sickest (5)", yName="Readmitted within 30 days (%)", yRightName="Life expectancy (years)", yRange="tight", barBorderRadius=4),
      D5, rules=[HAS_HEALTH], sorts=[(HP + "chronic_illness_quintile", False)])
chart("copd-against-readmissions", "COPD against readmissions, across US counties",
      "Counties grouped by the share of their adults with COPD (age-adjusted, CDC PLACES, to a tenth of a point) across; each dot is the average share of those counties' Medicare hospital stays followed by another within 30 days. "
      "Where more people have COPD, more Medicare patients go back to hospital. Counties too small for CMS to publish a readmission rate are left out; the dots at the far ends stand for only a few counties.",
      DC, [HP + "copd_pct"], [CM + "average_readmission_rate_pct"],
      cart(HP + "copd_pct", CM + "average_readmission_rate_pct", seriesType="scatter", symbolSize=5, showLegend=False, m1Color=INK, m1Name="Readmitted within 30 days",
           xAxisType="value", xName="Adults with COPD, age-adjusted (%)", yName="Readmitted within 30 days (%)", yRange="tight"),
      D5, rules=[(CM + "readmission_rate_pct", "notNull", []), (HP + "copd_pct", "notNull", [])], sorts=[(HP + "copd_pct", False)], limit=5000)
chart("spending-by-county-health", "Medicare spending and emergency visits, by how sick the county is",
      "Original Medicare spending per person with local prices taken out (the bars), and emergency department visits per 1,000 people on Medicare (the line), by fifth of counties from healthiest (1) to sickest (5). "
      "Medicare spends about $1,900 more a year on each person in the sickest fifth." + COUNTY,
      DC, [HP + "chronic_illness_quintile"], [CM + "average_standardised_spending_per_person", CM + "average_emergency_visits_per_1000"],
      cart(HP + "chronic_illness_quintile", [CM + "average_standardised_spending_per_person", CM + "average_emergency_visits_per_1000"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True,
           showDataLabels=True, showLegend=True, legendPosition="top", m1Color=PURPLE, m2Color=AMBER, m1Name="Spending per person (price-adjusted)", m2Name="Emergency visits per 1,000",
           xAxisType="category", xName="Fifth of counties, healthiest (1) to sickest (5)", yName="Spending per person ($)", yRightName="Emergency visits per 1,000", barBorderRadius=4),
      D5, rules=[HAS_HEALTH], sorts=[(HP + "chronic_illness_quintile", False)])

chart("hospital-stars-by-county-health", "Hospital star ratings and penalties, by how sick their county is",
      "Hospitals in the readmissions programme, grouped by the health of the county they stand in, from healthiest (1) to sickest (5). The bars are their average overall star rating; the line is the share penalised for readmissions. "
      "Hospitals in sick counties get markedly fewer stars, but are penalised no more often: CMS adjusts each hospital's readmissions for its patients' illnesses and compares it only with hospitals serving a similar share of poorer patients, "
      "while the star rating takes the measures as they are. Counties are joined to hospitals on county FIPS code in the semantic layer." + COUNTY,
      RP, [HP + "chronic_illness_quintile"], [P + "average_overall_rating", P + "share_penalised"],
      cart(HP + "chronic_illness_quintile", [P + "average_overall_rating", P + "share_penalised"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True, showDataLabels=True,
           showLegend=True, legendPosition="top", m1Color=GREEN, m2Color=RED, m1Name="Average star rating", m2Name="Share penalised", xAxisType="category",
           xName="County's fifth, healthiest (1) to sickest (5)", yName="Average overall star rating", yRightName="Share of hospitals penalised (%)", barBorderRadius=4),
      D5, rules=[LATEST, HAS_HEALTH], sorts=[(HP + "chronic_illness_quintile", False)])
chart("hospital-stars-by-uninsured", "Hospital star ratings, by how many people in the county have no health insurance",
      "Hospitals in the readmissions programme, grouped by the share of people under 65 without health insurance in their county (Census SAHIE, newest year), from the fifth of counties with the fewest uninsured (1) to the most (5). "
      "The gap is smaller than for illness: about two tenths of a star." ,
      RP, [CI + "uninsured_quintile"], [P + "average_overall_rating", CI + "average_uninsured_pct"],
      cart(CI + "uninsured_quintile", [P + "average_overall_rating", CI + "average_uninsured_pct"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True, showDataLabels=True,
           showLegend=True, legendPosition="top", m1Color=GREEN, m2Color=GREY, m1Name="Average star rating", m2Name="Uninsured, under 65", xAxisType="category",
           xName="County's fifth, fewest (1) to most (5) uninsured", yName="Average overall star rating", yRightName="Uninsured (%)", barBorderRadius=4),
      D5, rules=[LATEST, (CI + "uninsured_quintile", "notNull", [])], sorts=[(CI + "uninsured_quintile", False)])

chart("preventable-stays-by-primary-care", "Preventable hospital stays, by how many primary care doctors the county has",
      "Counties grouped by primary care physicians per 100,000 people, from the fifth with the fewest (1) to the most (5). The bars are hospital stays for conditions that good outpatient care usually keeps out of hospital, "
      "such as diabetes, COPD and heart failure, per 100,000 people on Medicare; the line is the doctors per head. Counties with the most doctors have about one sixth fewer preventable stays." + CHRR,
      DC, [CO + "primary_care_quintile"], [CO + "average_preventable_stays_per_100k", CO + "average_primary_care_physicians_per_100k"],
      cart(CO + "primary_care_quintile", [CO + "average_preventable_stays_per_100k", CO + "average_primary_care_physicians_per_100k"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True,
           showDataLabels=True, showLegend=True, legendPosition="top", m1Color=AMBER, m2Color=INK, m1Name="Preventable stays per 100k", m2Name="Primary care physicians per 100k",
           xAxisType="category", xName="Fifth of counties, fewest (1) to most (5) primary care doctors", yName="Preventable stays per 100,000 on Medicare", yRightName="Physicians per 100,000", barBorderRadius=4),
      D5, rules=[(CO + "primary_care_quintile", "notNull", [])], sorts=[(CO + "primary_care_quintile", False)])
chart("life-expectancy-by-poverty", "Life expectancy and preventable stays, by county poverty",
      "Counties grouped by the share of people below the poverty line (Census SAIPE, newest year), from the fifth with the least poverty (1) to the most (5). The bars are life expectancy at birth; the line is preventable hospital stays per 100,000 people on Medicare. "
      "People in the poorest fifth live about seven years less and have over 40% more preventable stays." + CHRR,
      DC, [CP + "poverty_quintile"], [CO + "average_life_expectancy", CO + "average_preventable_stays_per_100k"],
      cart(CP + "poverty_quintile", [CO + "average_life_expectancy", CO + "average_preventable_stays_per_100k"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True,
           showDataLabels=True, showLegend=True, legendPosition="top", m1Color=INK, m2Color=AMBER, m1Name="Life expectancy", m2Name="Preventable stays per 100k",
           xAxisType="category", xName="Fifth of counties, least (1) to most (5) poverty", yName="Life expectancy (years)", yRightName="Preventable stays per 100,000", yRange="tight", barBorderRadius=4),
      D5, rules=[(CP + "poverty_quintile", "notNull", [])], sorts=[(CP + "poverty_quintile", False)])
chart("readmissions-by-rural-urban", "Readmission rate, from big cities to the most rural counties",
      "The share of Medicare hospital stays followed by another within 30 days, averaged across counties of each kind by the USDA Rural-Urban Continuum Code. "
      "Readmissions are highest in the big metro areas, perhaps because patients there live near several hospitals and specialists. Counties too small for CMS to publish a rate are left out.",
      DC, [DC + "_rural_urban_label"], [CM + "average_readmission_rate_pct"],
      cart(DC + "_rural_urban_label", CM + "average_readmission_rate_pct", seriesType="bar", orientation="horizontal", showDataLabels=True, showLegend=False, m1Color=RED,
           m1Name="Readmitted within 30 days", xAxisType="category", xName=" ", yName="Readmitted within 30 days (%)", yRange="tight", barBorderRadius=4),
      D5, rules=[(DC + "_rural_urban_label", "notNull", []), (CM + "readmission_rate_pct", "notNull", [])], sorts=[(DC + "_rural_urban_label", False)])

COUNTY_TABLE = {P + "hospital": "Hospital", "dim_counties_county": "County", HP + "copd_pct": "COPD", HP + "heart_disease_pct": "Heart disease", HP + "diabetes_pct": "Diabetes",
                CO + "life_expectancy": "Life expectancy", CP + "poverty_pct": "Poverty", P + "overall_rating": "Star rating", P + "penalty_pct": "Readmission penalty"}
chart("sickest-counties-hospitals", "Hospitals in the sickest counties",
      "The 50 hospitals in the readmissions programme whose counties have the most adults with COPD, with their county's age-adjusted shares of COPD, heart disease and diabetes (CDC PLACES), life expectancy (CHR&R), poverty rate (Census SAIPE), "
      "and the hospital's star rating and readmission penalty this fiscal year." + CHRR,
      RP, list(COUNTY_TABLE), [], table(COUNTY_TABLE), D5, rules=[LATEST, HAS_HEALTH], sorts=[(HP + "copd_pct", True), (P + "hospital", False)], limit=50)
chart("healthiest-counties-hospitals", "Hospitals in the healthiest counties",
      "The 50 hospitals in the readmissions programme whose counties have the fewest adults with COPD, with the same county and hospital figures." + CHRR,
      RP, list(COUNTY_TABLE), [], table(COUNTY_TABLE), D5, rules=[LATEST, HAS_HEALTH], sorts=[(HP + "copd_pct", False), (P + "hospital", False)], limit=50)

# ---------- Dashboard 6: what the penalties cost ----------
D6 = "what-penalties-cost"
IH, ID = "fct_inpatient_hospital_years", "fct_inpatient_drgs"
I, IDG = IH + "_", ID + "_"
IYEAR, DYEAR = I + "year_date_year", IDG + "year_date_year"
PROGRAMME_YEARS = (I + "in_readmissions_programme", "equals", [True])
INPATIENT = (" Medicare inpatient payments are from the CMS Medicare Inpatient Hospitals files: Original Medicare stays at general (IPPS) hospitals, by calendar year,"
             " joined to the readmission penalties on hospital and year in the semantic layer.")
UPPER = (" The dollar figure is an upper estimate: each hospital's Medicare inpatient payments in calendar year N times its penalty for fiscal year N."
         " CMS applies the cut only to \"base operating diagnosis-related group payments\", which leave out the outlier, teaching, low-income and capital payments counted here,"
         " and the fiscal year runs October to September.")
PENALISED_CONDITIONS = (IDG + "condition_group", "equals", ["Heart failure", "Pneumonia (simple)", "COPD"])

chart("estimated-penalties-headline", "Estimated readmission penalties, latest year",
      "Roughly what Medicare kept back from hospitals for excess readmissions in the newest year with both payments and penalties, against the year before. About $3.1bn across 2019 to 2024." + UPPER + INPATIENT,
      IH, [IYEAR], [I + "total_estimated_readmission_penalty"],
      headline(I + "total_estimated_readmission_penalty", IYEAR, "Readmission penalties (upper estimate), {" + IYEAR + "}", "on the year before", fmt="percentage", color=RED),
      D6, rules=[PROGRAMME_YEARS], sorts=[(IYEAR, True)])
chart("medicare-inpatient-payments-headline", "Medicare inpatient payments to general hospitals, latest year",
      "What Original Medicare paid general hospitals for inpatient stays in the newest calendar year CMS has published, against the year before. The line runs from 2013." + INPATIENT,
      IH, [IYEAR], [I + "total_medicare_payments"],
      headline(I + "total_medicare_payments", IYEAR, "Medicare inpatient payments, {" + IYEAR + "}", "on the year before", fmt="percentage", color=INK, flipColors=False),
      D6, sorts=[(IYEAR, True)])
chart("penalty-share-headline", "Penalties as a share of Medicare inpatient payments, latest year",
      "The estimated penalties over the Medicare inpatient payments of the hospitals in the programme." + UPPER,
      IH, [IYEAR], [I + "penalised_payment_share"],
      headline(I + "penalised_payment_share", IYEAR, "Of Medicare inpatient payments, {" + IYEAR + "}", "points on the year before", color=AMBER),
      D6, rules=[PROGRAMME_YEARS], sorts=[(IYEAR, True)])

chart("estimated-penalties-by-year", "Estimated readmission penalties, each year since 2019",
      "The bars are the estimated dollars cut from hospitals for excess readmissions; the line is that as a share of the Medicare inpatient payments of the hospitals in the programme. "
      "The penalties fell by about a third in 2023, when CMS left pneumonia out of the measures and dropped the first half of 2020 from the measurement window because of COVID-19." + UPPER + INPATIENT,
      IH, [IYEAR], [I + "total_estimated_readmission_penalty", I + "penalised_payment_share"],
      cart(IYEAR, [I + "total_estimated_readmission_penalty", I + "penalised_payment_share"], seriesType="bar", m2Type="line", dualAxis=True, m2Right=True, showDataLabels=True,
           showLegend=True, legendPosition="top", m1Color=RED, m2Color=INK, m1Name="Estimated penalties", m2Name="Share of Medicare inpatient payments", xAxisType="category",
           xName="Year", yName="Estimated penalties ($)", yRightName="Share of payments (%)", barBorderRadius=4),
      D6, rules=[PROGRAMME_YEARS], sorts=[(IYEAR, False)])
chart("payment-per-discharge-by-condition", "What Medicare pays per stay for heart failure, pneumonia and COPD, since 2013",
      "Medicare's average payment per hospital stay in the diagnosis groups closest to three of the conditions the readmissions programme measures (heart failure DRGs 291 to 293, simple pneumonia 193 to 195, COPD 190 to 192), "
      "across all general hospitals. A heart failure stay cost Medicare about $10,000 in 2024, nearly 40% more than in 2013. "
      "CMS leaves out a hospital's groups with 10 or fewer stays, and picks the programme's own patients by diagnosis, so these groups are a guide to its conditions, not the same thing." + INPATIENT,
      ID, [DYEAR, IDG + "condition_group"], [IDG + "drg_medicare_payment_per_discharge"],
      cart(DYEAR, IDG + "drg_medicare_payment_per_discharge", IDG + "condition_group", seriesType="line", lineWidth=2.5, showSymbols=True, showLegend=True, legendPosition="top",
           splitColorGroups=CONDITION_COLOURS, xAxisType="category", xName="Year", yName="Medicare payment per stay ($)", m1Name="Medicare payment per stay"),
      D6, rules=[PENALISED_CONDITIONS], sorts=[(DYEAR, False)], limit=500)
chart("stays-by-condition", "Medicare stays for heart failure, pneumonia and COPD, since 2013",
      "Original Medicare hospital stays in the same diagnosis groups. Stays have fallen as more people joined Medicare Advantage, which these files do not cover, as COVID-19 kept people away in 2020, "
      "and, for COPD, as more patients were coded to other groups." + INPATIENT,
      ID, [DYEAR, IDG + "condition_group"], [IDG + "drg_discharges"],
      cart(DYEAR, IDG + "drg_discharges", IDG + "condition_group", seriesType="line", lineWidth=2.5, showSymbols=True, showLegend=True, legendPosition="top",
           splitColorGroups=CONDITION_COLOURS, xAxisType="category", xName="Year", yName="Medicare stays", m1Name="Medicare stays"),
      D6, rules=[PENALISED_CONDITIONS], sorts=[(DYEAR, False)], limit=500)

PAY_TABLE = {I + "hospital": "Hospital", I + "medicare_payments": "Medicare inpatient payments", I + "discharges": "Medicare stays", P + "penalty_pct": "Readmission penalty",
             I + "estimated_readmission_penalty": "Estimated penalty (upper)", P + "overall_rating": "Star rating"}
chart("largest-medicare-hospitals", "The hospitals Medicare pays most, and their penalties, latest year",
      "The 25 general hospitals with the largest Original Medicare inpatient payments in the newest calendar year, with their readmission penalty for the fiscal year of the same number and its estimated dollar value. "
      "NewYork-Presbyterian received about $865m in 2024." + UPPER,
      IH, list(PAY_TABLE), [], table(PAY_TABLE), D6, rules=[(I + "is_latest_year", "equals", [True])], sorts=[(I + "medicare_payments", True)], limit=25)
chart("largest-estimated-penalties", "The largest estimated penalties in dollars, latest year",
      "The 25 hospitals that lost the most to readmission penalties in the newest calendar year, by the upper estimate. A large hospital with a small penalty can lose more than a small hospital with the largest one: "
      "AdventHealth Orlando's estimate is about $8m in 2024." + UPPER,
      IH, list(PAY_TABLE), [], table(PAY_TABLE), D6, rules=[(I + "is_latest_year", "equals", [True]), (I + "estimated_readmission_penalty", "greaterThan", [0])],
      sorts=[(I + "estimated_readmission_penalty", True)], limit=25)

# ---------- Dashboard 3: about the data ----------
DS = "data_sources_"
SOURCE_COLUMNS = {DS + "source_name": "Source", DS + "table_name": "Table", DS + "publisher": "Publisher", DS + "licence": "Licence", DS + "edition": "Edition loaded",
                  DS + "cadence": "Publisher updates it", DS + "row_count": "Rows", DS + "last_loaded_at_day": "Last loaded", DS + "last_attempt_failed": "Latest load failed", DS + "url": "Link"}
sources_table = table(SOURCE_COLUMNS)
sources_table["config"]["conditionalFormattings"] = [
    {"applyTo": "cell", "color": color, "rules": [{"id": rule, "operator": "equals", "values": [value]}], "target": {"fieldId": DS + "last_attempt_failed"}}
    for color, rule, value in (("#ffc9c9", "load-failed", True), ("#d3f9d8", "load-ok", False))]
chart("data-sources-and-loads", "Data sources and when they were last loaded",
      'One row per raw table. "Latest load failed" turns red if the most recent load of that source did not finish, in which case the rows shown are from the load before.',
      "data_sources", list(SOURCE_COLUMNS), [], sources_table, "about-the-data",
      sorts=[(DS + "source_name", False), (DS + "row_count", True)], limit=100)

# ---------- Space ----------
(OUT / "spaces" / f"{SPACE}.space.yml").write_text(yaml.safe_dump({
    "access": {"groups": [], "inheritParentPermissions": True, "projectMemberAccessRole": None, "users": [{"email": OWNER, "role": "admin"}]},
    "contentType": "space", "slug": SPACE, "spaceName": "US Hospitals", "version": 1}))


# ---------- Dashboards ----------
class Dash:
    def __init__(self):
        self.tiles, self.y = [], 0

    def md(self, title, content, h):
        self.tiles.append({"h": h, "properties": {"content": content, "hideFrame": False, "title": title}, "tabSlug": None, "type": "markdown", "w": 36, "x": 0, "y": self.y})
        self.y += h

    def heading(self, text):
        self.tiles.append({"h": 1, "properties": {"showDivider": False, "text": text}, "tabSlug": None, "type": "heading", "w": 36, "x": 0, "y": self.y})
        self.y += 1

    def row(self, h, *charts):
        x = 0
        for slug, title, w in charts:
            name = yaml.safe_load((OUT / "charts" / f"{slug}.yml").read_text())["name"]
            self.tiles.append({"h": h, "properties": {"chartName": name, "chartSlug": slug, "hideTitle": False, "title": title}, "tabSlug": None, "tileSlug": slug, "type": "saved_chart", "w": w, "x": x, "y": self.y})
            x += w
        self.y += h

    def targets(self, field):
        """Point a dashboard filter at the same-named field on whichever table each tile reads."""
        out = {}
        for tile in self.tiles:
            if tile["type"] != "saved_chart":
                continue
            table_name = yaml.safe_load((OUT / "charts" / f"{tile['tileSlug']}.yml").read_text())["tableName"]
            out[tile["tileSlug"]] = {"fieldId": f"{table_name}_{field}", "tableName": table_name}
        return out

    def save(self, slug, name, desc, filters):
        doc = {"config": {"isAddFilterDisabled": False, "isDateZoomDisabled": True}, "contentType": "dashboard", "description": desc,
               "filters": {"dimensions": filters, "metrics": [], "tableCalculations": []}, "name": name, "ownerEmail": OWNER, "slug": slug, "spaceSlug": SPACE,
               "tabs": [], "tiles": self.tiles, "verification": None, "version": 1}
        if slug in STORY:  # the four story dashboards the homepage leads with carry the verified badge together
            doc["verified"] = True
        (OUT / "dashboards" / f"{slug}.yml").write_text(yaml.safe_dump(doc, sort_keys=True, allow_unicode=True, width=100))


# The story dashboards, in the order the homepage shows them.
STORY = (D1, D4, D6, D5)

LINKS = ("[Readmission penalties](../readmission-penalties/view) · [Three quality programmes](../quality-programmes/view) · [Compare a hospital](../compare-a-hospital/view) · "
         "[Where patients come from](../where-patients-come-from/view) · [What penalties cost](../what-penalties-cost/view) · [About the data](../about-the-data/view)")

d = Dash()
d.md("Who pays for readmissions", "When a Medicare patient is back in hospital within 30 days of going home, Medicare counts it against the hospital that discharged them. Each year it works out which hospitals had more of these readmissions than expected and cuts their payments for the whole of the next year, by up to 3%. "
     "This page shows how many hospitals are penalised, by how much, where they are and for which conditions. Every figure is published by Medicare (CMS). A fiscal year runs from October: fiscal year 2027 began in October 2026.\n\n"
     "**Choose one or more states at the top** to narrow every tile.\n\n" + LINKS, 4)
d.row(5, ("share-penalised-headline", "Share of hospitals penalised", 9), ("average-penalty-headline", "Average penalty", 9),
      ("average-penalty-among-penalised-headline", "Average among penalised hospitals", 9), ("penalised-hospitals-headline", "Hospitals penalised", 9))
d.heading("How has it changed?")
d.row(8, ("share-penalised-by-year", "Share of hospitals penalised, each fiscal year", 18), ("average-penalty-by-year", "Average penalty, each fiscal year", 18))
d.row(9, ("penalty-size-by-year", "How big the penalties are, each fiscal year", 36))
d.heading("Where are the penalties?")
d.row(9, ("average-penalty-by-state", "Average penalty by state", 36))
d.row(9, ("share-penalised-by-state", "Share of hospitals penalised by state", 36))
d.heading("Which hospitals are penalised?")
d.row(9, ("penalty-by-star-rating", "By overall star rating", 12), ("penalty-by-peer-group", "By share of low-income patients", 12), ("penalty-by-owner", "By owner", 12))
d.heading("For which conditions?")
d.row(9, ("share-penalised-by-condition", "Share of hospitals penalised on each condition", 14), ("hospitals-penalised-by-condition-by-year", "Hospitals penalised on each condition, each fiscal year", 22))
d.heading("Who has the largest penalties?")
d.row(12, ("largest-penalties", "The 50 largest penalties", 36))
d.save(D1, "Readmission penalties", "How many US hospitals have their Medicare payments cut for excess readmissions, by how much, where and for which conditions, each fiscal year since 2019.",
       [{"label": "State", "operator": "equals", "target": {"fieldId": P + "state", "tableName": RP}, "tileTargets": d.targets("state"), "values": [], "singleValue": False, "required": False}])

d = Dash()
d.md("One hospital against the rest", "Pick a hospital to see its readmission penalty each year, which conditions it is penalised on, and how it scores on 34 of the quality measures Medicare publishes: readmissions, deaths, safety, the emergency department, the patient survey and spending.\n\n"
     "**Choose a hospital at the top.** Start typing its name. Names are as Medicare lists them, with the town and state added. The penalty tiles are blank for a hospital outside the readmissions programme, such as a critical access, children's or Maryland hospital.\n\n" + LINKS, 4)
d.row(5, ("hospital-penalty-headline", "Penalty this year", 9), ("hospital-star-rating", "Overall star rating", 7), ("hospital-years-penalised", "Years penalised", 7), ("hospital-details", "About this hospital", 13))
d.row(4, ("hospital-quality-programmes", "In Medicare's three quality programmes", 36))
d.heading("How has it been penalised?")
d.row(9, ("hospital-penalty-by-year", "Penalty against its peers, each fiscal year", 36))
d.row(9, ("hospital-ratio-by-condition", "Against its peer group on each condition", 14), ("hospital-ratio-by-year", "Excess readmission ratio on each condition, each fiscal year", 22))
d.heading("How does it score on quality?")
d.row(18, ("hospital-rank-by-measure", "Where it ranks on each quality measure", 36))
d.row(14, ("hospital-measures-table", "Score on each quality measure", 36))
d.save(D2, "Compare a hospital", "One hospital's readmission penalty each year, the conditions behind it, and how it scores on Medicare's quality measures against the average hospital.",
       [{"label": "Hospital", "operator": "equals", "target": {"fieldId": P + "hospital", "tableName": RP}, "tileTargets": d.targets("hospital"), "values": [DEFAULT_HOSPITAL], "singleValue": True, "required": True}])

d = Dash()
d.md("Three ways Medicare pays for quality", "Medicare runs three programmes that change what it pays a general hospital according to how good its care is. "
     "The **Readmissions Reduction Program** cuts payments by up to 3% for too many patients back in hospital within 30 days. "
     "The **Hospital-Acquired Condition Reduction Program** cuts every payment by 1% for the worst quarter of hospitals on infections caught in hospital and avoidable harm such as bed sores and falls. "
     "The **Value-Based Purchasing Program** holds back 2% from every hospital and pays it back out by a score out of 100 on outcomes, patient experience, safety and cost.\n\n"
     "This page sets the three side by side for the newest fiscal year CMS has published for all of them, fiscal year 2026. They are joined on hospital and fiscal year in the semantic layer, "
     "so any readmission chart can be cut by the other two. **Choose one or more states at the top** to narrow every tile.\n\n" + LINKS, 5)
d.row(5, ("cut-by-both-programmes-headline", "Cut by both programmes", 12), ("hac-share-cut-headline", "Cut for hospital-acquired conditions", 12), ("average-vbp-score-headline", "Average value-based purchasing score", 12))
d.heading("Do the programmes pick the same hospitals?")
d.row(9, ("readmission-and-hac-cuts-overlap", "How the two cuts overlap", 14), ("programmes-by-star-rating", "By overall star rating", 22))
d.row(9, ("penalties-by-vbp-score", "By value-based purchasing score", 18), ("vbp-score-by-owner", "What the score is made of, by owner", 18))
d.heading("Who is cut by both?")
d.row(12, ("cut-by-both-largest-penalties", "Cut by both programmes", 36))
d.save(D4, "Three quality programmes", "Medicare's readmission, hospital-acquired condition and value-based purchasing programmes side by side for the same hospitals, joined in the semantic layer.",
       [{"label": "State", "operator": "equals", "target": {"fieldId": P + "state", "tableName": RP}, "tileTargets": d.targets("state"), "values": [], "singleValue": False, "required": False}])

d = Dash()
d.md("Where patients come from", "A hospital can only be as healthy as the county around it. This page joins every hospital to the county it stands in, by county FIPS code in the semantic layer, and sets Medicare's verdicts beside "
     "how sick, poor, insured and well doctored that county is. **People in the sickest fifth of counties are readmitted more often, die about eight years sooner, and their hospitals get almost a star less, "
     "yet those hospitals are penalised no more often for readmissions**, because Medicare's penalty allows for how ill and how poor a hospital's patients are and the star rating does not.\n\n"
     "County figures come from CDC PLACES (adult health), Census SAIPE and SAHIE (poverty and insurance), CMS Medicare Geographic Variation (Medicare readmissions and spending) and County Health Rankings & Roadmaps "
     "(life expectancy, preventable stays and doctors per head). **Choose one or more states at the top** to narrow every tile.\n\n" + LINKS, 4)
d.row(5, ("sickest-counties-readmission-headline", "Readmitted, sickest fifth of counties", 9), ("healthiest-counties-readmission-headline", "Readmitted, healthiest fifth of counties", 9),
      ("sickest-counties-stars-headline", "Hospital stars, sickest fifth", 9), ("healthiest-counties-stars-headline", "Hospital stars, healthiest fifth", 9))
d.heading("Sicker counties, more readmissions")
d.row(9, ("readmissions-and-life-expectancy-by-county-health", "Readmissions and life expectancy, by how sick the county is", 18), ("copd-against-readmissions", "COPD against readmissions", 18))
d.row(9, ("spending-by-county-health", "Medicare spending and emergency visits, by how sick the county is", 18), ("readmissions-by-rural-urban", "Readmissions, city to countryside", 18))
d.heading("Do the hospitals carry the blame?")
d.row(9, ("hospital-stars-by-county-health", "Star ratings and penalties, by how sick the county is", 18), ("hospital-stars-by-uninsured", "Star ratings, by how many are uninsured", 18))
d.heading("Doctors and money")
d.row(9, ("preventable-stays-by-primary-care", "Preventable stays, by primary care doctors per head", 18), ("life-expectancy-by-poverty", "Life expectancy and preventable stays, by poverty", 18))
d.heading("The sickest and healthiest counties")
d.row(12, ("sickest-counties-hospitals", "Hospitals in the sickest counties", 36))
d.row(12, ("healthiest-counties-hospitals", "Hospitals in the healthiest counties", 36))
d.save(D5, "Where patients come from", "Every hospital joined to its county's health, poverty, insurance, Medicare use and doctors, to show how much of a hospital's record is down to where its patients live.",
       [{"label": "State", "operator": "equals", "target": {"fieldId": DC + "_state", "tableName": DC}, "tileTargets": d.targets("state"), "values": [], "singleValue": False, "required": False}])

d = Dash()
d.md("What the penalties cost", "Medicare pays general hospitals about $105bn to $115bn a year for Original Medicare inpatient stays. This page puts a dollar figure on the readmission penalties by joining each hospital's yearly Medicare payments, "
     "from the CMS Medicare Inpatient Hospitals files, to its penalty on hospital and year in the semantic layer. **Across 2019 to 2024 the penalties come to roughly $3.1bn**, between a third and a half of one percent of what Medicare paid those hospitals.\n\n"
     "The dollar figures are upper estimates: CMS cuts only the base operating part of each payment, which leaves out outlier, teaching, low-income and capital payments, and its fiscal year runs October to September while the payment files run January to December. "
     "**Choose one or more states at the top** to narrow every tile.\n\n" + LINKS, 5)
d.row(5, ("estimated-penalties-headline", "Readmission penalties (upper estimate)", 12), ("penalty-share-headline", "Share of Medicare inpatient payments", 12),
      ("medicare-inpatient-payments-headline", "Medicare inpatient payments", 12))
d.row(9, ("estimated-penalties-by-year", "Estimated penalties, each year", 36))
d.heading("What do the penalised conditions cost?")
d.row(9, ("payment-per-discharge-by-condition", "Medicare payment per stay", 18), ("stays-by-condition", "Medicare stays", 18))
d.heading("Who loses the most?")
d.row(12, ("largest-estimated-penalties", "The largest estimated penalties", 36))
d.row(12, ("largest-medicare-hospitals", "The hospitals Medicare pays most", 36))
d.save(D6, "What penalties cost", "Medicare inpatient payments to every general hospital since 2013, joined to the readmission penalties to put a dollar figure on them.",
       [{"label": "State", "operator": "equals", "target": {"fieldId": I + "state", "tableName": IH}, "tileTargets": d.targets("state"), "values": [], "singleValue": False, "required": False}])

d = Dash()
d.md("About this project", "The hospital data is published by the Centers for Medicare & Medicaid Services (CMS), the US government agency that runs Medicare. Penalties come from the supplemental data file CMS publishes each August with its hospital payment rule. "
     "Quality measures and hospital details come from the [Provider Data Catalog](https://data.cms.gov/provider-data/topics/hospitals) behind Medicare's Care Compare site, which CMS refreshes about four times a year. The hospital-acquired condition and value-based purchasing scores come from the same catalogue, which holds only the newest fiscal year of each. The loaders check each source for a new edition and reload it.\n\n"
     "**How the sources join.** Every table carries the hospital's CMS Certification Number. Readmission penalties joins the hospital-acquired condition and value-based purchasing programmes on hospital and fiscal year in the semantic layer, so they can be compared hospital by hospital.\n\n"
     "**Medicare payments.** The [Medicare Inpatient Hospitals](https://data.cms.gov/provider-summary-by-type-of-service/medicare-inpatient-hospitals/medicare-inpatient-hospitals-by-provider-and-service) files give what Original Medicare paid each general hospital for inpatient stays, each calendar year from 2013, in total and by diagnosis related group (DRG). They join the readmission penalties on hospital and year, calendar year N against fiscal year N, to put an upper estimate on each penalty in dollars.\n\n"
     "**County context.** Hospitals are placed in a county by the county name CMS lists, or by their ZIP code where the name does not match, and joined in the semantic layer to county tables from CDC PLACES (adult health), "
     "Census SAIPE (poverty and income) and SAHIE (health insurance), USDA ERS (unemployment from the Bureau of Labor Statistics, how rural each county is, and education), CMS Medicare Geographic Variation (Medicare use and spending), "
     "the CMS Doctors and Clinicians file (clinicians per head) and the Census county, ZIP code and Connecticut town lists. All of these are US government works in the public domain. "
     "Connecticut swapped its eight counties for nine planning regions in 2022; each county table joins on the boundaries its publisher uses, and county charts count Connecticut once, through its regions.\n\n"
     "**County Health Rankings & Roadmaps** supplies life expectancy, deaths, preventable hospital stays, doctors, dentists and mental health providers per head, and social and environmental measures. "
     "It is not openly licensed: its [terms](https://www.countyhealthrankings.org/terms-use) allow personal and non-profit use only without written consent, and it is included here by decision of 3 December 2026. "
     "Cite it as: University of Wisconsin Population Health Institute. County Health Rankings & Roadmaps. www.countyhealthrankings.org.\n\n"
     "CMS data is a work of the US federal government and is in the public domain. This project is not endorsed by CMS, CDC, the Census Bureau, USDA or CHR&R.\n\n" + LINKS, 10)
d.row(10, ("data-sources-and-loads", "Sources, licences and latest loads", 36))
d.save("about-the-data", "About the data", "Where the data comes from, its licence, which edition is loaded and when it was last loaded.", [])
print(len(list((OUT / "charts").glob("*.yml"))), "charts")
