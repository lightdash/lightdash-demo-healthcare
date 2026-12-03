from loaders.sources import cms_hac_program, cms_value_based_purchasing
from loaders.sources.cms_provider_data import snake

# The headers CMS published for fiscal year 2026, copied from the files.
HAC_HEADER = ('"Facility Name","Facility ID","State","Fiscal Year","PSI 90 Composite Value","PSI 90 Composite Value Footnote","PSI 90 W Z Score",'
              '"PSI 90 W Z Footnote","PSI 90 Start Date","PSI 90 End Date","CLABSI SIR","CLABSI SIR Footnote","CLABSI W Z Score","CLABSI W Z Footnote",'
              '"CAUTI SIR","CAUTI SIR Footnote","CAUTI W Z Score","CAUTI W Z Footnote","SSI SIR","SSI SIR Footnote","SSI W Z Score","SSI W Z Footnote",'
              '"CDI SIR","CDI SIR Footnote","CDI W Z Score","CDI W Z Footnote","MRSA SIR","MRSA SIR Footnote","MRSA W Z Score","MRSA W Z Footnote",'
              '"HAI Measures Start Date","HAI Measures End Date","Total HAC Score","Total HAC Score Footnote","Payment Reduction","Payment Reduction Footnote"')
VBP_HEADER = ('"Fiscal Year","Facility ID","Facility Name","Address","City/Town","State","ZIP Code","County/Parish",'
              '"Unweighted Normalized Clinical Outcomes Domain Score","Weighted Normalized Clinical Outcomes Domain Score",'
              '"Unweighted Person And Community Engagement Domain Score","Weighted Person And Community Engagement Domain Score",'
              '"Unweighted Normalized Safety Domain Score","Weighted Safety Domain Score","Unweighted Normalized Efficiency And Cost Reduction Domain Score",'
              '"Weighted Efficiency And Cost Reduction Domain Score","Total Performance Score"')


def _columns(header):
    return {snake(cell.strip('"')) for cell in header.split('","')}


def test_the_hac_loader_reads_columns_cms_publishes():
    assert set(cms_hac_program.REQUIRED) <= _columns(HAC_HEADER)


def test_the_vbp_loader_reads_columns_cms_publishes():
    assert set(cms_value_based_purchasing.REQUIRED) <= _columns(VBP_HEADER)
