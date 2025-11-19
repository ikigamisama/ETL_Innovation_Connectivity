import uuid
import pandas as pd
import numpy as np
from tools.S3 import S3
from io import BytesIO
from typing import Dict, List, Tuple

from datetime import datetime, timedelta

s3 = S3("innovation-connectivity")
ingestion_date = datetime.now()
year = ingestion_date.year
month = f"{ingestion_date.month:02d}"
day = f"{ingestion_date.day:02d}"

MIN_YEAR = 1990
MAX_YEAR = 2023


COLUMN_MAPPING = {
    'ny_gdp_pcap_pp_kd': 'gdp_per_capita',
    'it_net_user_zs': 'internet_penetration_pct',
    'it_cel_sets_p2': 'mobile_subs_per_100',
    'ip_pat_resd': 'patent_applications',
    'population_historical': 'population',
    'ip_jrn_artc_sc': 'scientific_publications',
    'sp_pop_scie_rd_p6': 'rd_researchers_per_million',
    'gb_xpd_rsdv_gd_zs': 'rd_spending_pct_gdp'
}


EXCLUDE_REGIONS = [
    'World', 'Africa', 'Asia', 'Europe', 'North America', 'South America',
    'Oceania', 'Antarctica', 'High income', 'Low income', 'Middle income',
    'Upper middle income', 'Lower middle income', 'OECD Countries',
    'European Union', 'East Asia & Pacific', 'Sub-Saharan Africa',
    'Latin America & Caribbean', 'Middle East & North Africa',
    'South Asia', 'Europe & Central Asia', 'European Union (27)',
    'North America (WB)', 'Arab World', 'Least developed countries',
    'Small states', 'Fragile and conflict affected situations',
    'Heavily indebted poor countries (HIPC)', 'IBRD only', 'IDA only',
    'IDA & IBRD total', 'IDA total', 'Not classified',
    'Post-demographic dividend', 'Pre-demographic dividend',
    'Early-demographic dividend', 'Late-demographic dividend',
    'High income: OECD', 'High income: nonOECD', 'Low & middle income',
    'Lower middle income', 'Upper middle income', 'Euro area',
    'Central Europe and the Baltics', 'Pacific island small states',
    'Caribbean small states', 'Other small states',
    'Africa Eastern and Southern', 'Africa Western and Central'
]

VALIDATION_RULES = {
    'gdp_per_capita': {'min': 0, 'max': 200000, 'unit': 'USD'},
    'internet_penetration_pct': {'min': 0, 'max': 100, 'unit': 'percent'},
    'mobile_subs_per_100': {'min': 0, 'max': 400, 'unit': 'per 100'},
    'patent_applications': {'min': 0, 'max': 5000000, 'unit': 'count'},
    'population': {'min': 1000, 'max': 2000000000, 'unit': 'people'},
    'scientific_publications': {'min': 0, 'max': 1000000, 'unit': 'count'},
    'rd_researchers_per_million': {'min': 0, 'max': 15000, 'unit': 'per million'},
    'rd_spending_pct_gdp': {'min': 0, 'max': 10, 'unit': 'percent'}
}


COUNTRY_METADATA = {
    # North America
    'USA': {'continent': 'North America', 'region': 'Americas', 'income_group': 'High income'},
    'CAN': {'continent': 'North America', 'region': 'Americas', 'income_group': 'High income'},
    'MEX': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},

    # Central America & Caribbean
    'GTM': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'HND': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Lower middle income'},
    'SLV': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Lower middle income'},
    'NIC': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Lower middle income'},
    'CRI': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'PAN': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'High income'},
    'BLZ': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'CUB': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'JAM': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'HTI': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Lower middle income'},
    'DOM': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'TTO': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'High income'},
    'BRB': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'High income'},
    'BHS': {'continent': 'North America', 'region': 'Latin America & Caribbean', 'income_group': 'High income'},

    # South America
    'BRA': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'ARG': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'CHL': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'High income'},
    'COL': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'PER': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'VEN': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'ECU': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'BOL': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Lower middle income'},
    'PRY': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'URY': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'High income'},
    'GUY': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},
    'SUR': {'continent': 'South America', 'region': 'Latin America & Caribbean', 'income_group': 'Upper middle income'},

    # Western Europe
    'GBR': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'FRA': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'DEU': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'ITA': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'ESP': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'NLD': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'BEL': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'CHE': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'AUT': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'PRT': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'IRL': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'GRC': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'LUX': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},

    # Northern Europe
    'SWE': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'NOR': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'DNK': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'FIN': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'ISL': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},

    # Eastern Europe
    'POL': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'ROU': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'CZE': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'HUN': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'BGR': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'SVK': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'HRV': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'SVN': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'LTU': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'LVA': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'EST': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'BLR': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'UKR': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Lower middle income'},
    'MDA': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'RUS': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},

    # Balkans
    'SRB': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'BIH': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'ALB': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'MKD': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'MNE': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'XKX': {'continent': 'Europe', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},

    # East Asia
    'CHN': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Upper middle income'},
    'JPN': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'KOR': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'TWN': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'HKG': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'MAC': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'MNG': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'PRK': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Low income'},

    # Southeast Asia
    'IDN': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'THA': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Upper middle income'},
    'PHL': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'VNM': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'MYS': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Upper middle income'},
    'SGP': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'MMR': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'KHM': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'LAO': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'BRN': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'TLS': {'continent': 'Asia', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},

    # South Asia
    'IND': {'continent': 'Asia', 'region': 'South Asia', 'income_group': 'Lower middle income'},
    'PAK': {'continent': 'Asia', 'region': 'South Asia', 'income_group': 'Lower middle income'},
    'BGD': {'continent': 'Asia', 'region': 'South Asia', 'income_group': 'Lower middle income'},
    'LKA': {'continent': 'Asia', 'region': 'South Asia', 'income_group': 'Lower middle income'},
    'NPL': {'continent': 'Asia', 'region': 'South Asia', 'income_group': 'Lower middle income'},
    'BTN': {'continent': 'Asia', 'region': 'South Asia', 'income_group': 'Lower middle income'},
    'MDV': {'continent': 'Asia', 'region': 'South Asia', 'income_group': 'Upper middle income'},
    'AFG': {'continent': 'Asia', 'region': 'South Asia', 'income_group': 'Low income'},

    # Central Asia
    'KAZ': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'UZB': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Lower middle income'},
    'TKM': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'KGZ': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Lower middle income'},
    'TJK': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Lower middle income'},

    # Middle East
    'TUR': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'IRN': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'Lower middle income'},
    'IRQ': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'Upper middle income'},
    'SAU': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'High income'},
    'ARE': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'High income'},
    'ISR': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'High income'},
    'JOR': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'Upper middle income'},
    'LBN': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'Upper middle income'},
    'SYR': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'Low income'},
    'YEM': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'Low income'},
    'OMN': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'High income'},
    'KWT': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'High income'},
    'QAT': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'High income'},
    'BHR': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'High income'},
    'PSE': {'continent': 'Asia', 'region': 'Middle East & North Africa', 'income_group': 'Lower middle income'},
    'CYP': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'High income'},
    'ARM': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'AZE': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},
    'GEO': {'continent': 'Asia', 'region': 'Europe & Central Asia', 'income_group': 'Upper middle income'},

    # North Africa
    'EGY': {'continent': 'Africa', 'region': 'Middle East & North Africa', 'income_group': 'Lower middle income'},
    'DZA': {'continent': 'Africa', 'region': 'Middle East & North Africa', 'income_group': 'Lower middle income'},
    'MAR': {'continent': 'Africa', 'region': 'Middle East & North Africa', 'income_group': 'Lower middle income'},
    'TUN': {'continent': 'Africa', 'region': 'Middle East & North Africa', 'income_group': 'Lower middle income'},
    'LBY': {'continent': 'Africa', 'region': 'Middle East & North Africa', 'income_group': 'Upper middle income'},
    'SDN': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'SSD': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},

    # West Africa
    'NGA': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'GHA': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'CIV': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'SEN': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'MLI': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'BFA': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'NER': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'TCD': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'MRT': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'GMB': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'GIN': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'GNB': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'SLE': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'LBR': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'TGO': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'BEN': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'CPV': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},

    # East Africa
    'ETH': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'KEN': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'TZA': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'UGA': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'RWA': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'BDI': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'SOM': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'DJI': {'continent': 'Africa', 'region': 'Middle East & North Africa', 'income_group': 'Lower middle income'},
    'ERI': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'MWI': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'ZMB': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'ZWE': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'MOZ': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'MDG': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'MUS': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'High income'},
    'SYC': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'High income'},
    'COM': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},

    # Central Africa
    'COD': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'COG': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'CAF': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Low income'},
    'CMR': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'GAB': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Upper middle income'},
    'GNQ': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Upper middle income'},
    'AGO': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'STP': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},

    # Southern Africa
    'ZAF': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Upper middle income'},
    'NAM': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Upper middle income'},
    'BWA': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Upper middle income'},
    'LSO': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},
    'SWZ': {'continent': 'Africa', 'region': 'Sub-Saharan Africa', 'income_group': 'Lower middle income'},

    # Oceania
    'AUS': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'NZL': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'PNG': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'FJI': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Upper middle income'},
    'SLB': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'VUT': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'NCL': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'PYF': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'WSM': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'TON': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Upper middle income'},
    'KIR': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
    'TUV': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Upper middle income'},
    'NRU': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'PLW': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'High income'},
    'MHL': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Upper middle income'},
    'FSM': {'continent': 'Oceania', 'region': 'East Asia & Pacific', 'income_group': 'Lower middle income'},
}


def load_bronze_dataset(dataset_name: str) -> pd.DataFrame:
    csv_path = f"/bronze/{dataset_name}/year={year}/month={month}/day={day}/bronze_{dataset_name}_raw.csv"

    try:
        obj = s3.get_object(csv_path)
        csv_bytes = obj['Body'].read()
        df = pd.read_csv(BytesIO(csv_bytes))

        print(f"    ✅ Loaded {len(df)} rows")
        return df
    except Exception as e:
        print(f"    ❌ Error loading {dataset_name}: {e}")
        raise


def standardize_country_codes(df: pd.DataFrame, dataset_name: str) -> pd.DataFrame:

    print(f"  🌍 Standardizing country codes for {dataset_name}")

    initial_rows = len(df)
    df = df[~df['Entity'].isin(EXCLUDE_REGIONS)].copy()
    removed_regions = initial_rows - len(df)

    df = df[df['Code'].notna()].copy()

    df['country_code'] = df['Code'].str.upper().str.strip()
    df['country_name'] = df['Entity'].str.strip()

    invalid_codes = df[df['country_code'].str.len() != 3]
    if len(invalid_codes) > 0:
        print(
            f"    ⚠️ Warning: {len(invalid_codes)} invalid country codes found")

    df = df[df['country_code'].str.len() == 3].copy()

    final_rows = len(df)
    print(
        f"    ✅ Filtered: {initial_rows} → {final_rows} rows (removed {removed_regions} regional aggregates)")

    return df


def clean_and_transform_dataset(df: pd.DataFrame, dataset_name: str) -> pd.DataFrame:
    print(f"  🧹 Cleaning and transforming: {dataset_name}")

    df = df[(df['Year'] >= MIN_YEAR) & (df['Year'] <= MAX_YEAR)].copy()
    df.rename(columns={'Year': 'year'}, inplace=True)
    df['year'] = df['year'].astype('int64')

    standard_cols = ['Entity', 'Code', 'year',
                     'owid_region', 'country_code', 'country_name']
    metric_cols = [col for col in df.columns if col not in standard_cols]

    if len(metric_cols) == 0:
        raise ValueError(f"No metric column found in {dataset_name}")

    metric_col = metric_cols[0]

    if metric_col in COLUMN_MAPPING:
        new_name = COLUMN_MAPPING[metric_col]
        df.rename(columns={metric_col: new_name}, inplace=True)
        metric_col = new_name

    missing_indicators = ['', ' ', 'NA', 'N/A', 'null', 'NULL', '.', '..']
    df[metric_col] = df[metric_col].replace(missing_indicators, np.nan)

    # Convert to numeric
    df[metric_col] = pd.to_numeric(df[metric_col], errors='coerce')

    non_negative_metrics = [
        'gdp_per_capita', 'population', 'patent_applications',
        'scientific_publications', 'rd_researchers_per_million'
    ]

    if metric_col in non_negative_metrics:
        negative_count = (df[metric_col] < 0).sum()
        if negative_count > 0:
            print(
                f"    ⚠️ Setting {negative_count} negative values to NULL in {metric_col}")
            df.loc[df[metric_col] < 0, metric_col] = np.nan

    # Keep only necessary columns
    keep_cols = ['country_code', 'country_name', 'year', metric_col]
    df = df[keep_cols].copy()

    non_null_pct = (df[metric_col].notna().sum() / len(df)) * 100
    print(
        f"    ✅ Cleaned: {len(df)} rows, {non_null_pct:.1f}% non-null values")

    return df


def merge_all_datasets(datasets: Dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Merge all cleaned datasets into a single wide table"""
    print("🔗 Merging all datasets...")

    # Start with GDP as base (has good coverage)
    merged_df = datasets['gdp'].copy()
    print(f"  Base dataset (GDP): {len(merged_df)} rows")

    # Merge each dataset sequentially
    merge_order = [
        'internet_penetration',
        'mobile_subscriptions',
        'patents',
        'population',
        'publications',
        'rd_researchers',
        'rd_spending'
    ]

    for dataset_name in merge_order:
        df = datasets[dataset_name]
        metric_cols = [col for col in df.columns if col not in [
            'country_code', 'country_name', 'year']]

        if len(metric_cols) > 0:
            merge_cols = ['country_code', 'year'] + metric_cols
            merged_df = merged_df.merge(
                df[merge_cols],
                on=['country_code', 'year'],
                how='left'
            )
            print(f"  + Merged {dataset_name}: {len(merged_df)} rows")

    print(
        f"✅ Final merged dataset: {len(merged_df)} rows, {len(merged_df.columns)} columns\n")

    return merged_df


def enrich_with_metadata(df: pd.DataFrame) -> pd.DataFrame:
    print("🌐 Enriching with metadata...")

    df['continent'] = df['country_code'].map(
        lambda x: COUNTRY_METADATA.get(x, {}).get('continent', 'Unknown'))
    df['region'] = df['country_code'].map(
        lambda x: COUNTRY_METADATA.get(x, {}).get('region', 'Unknown'))
    df['income_group'] = df['country_code'].map(
        lambda x: COUNTRY_METADATA.get(x, {}).get('income_group', 'Unknown'))

    # Add processing metadata
    df['processing_timestamp'] = datetime.now().isoformat()
    df['record_id'] = [str(uuid.uuid4()) for _ in range(len(df))]
    df['silver_version'] = 'v1.0'

    unknown_count = (df['continent'] == 'Unknown').sum()
    if unknown_count > 0:
        print(f"  ⚠️ Warning: {unknown_count} records with unknown metadata")
        unknown_countries = df[df['continent'] ==
                               'Unknown']['country_code'].unique()
        print(f"     Countries: {list(unknown_countries[:10])}")

    print(f"✅ Metadata enrichment complete\n")
    return df


def calculate_data_quality(df: pd.DataFrame) -> pd.DataFrame:
    """Calculate data quality scores and flags"""
    print("✅ Calculating data quality scores...")

    metric_columns = [
        'gdp_per_capita', 'internet_penetration_pct', 'mobile_subs_per_100',
        'patent_applications', 'population', 'scientific_publications',
        'rd_researchers_per_million', 'rd_spending_pct_gdp'
    ]

    metric_columns = [col for col in metric_columns if col in df.columns]
    df['data_completeness_score'] = df[metric_columns].notna().sum(axis=1) / \
        len(metric_columns)
    df['is_low_quality'] = df['data_completeness_score'] < 0.5
    outlier_flags = []

    for metric in metric_columns:
        if metric in VALIDATION_RULES:
            rules = VALIDATION_RULES[metric]
            df[f'{metric}_is_outlier'] = (
                (df[metric] < rules['min']) |
                (df[metric] > rules['max'])
            )
            outlier_flags.append(f'{metric}_is_outlier')

            outlier_count = df[f'{metric}_is_outlier'].sum()
            if outlier_count > 0:
                print(f"  ⚠️ {metric}: {outlier_count} outliers detected")

    if outlier_flags:
        df['is_outlier'] = df[outlier_flags].any(axis=1)
    else:
        df['is_outlier'] = False

    def generate_flags(row):
        flags = []

        if row['data_completeness_score'] < 0.5:
            flags.append('low_completeness')

        if row['is_outlier']:
            flags.append('statistical_outlier')

        if row['continent'] == 'Unknown':
            flags.append('missing_metadata')

        if 'mobile_subs_per_100' in row and row['mobile_subs_per_100'] > 300:
            flags.append('very_high_mobile')

        if 'rd_spending_pct_gdp' in row and row['rd_spending_pct_gdp'] > 6:
            flags.append('very_high_rd_spending')

        return flags if flags else None

    df['data_quality_flags'] = df.apply(generate_flags, axis=1)

    avg_completeness = df['data_completeness_score'].mean()
    outlier_pct = (df['is_outlier'].sum() / len(df)) * 100
    low_quality_pct = (df['is_low_quality'].sum() / len(df)) * 100

    print(f"  📊 Average completeness: {avg_completeness:.2%}")
    print(f"  📊 Outliers: {outlier_pct:.1f}%")
    print(f"  📊 Low quality records: {low_quality_pct:.1f}%")
    print(f"✅ Data quality calculation complete\n")

    return df


def deduplicate_records(df: pd.DataFrame) -> pd.DataFrame:
    print("🔄 Checking for duplicates...")

    initial_rows = len(df)
    duplicates = df[df.duplicated(subset=['country_code', 'year'], keep=False)]

    if len(duplicates) > 0:
        print(f"  ⚠️ Found {len(duplicates)} duplicate records")

        df = df.sort_values(
            ['country_code', 'year', 'data_completeness_score', 'processing_timestamp'],
            ascending=[True, True, False, False]
        )

        df = df.drop_duplicates(subset=['country_code', 'year'], keep='first')
        removed = initial_rows - len(df)
        print(f"  ✅ Removed {removed} duplicate records")
    else:
        print(f"  ✅ No duplicates found")

    assert df[['country_code', 'year']].duplicated(
    ).sum() == 0, "Duplicates still exist!"
    print(f"✅ Deduplication complete: {len(df)} unique records\n")

    return df


def save_to_silver(df: pd.DataFrame) -> Dict:
    print("💾 Saving to Silver layer (partitioned Parquet)...")
    id_cols = ['record_id', 'country_code', 'country_name', 'year']
    meta_cols = ['continent', 'region', 'income_group']
    metric_cols = [
        'gdp_per_capita', 'internet_penetration_pct', 'mobile_subs_per_100',
        'patent_applications', 'population', 'scientific_publications',
        'rd_researchers_per_million', 'rd_spending_pct_gdp'
    ]
    quality_cols = ['data_completeness_score', 'is_outlier',
                    'is_low_quality', 'data_quality_flags']
    audit_cols = ['processing_timestamp', 'silver_version']
    all_cols = id_cols + meta_cols + metric_cols + quality_cols + audit_cols
    existing_cols = [col for col in all_cols if col in df.columns]
    df = df[existing_cols]

    silver_path = "silver/innovation_metrics"

    print("📦 Option 1: Saving as partitioned Parquet...")

    partition_count = 0
    years_processed = df['year'].unique()

    for year_val in sorted(years_processed):
        year_df = df[df['year'] == year_val]
        countries = year_df['country_code'].unique()

        for country_code in sorted(countries):
            country_df = year_df[year_df['country_code'] == country_code]
            partition_path = (
                f"{silver_path}/year={year_val}/country_code={country_code}/part-0001.parquet"
            )

            parquet_buffer = BytesIO()
            country_df.to_parquet(
                parquet_buffer,
                engine='pyarrow',
                compression='snappy',
                index=False
            )
            parquet_buffer.seek(0)

            s3.write_file(
                partition_path,
                parquet_buffer,
                contentType='application/octet-stream'
            )
            partition_count += 1

        print(f"  ✔ Year {year_val}: {len(countries)} partitions stored")

    print(f"✔ Total Parquet partitions created: {partition_count}")

    print("📦 Option 2: Saving consolidated Parquet...")

    consolidated_path = f"{silver_path}/silver_innovation_metrics_consolidated.parquet"
    parquet_consolidated = BytesIO()
    df.to_parquet(parquet_consolidated, engine='pyarrow',
                  compression='snappy', index=False)
    parquet_consolidated.seek(0)

    s3.write_file(
        consolidated_path,
        parquet_consolidated,
        contentType='application/octet-stream'
    )

    print(f"✔ Consolidated file saved: {consolidated_path}")
    metadata = {
        'total_records': len(df),
        'unique_countries': df['country_code'].nunique(),
        'unique_years': len(years_processed),
        'year_range': f"{df['year'].min()}-{df['year'].max()}",
        'partition_count': partition_count,
        'partitioning_scheme': 'year/country_code',
        'file_format': 'parquet',
        'compression': 'snappy',
        'processing_timestamp': datetime.now().isoformat(),
        'columns': list(df.columns),

        'data_quality_summary': {
            'avg_completeness_score': float(df['data_completeness_score'].mean()),
            'outlier_percentage': float((df['is_outlier'].sum() / len(df)) * 100),
            'low_quality_percentage': float((df['is_low_quality'].sum() / len(df)) * 100),
        },

        'coverage_by_metric': {
            col: float((df[col].notna().sum() / len(df)) * 100)
            for col in metric_cols if col in df.columns
        },

        'sample_partition_paths': [
            f"{silver_path}/year={year_val}/country_code={country_code}/part-0001.parquet"
            for year_val, country_code in list(zip(df['year'].head(3), df['country_code'].head(3)))
        ],

        'consolidated_file_path': consolidated_path
    }

    metadata_path = f"{silver_path}/_metadata.json"
    s3.write_file(metadata_path, metadata)

    print(f"✔ Metadata saved: {metadata_path}")
    print("🎉 Silver layer processing complete.\n")


def transformation():
    datasets = {
        'gdp': load_bronze_dataset('gdp'),
        'internet_penetration': load_bronze_dataset('internet_penetration'),
        'mobile_subscriptions': load_bronze_dataset('mobile_subscriptions'),
        'patents': load_bronze_dataset('patents'),
        'population': load_bronze_dataset('population'),
        'publications': load_bronze_dataset('publications'),
        'rd_researchers': load_bronze_dataset('rd_researchers'),
        'rd_spending': load_bronze_dataset('rd_spending')
    }

    total_rows = sum(len(df) for df in datasets.values())
    print(f"✅ Loaded all datasets: {total_rows} total rows\n")

    to_clean_datasets = {}

    for name, df in datasets.items():
        df = standardize_country_codes(df, name)
        df = clean_and_transform_dataset(df, name)
        to_clean_datasets[name] = df

    print("✅ All datasets cleaned\n")
    merged_df = merge_all_datasets(to_clean_datasets)
    enriched_df = enrich_with_metadata(merged_df)
    quality_df = calculate_data_quality(enriched_df)
    final_df = deduplicate_records(quality_df)
    save_to_silver(final_df)
