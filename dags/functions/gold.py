import os
import json
import pandas as pd
import numpy as np
from datetime import datetime
from io import BytesIO
import uuid
from typing import Dict, List, Tuple
from scipy import stats

from tools.S3 import S3

# Initialize S3
s3 = S3("innovation-connectivity")
ingestion_date = datetime.now()
year = ingestion_date.year
month = f"{ingestion_date.month:02d}"
day = f"{ingestion_date.day:02d}"


INNOVATION_INDEX_WEIGHTS = {
    'rd_spending_pct_gdp': 0.20,           # 20% - Investment
    'rd_researchers_per_million': 0.15,    # 15% - Human capital
    'patent_applications': 0.20,            # 20% - Innovation output
    'scientific_publications': 0.15,        # 15% - Research output
    'internet_penetration_pct': 0.15,      # 15% - Digital access
    'mobile_subs_per_100': 0.15            # 15% - Mobile connectivity
}

# Verify weights sum to 1.0
assert abs(sum(INNOVATION_INDEX_WEIGHTS.values()) -
           1.0) < 0.001, "Weights must sum to 1.0"


def load_silver_data():
    csv_path = "silver/innovation_metrics/silver_innovation_metrics_consolidated.parquet"

    try:
        obj = s3.get_object(csv_path)
        csv_bytes = obj['Body'].read()
        df = pd.read_parquet(BytesIO(csv_bytes))

        print(f"    ✅ Loaded {len(df)} rows")
        print(f"✅ Loaded {len(df)} records from Silver layer")
        print(f"   Countries: {df['country_code'].nunique()}")
        print(f"   Years: {df['year'].min()}-{df['year'].max()}")
        print()

        return df
    except Exception as e:
        print(f"❌ Error loading Silver data: {e}")
        raise


def normalize_metric(series: pd.Series, min_val: float = None, max_val: float = None) -> pd.Series:
    if min_val is None:
        min_val = series.min()
    if max_val is None:
        max_val = series.max()

    if max_val == min_val:
        return pd.Series([50.0] * len(series), index=series.index)

    normalized = ((series - min_val) / (max_val - min_val)) * 100
    normalized = normalized.clip(0, 100)

    return normalized


def calculate_innovation_index(df: pd.DataFrame) -> pd.DataFrame:
    print("🔢 Calculating Innovation & Connectivity Index...")

    index_metrics = list(INNOVATION_INDEX_WEIGHTS.keys())
    df['metrics_available'] = df[index_metrics].notna().sum(axis=1)
    df_with_data = df[df['metrics_available'] >= 4].copy()

    print(
        f"   Records with sufficient data (>=4 metrics): {len(df_with_data)}")

    normalized_cols = {}

    for metric in index_metrics:
        if metric in df_with_data.columns:
            metric_values = df_with_data[metric].dropna()

            if len(metric_values) > 0:
                normalized_col = f'{metric}_normalized'
                df_with_data[normalized_col] = normalize_metric(
                    df_with_data[metric])
                normalized_cols[metric] = normalized_col

                print(f"   ✓ Normalized {metric}")

    df_with_data['innovation_index'] = 0.0
    total_weight_used = pd.Series(
        [0.0] * len(df_with_data), index=df_with_data.index)

    for metric, weight in INNOVATION_INDEX_WEIGHTS.items():
        if metric in normalized_cols:
            normalized_col = normalized_cols[metric]
            mask = df_with_data[normalized_col].notna()
            df_with_data.loc[mask, 'innovation_index'] += (
                df_with_data.loc[mask, normalized_col] * weight
            )
            total_weight_used[mask] += weight

    df_with_data['innovation_index'] = (
        df_with_data['innovation_index'] / total_weight_used * 100
    ).fillna(0)

    df = df.merge(
        df_with_data[['record_id', 'innovation_index']],
        on='record_id',
        how='left'
    )

    valid_indices = df['innovation_index'].dropna()
    if len(valid_indices) > 0:
        print(f"   📊 Index Statistics:")
        print(f"      Mean: {valid_indices.mean():.2f}")
        print(f"      Median: {valid_indices.median():.2f}")
        print(f"      Std Dev: {valid_indices.std():.2f}")
        print(f"      Min: {valid_indices.min():.2f}")
        print(f"      Max: {valid_indices.max():.2f}")

    print("✅ Innovation Index calculation complete\n")

    return df


def calculate_time_series_trends(df: pd.DataFrame) -> pd.DataFrame:
    print("📈 Calculating time series trends...")

    metrics = [
        'gdp_per_capita', 'internet_penetration_pct', 'mobile_subs_per_100',
        'patent_applications', 'scientific_publications',
        'rd_researchers_per_million', 'rd_spending_pct_gdp', 'innovation_index'
    ]

    df = df.sort_values(['country_code', 'year'])

    for metric in metrics:
        if metric in df.columns:
            df[f'{metric}_yoy_change'] = df.groupby(
                'country_code')[metric].pct_change() * 100

            df[f'{metric}_ma3'] = df.groupby('country_code')[metric].transform(
                lambda x: x.rolling(window=3, min_periods=1).mean()
            )

            def calculate_5yr_trend(group):
                if len(group) < 3:
                    return 'insufficient_data'

                recent = group.tail(min(5, len(group)))
                x = np.arange(len(recent))
                y = recent.values

                mask = ~np.isnan(y)
                if mask.sum() < 2:
                    return 'insufficient_data'

                x_clean = x[mask]
                y_clean = y[mask]

                # Calculate slope
                if len(x_clean) >= 2:
                    slope, _, _, _, _ = stats.linregress(x_clean, y_clean)

                    if abs(slope) < 0.01 * y_clean.mean():
                        return 'stable'
                    elif slope > 0:
                        return 'increasing'
                    else:
                        return 'decreasing'
                else:
                    return 'insufficient_data'

            df[f'{metric}_trend_5yr'] = df.groupby(
                'country_code')[metric].transform(calculate_5yr_trend)
            print(f"   ✓ Calculated trends for {metric}")

    print("✅ Time series trends complete\n")
    return df


def calculate_global_rankings(df: pd.DataFrame) -> pd.DataFrame:
    """Calculate global and regional rankings"""
    print("🏆 Calculating global rankings...")

    latest_year_df = df.loc[df.groupby('country_code')['year'].idxmax()].copy()

    metrics = [
        'innovation_index', 'gdp_per_capita', 'internet_penetration_pct',
        'mobile_subs_per_100', 'patent_applications', 'scientific_publications',
        'rd_researchers_per_million', 'rd_spending_pct_gdp'
    ]

    for metric in metrics:
        if metric in latest_year_df.columns:
            latest_year_df[f'{metric}_global_rank'] = latest_year_df[metric].rank(
                method='min', ascending=False, na_option='bottom'
            ).astype('Int64')

            latest_year_df[f'{metric}_regional_rank'] = latest_year_df.groupby('region')[metric].rank(
                method='min', ascending=False, na_option='bottom'
            ).astype('Int64')

            latest_year_df[f'{metric}_percentile'] = latest_year_df[metric].rank(
                pct=True, na_option='bottom'
            ) * 100

            def categorize_tier(percentile):
                if pd.isna(percentile):
                    return 'No Data'
                elif percentile >= 75:
                    return 'Leader'
                elif percentile >= 50:
                    return 'Advanced'
                elif percentile >= 25:
                    return 'Emerging'
                else:
                    return 'Developing'

            latest_year_df[f'{metric}_tier'] = latest_year_df[f'{metric}_percentile'].apply(
                categorize_tier)

            print(f"   ✓ Ranked {metric}")

    ranking_cols = [
        col for col in latest_year_df.columns if '_rank' in col or '_percentile' in col or '_tier' in col]
    rankings_df = latest_year_df[['country_code',
                                  'country_name', 'year'] + ranking_cols].copy()

    print("✅ Global rankings complete\n")
    return rankings_df


def create_regional_aggregates(df: pd.DataFrame) -> pd.DataFrame:
    print("🌍 Creating regional aggregates...")

    metrics = [
        'gdp_per_capita', 'internet_penetration_pct', 'mobile_subs_per_100',
        'patent_applications', 'population', 'scientific_publications',
        'rd_researchers_per_million', 'rd_spending_pct_gdp', 'innovation_index'
    ]

    regional_aggs = []

    for year_val in df['year'].unique():
        year_df = df[df['year'] == year_val]

        for region in year_df['region'].unique():
            if region != 'Unknown':
                region_df = year_df[year_df['region'] == region]

                agg_record = {
                    'region': region,
                    'year': year_val,
                    'country_count': region_df['country_code'].nunique()
                }

                for metric in metrics:
                    if metric in region_df.columns:
                        if metric in ['population', 'patent_applications', 'scientific_publications']:
                            agg_record[f'{metric}_total'] = region_df[metric].sum()

                        agg_record[f'{metric}_mean'] = region_df[metric].mean()
                        agg_record[f'{metric}_median'] = region_df[metric].median()
                        agg_record[f'{metric}_std'] = region_df[metric].std()

                if 'innovation_index' in region_df.columns:
                    top_idx = region_df['innovation_index'].idxmax()
                    if pd.notna(top_idx):
                        agg_record['top_innovator'] = region_df.loc[top_idx,
                                                                    'country_code']
                        agg_record['top_innovator_score'] = region_df.loc[top_idx,
                                                                          'innovation_index']

                regional_aggs.append(agg_record)

    regional_df = pd.DataFrame(regional_aggs)

    print(
        f"   ✓ Created aggregates for {regional_df['region'].nunique()} regions")
    print(f"   ✓ Covering {len(regional_df)} region-year combinations")

    continental_aggs = []

    for year_val in df['year'].unique():
        year_df = df[df['year'] == year_val]

        for continent in year_df['continent'].unique():
            if continent != 'Unknown':
                continent_df = year_df[year_df['continent'] == continent]

                agg_record = {
                    'continent': continent,
                    'year': year_val,
                    'country_count': continent_df['country_code'].nunique()
                }

                for metric in metrics:
                    if metric in continent_df.columns:
                        if metric in ['population', 'patent_applications', 'scientific_publications']:
                            agg_record[f'{metric}_total'] = continent_df[metric].sum(
                            )

                        agg_record[f'{metric}_mean'] = continent_df[metric].mean()
                        agg_record[f'{metric}_median'] = continent_df[metric].median(
                        )

                continental_aggs.append(agg_record)

    continental_df = pd.DataFrame(continental_aggs)

    print(
        f"   ✓ Created aggregates for {continental_df['continent'].nunique()} continents")
    print("✅ Regional aggregates complete\n")

    return regional_df, continental_df


def create_correlation_analysis(df: pd.DataFrame) -> pd.DataFrame:
    print("🔗 Creating correlation analysis...")

    metrics = [
        'gdp_per_capita', 'internet_penetration_pct', 'mobile_subs_per_100',
        'patent_applications', 'scientific_publications',
        'rd_researchers_per_million', 'rd_spending_pct_gdp', 'innovation_index'
    ]

    available_metrics = [m for m in metrics if m in df.columns]
    corr_matrix = df[available_metrics].corr(method='pearson')
    correlations = []

    for i, metric1 in enumerate(available_metrics):
        for j, metric2 in enumerate(available_metrics):
            if i < j:
                corr_value = corr_matrix.loc[metric1, metric2]

                mask = df[metric1].notna() & df[metric2].notna()
                x = df.loc[mask, metric1]
                y = df.loc[mask, metric2]

                if len(x) >= 3:
                    _, p_value = stats.pearsonr(x, y)

                    correlations.append({
                        'metric_1': metric1,
                        'metric_2': metric2,
                        'correlation_coefficient': corr_value,
                        'p_value': p_value,
                        'sample_size': len(x),
                        'is_significant': p_value < 0.05,
                        'strength': (
                            'Very Strong' if abs(corr_value) >= 0.8 else
                            'Strong' if abs(corr_value) >= 0.6 else
                            'Moderate' if abs(corr_value) >= 0.4 else
                            'Weak' if abs(corr_value) >= 0.2 else
                            'Very Weak'
                        ),
                        'direction': 'Positive' if corr_value > 0 else 'Negative'
                    })

    corr_df = pd.DataFrame(correlations)
    corr_df = corr_df.sort_values(
        'correlation_coefficient', key=abs, ascending=False)

    print(f"   ✓ Calculated {len(corr_df)} correlation pairs")
    print("   📊 Top 5 Strongest Correlations:")
    for _, row in corr_df.head(5).iterrows():
        print(
            f"      {row['metric_1']} ↔ {row['metric_2']}: {row['correlation_coefficient']:.3f} ({row['strength']})")

    print("✅ Correlation analysis complete\n")

    return corr_df


def create_fact_table(df: pd.DataFrame, rankings_df: pd.DataFrame) -> pd.DataFrame:
    print("📊 Creating fact table...")

    # Merge rankings into main dataframe
    fact_df = df.merge(
        rankings_df,
        on=['country_code', 'country_name', 'year'],
        how='left'
    )

    # Select final columns for fact table
    fact_columns = [
        # Identifiers
        'record_id', 'country_code', 'country_name', 'year',

        # Dimensions
        'continent', 'region', 'income_group',

        # Core Metrics
        'gdp_per_capita', 'internet_penetration_pct', 'mobile_subs_per_100',
        'patent_applications', 'population', 'scientific_publications',
        'rd_researchers_per_million', 'rd_spending_pct_gdp',

        # Innovation Index
        'innovation_index',

        # Rankings
        'innovation_index_global_rank', 'innovation_index_regional_rank',
        'innovation_index_percentile', 'innovation_index_tier',

        # Trends (YoY changes)
        'gdp_per_capita_yoy_change', 'internet_penetration_pct_yoy_change',
        'mobile_subs_per_100_yoy_change', 'innovation_index_yoy_change',

        # 5-year trends
        'innovation_index_trend_5yr', 'internet_penetration_pct_trend_5yr',

        # Data Quality
        'data_completeness_score', 'is_outlier', 'is_low_quality',

        # Audit
        'processing_timestamp', 'silver_version'
    ]

    # Filter to existing columns
    existing_fact_cols = [
        col for col in fact_columns if col in fact_df.columns]
    fact_df = fact_df[existing_fact_cols]

    print(f"   ✓ Fact table created: {len(fact_df)} records")
    print(f"   ✓ Columns: {len(existing_fact_cols)}")
    print("✅ Fact table complete\n")

    return fact_df


def create_dimension_tables(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    print("📐 Creating dimension tables...")

    # DIM_COUNTRY
    country_dim = df.groupby('country_code').agg({
        'country_name': 'first',
        'continent': 'first',
        'region': 'first',
        'income_group': 'first',
        'population': 'last',
        'gdp_per_capita': 'last'
    }).reset_index()

    country_dim['country_id'] = range(1, len(country_dim) + 1)
    country_dim['is_developed'] = country_dim['income_group'] == 'High income'

    print(f"   ✓ Country dimension: {len(country_dim)} countries")

    years = sorted(df['year'].unique())
    time_dim = pd.DataFrame({
        'date_id': [int(f"{y}0101") for y in years],
        'year': years,
        'decade': [(y // 10) * 10 for y in years],
        'century': [(y // 100) * 100 for y in years],
        'is_current_year': [y == datetime.now().year for y in years],
        'years_ago': [datetime.now().year - y for y in years]
    })

    print(f"   ✓ Time dimension: {len(time_dim)} years")
    print("✅ Dimension tables complete\n")

    return country_dim, time_dim


def save_gold_tables(
    fact_df: pd.DataFrame,
    country_dim: pd.DataFrame,
    time_dim: pd.DataFrame,
    regional_agg: pd.DataFrame,
    continental_agg: pd.DataFrame,
    correlation_df: pd.DataFrame,
    rankings_df: pd.DataFrame
) -> Dict:
    """Save all Gold layer tables to S3"""
    print("💾 Saving Gold layer tables...")

    gold_path = "gold"
    tables_saved = {}

    # Save each table
    tables = {
        'fact_innovation_connectivity': fact_df,
        'dim_country': country_dim,
        'dim_time': time_dim,
        'agg_regional_innovation': regional_agg,
        'agg_continental_innovation': continental_agg,
        'agg_correlation_matrix': correlation_df,
        'country_rankings': rankings_df
    }

    for table_name, table_df in tables.items():
        parquet_path = f"{gold_path}/{table_name}/{table_name}.parquet"
        parquet_buffer = BytesIO()
        table_df.to_parquet(parquet_buffer, engine='pyarrow',
                            compression='snappy', index=False)
        parquet_buffer.seek(0)
        s3.write_file(parquet_path, parquet_buffer,
                      contentType='application/octet-stream')

        csv_path = f"{gold_path}/{table_name}/{table_name}.csv"
        csv_buffer = BytesIO()
        table_df.to_csv(csv_buffer, index=False)
        csv_buffer.seek(0)
        s3.write_file(csv_path, csv_buffer, contentType='text/csv')

        tables_saved[table_name] = {
            'parquet_path': parquet_path,
            'csv_path': csv_path,
            'row_count': len(table_df),
            'column_count': len(table_df.columns)
        }

        print(f"   ✓ Saved {table_name}: {len(table_df)} rows")

    metadata = {
        'gold_layer_created': datetime.now().isoformat(),
        'tables': tables_saved,
        'total_tables': int(len(tables_saved)),

        'fact_table_summary': {
            'total_records': int(len(fact_df)),
            'countries': int(fact_df['country_code'].nunique()),
            'years': int(fact_df['year'].nunique()),
            'year_range': f"{int(fact_df['year'].min())}-{int(fact_df['year'].max())}"
        },

        'innovation_index_summary': {
            'countries_with_index': int(fact_df['innovation_index'].notna().sum()),
            'mean_index': float(fact_df['innovation_index'].mean()),
            'top_5_countries': [
                {
                    'country_name': str(row['country_name']),
                    'year': int(row['year']),
                    'innovation_index': float(row['innovation_index'])
                }
                for _, row in fact_df.nlargest(
                    5, 'innovation_index'
                ).iterrows()
            ] if 'innovation_index' in fact_df.columns else []
        }
    }

    metadata_path = f"{gold_path}/_metadata.json"
    s3.write_file(metadata_path, metadata)

    print(f"   ✓ Metadata saved to: {metadata_path}")
    print("✅ All Gold tables saved successfully\n")

    return metadata


def load():
    silver_df = load_silver_data()
    # Task 1: Calculate Innovation Index
    df_with_index = calculate_innovation_index(silver_df)

    # Task 2: Calculate Time Series Trends
    df_with_trends = calculate_time_series_trends(df_with_index)

    # Task 3: Calculate Global Rankings
    rankings_df = calculate_global_rankings(df_with_trends)

    # Task 4: Create Regional Aggregates
    regional_agg, continental_agg = create_regional_aggregates(df_with_trends)

    # Task 5: Create Correlation Analysis
    correlation_df = create_correlation_analysis(df_with_trends)

    # Task 6: Create Fact Table
    fact_df = create_fact_table(df_with_trends, rankings_df)

    # Task 7: Create Dimension Tables
    country_dim, time_dim = create_dimension_tables(df_with_trends)

    # Task 8: Save All Tables
    metadata = save_gold_tables(
        fact_df, country_dim, time_dim,
        regional_agg, continental_agg,
        correlation_df, rankings_df
    )

    print("="*70)
    print("📊 GOLD LAYER SUMMARY")
    print("="*70)
    print(
        f"Fact Table Records:        {metadata['fact_table_summary']['total_records']:,}")
    print(
        f"Countries Analyzed:        {metadata['fact_table_summary']['countries']}")
    print(
        f"Years Covered:             {metadata['fact_table_summary']['year_range']}")
    print(f"Total Tables Created:      {metadata['total_tables']}")
    print(f"\n📈 Innovation Index:")
    print(
        f"Mean Index Score:          {metadata['innovation_index_summary']['mean_index']:.2f}")
    print(
        f"Countries with Index:      {metadata['innovation_index_summary']['countries_with_index']}")

    if metadata['innovation_index_summary']['top_5_countries']:
        print(f"\n🏆 Top 5 Innovators:")
        for i, country in enumerate(metadata['innovation_index_summary']['top_5_countries'], 1):
            print(
                f"   {i}. {country['country_name']}: {country['innovation_index']:.2f}")

    print("="*70)
    print(f"✅ Gold transformation completed successfully!")
    print(f"End Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)
