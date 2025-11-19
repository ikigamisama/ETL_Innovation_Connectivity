
import os
import hashlib
import json
import pandas as pd
import requests
from tools.S3 import S3
from io import BytesIO

from datetime import datetime, timedelta

s3 = S3("innovation-connectivity")
ingestion_date = datetime.now()
year = ingestion_date.year
month = f"{ingestion_date.month:02d}"
day = f"{ingestion_date.day:02d}"


def compute_md5(bytes_io):
    """Compute MD5 hash of a file"""
    hash_md5 = hashlib.md5()
    bytes_io.seek(0)
    for chunk in iter(lambda: bytes_io.read(4096), b""):
        hash_md5.update(chunk)
    bytes_io.seek(0)  # Reset pointer after reading
    return hash_md5.hexdigest()


def compute_md5_bytes(bytes_data):
    hash_md5 = hashlib.md5()
    hash_md5.update(bytes_data)
    return hash_md5.hexdigest()


def extract_dataset(dataset_name, url):
    response = requests.get(url)
    response.raise_for_status()

    df = pd.read_csv(BytesIO(response.content))

    s3_path = f"/bronze/{dataset_name}/year={year}/month={month}/day={day}/bronze_{dataset_name}_raw.csv"

    csv_bytes = BytesIO()
    df.to_csv(csv_bytes, index=False)

    file_hash = compute_md5(csv_bytes)

    s3.write_file(s3_path, csv_bytes, contentType='text/csv')

    metadata = {
        "file_name": f"bronze_{dataset_name}_raw.csv",
        "file_hash": file_hash,
        "row_count": len(df),
        "file_size_bytes": csv_bytes.getbuffer().nbytes,
        "source_url": url,
        "extraction_timestamp": ingestion_date.isoformat()
    }

    metadata_path = s3_path.replace(
        f"bronze_{dataset_name}_raw.csv", "_metadata.json")
    s3.write_file(metadata_path, metadata)

    print(f"Dataset '{dataset_name}' extracted and uploaded to S3.")
    print(f"Metadata saved to '{metadata_path}'.")


def create_bronze_master_metadata():
    prefix = "bronze/"
    master_output_path = "bronze/bronze_innovation_connectivity_raw.csv"

    all_objects = s3.list_objects(prefix=prefix)
    metadata_files = [f for f in all_objects if f.endswith("_metadata.json")]

    records = []
    for meta_path in metadata_files:
        meta = s3.read_json(meta_path)
        if not meta:
            continue

        meta["extraction_id"] = datetime.now().strftime("%Y%m%d%H%M%S%f")
        meta["metadata_path"] = meta_path

        records.append(meta)

    df = pd.DataFrame(records)
    df["master_created_timestamp"] = datetime.now().isoformat()

    csv_bytes = df.to_csv(index=False).encode("utf-8")

    s3.write_file(
        object_name=master_output_path,
        data=csv_bytes,
        contentType="text/csv"
    )

    print(f"✅ Master Bronze metadata saved to: {master_output_path}")


def validate_bronze_data():
    master_metadata_path = "bronze/bronze_innovation_connectivity_raw.csv"

    # -----------------------------------------
    # STEP 1: Load metadata from S3
    # -----------------------------------------
    try:
        obj = s3.get_object(master_metadata_path)
        master_content = obj['Body'].read()
        master_df = pd.read_csv(BytesIO(master_content))
        print(f"✅ Loaded master metadata: {len(master_df)} datasets")

    except Exception as e:
        print(f"❌ CRITICAL: Failed to load master metadata: {e}")
        raise Exception(
            f"Master metadata not found at: {master_metadata_path}")

    # -----------------------------------------
    # STEP 2: Setup validation result structure
    # -----------------------------------------
    ingestion_date = datetime.now()
    year = ingestion_date.year
    month = f"{ingestion_date.month:02d}"
    day = f"{ingestion_date.day:02d}"

    validation_results = {
        "validation_timestamp": ingestion_date.isoformat(),
        "total_datasets": len(master_df),
        "validated_datasets": 0,
        "failed_datasets": 0,
        "warnings": [],
        "errors": [],
        "dataset_details": []
    }

    # -----------------------------------------
    # STEP 3: Per Dataset Validation
    # -----------------------------------------
    for idx, row in master_df.iterrows():

        dataset_name = (
            row['file_name']
            .replace("bronze_", "")
            .replace("_raw.csv", "")
        )

        print(f"\n📊 Validating dataset: {dataset_name}")

        dataset_report = {
            "dataset_name": dataset_name,
            "file_name": row["file_name"],
            "checks_passed": [],
            "checks_failed": [],
            "warnings": [],
            "status": "UNKNOWN"
        }

        metadata_path = row["metadata_path"]
        csv_path = metadata_path.replace("_metadata.json", row["file_name"])

        # -------------------------------------
        # CHECK 1: Can we read the CSV?
        # -------------------------------------
        print(f"  ✓ Check 1: File exists and readable...")

        try:
            obj = s3.get_object(csv_path)
            csv_bytes = obj['Body'].read()
            df = pd.read_csv(BytesIO(csv_bytes))
            dataset_report["checks_passed"].append("file_exists_and_readable")

        except Exception as e:
            msg = f"File cannot be read: {csv_path} -> {str(e)}"
            dataset_report["checks_failed"].append(msg)
            dataset_report["status"] = "FAILED"
            validation_results["errors"].append(msg)
            validation_results["failed_datasets"] += 1
            validation_results["dataset_details"].append(dataset_report)
            print(f"    ❌ FAILED: {msg}")
            continue

        print(f"    ✅ Loaded {len(df)} rows")

        # -------------------------------------
        # CHECK 2: Row count validation
        # -------------------------------------
        print(f"  ✓ Check 2: Row count validation...")
        actual = len(df)
        expected = int(row['row_count'])
        tolerance = 10

        if abs(actual - expected) <= tolerance:
            dataset_report["checks_passed"].append(
                f"row_count_match (actual={actual}, expected={expected})"
            )
            print(f"    ✅ Row count OK")
        else:
            msg = (
                f"Row count mismatch: actual={actual}, expected={expected}"
            )
            dataset_report["warnings"].append(msg)
            validation_results["warnings"].append(msg)
            print(f"    ⚠️ WARNING: {msg}")

        # -------------------------------------
        # CHECK 3: MD5 Hash Check
        # -------------------------------------
        print(f"  ✓ Check 3: MD5 integrity check...")

        actual_hash = compute_md5_bytes(csv_bytes)
        expected_hash = row["file_hash"]

        if actual_hash == expected_hash:
            dataset_report["checks_passed"].append("file_hash_match")
            print(f"    ✅ MD5 hash OK")
        else:
            msg = (
                f"MD5 mismatch: actual={actual_hash[:8]}, expected={expected_hash[:8]}"
            )
            dataset_report["warnings"].append(msg)
            validation_results["warnings"].append(msg)
            print(f"    ⚠️ WARNING: {msg}")

        # -------------------------------------
        # CHECK 4: Required Columns
        # -------------------------------------
        print(f"  ✓ Check 4: Required columns present...")

        required = ["Entity", "Code", "Year"]
        missing = [c for c in required if c not in df.columns]

        if not missing:
            dataset_report["checks_passed"].append("required_columns_present")
            print(f"    ✅ Required columns OK")
        else:
            msg = f"Missing required columns: {missing}"
            dataset_report["checks_failed"].append(msg)
            validation_results["errors"].append(msg)
            print(f"    ❌ FAILED: {msg}")

        # -------------------------------------
        # CHECK 5: Minimum Row Count
        # -------------------------------------
        print(f"  ✓ Check 5: Minimum rows...")

        if len(df) >= 100:
            dataset_report["checks_passed"].append("min_rows_met")
            print(f"    ✅ Enough rows")
        else:
            msg = f"Too few rows: {len(df)} < 100"
            dataset_report["checks_failed"].append(msg)
            validation_results["errors"].append(msg)
            print(f"    ❌ FAILED: {msg}")

        # -------------------------------------
        # CHECK 6: Year column valid
        # -------------------------------------
        print(f"  ✓ Check 6: Year column validation...")

        if "Year" in df.columns:
            bad = pd.to_numeric(df["Year"], errors="coerce").isna().sum()
            if bad == 0:
                dataset_report["checks_passed"].append("year_valid")
                print("    ✅ Year column OK")
            else:
                msg = f"{bad} non-numeric years detected"
                dataset_report["warnings"].append(msg)
                validation_results["warnings"].append(msg)
                print(f"    ⚠️ WARNING: {msg}")

        # -------------------------------------
        # CHECK 7: Metric Column Exists
        # -------------------------------------
        print(f"  ✓ Check 7: Metric column validation...")

        standard = ["Entity", "Code", "Year", "owid_region"]
        metrics = [c for c in df.columns if c not in standard]

        if metrics:
            metric = metrics[0]
            complete = df[metric].notnull().mean() * 100
            dataset_report["checks_passed"].append(
                f"metric_column={metric} ({complete:.1f}% complete)"
            )
            print(f"    ✅ Metric '{metric}' found ({complete:.1f}% complete)")
        else:
            msg = "No metric column found"
            dataset_report["checks_failed"].append(msg)
            validation_results["errors"].append(msg)
            print(f"    ❌ FAILED: {msg}")

        # -------------------------------------
        # FINAL DATASET STATUS
        # -------------------------------------
        if dataset_report["checks_failed"]:
            dataset_report["status"] = "FAILED"
            validation_results["failed_datasets"] += 1
        elif dataset_report["warnings"]:
            dataset_report["status"] = "PASSED_WITH_WARNINGS"
            validation_results["validated_datasets"] += 1
        else:
            dataset_report["status"] = "PASSED"
            validation_results["validated_datasets"] += 1

        validation_results["dataset_details"].append(dataset_report)

    # -----------------------------------------
    # STEP 4: SUMMARY OUTPUT
    # -----------------------------------------
    print("\n" + "=" * 60)
    print("📋 VALIDATION SUMMARY")
    print("=" * 60)
    print(f"Total datasets:  {validation_results['total_datasets']}")
    print(f"Passed:          {validation_results['validated_datasets']}")
    print(f"Failed:          {validation_results['failed_datasets']}")
    print(f"Warnings:        {len(validation_results['warnings'])}")
    print(f"Errors:          {len(validation_results['errors'])}")

    # -----------------------------------------
    # STEP 5: Save Validation Report to S3
    # -----------------------------------------
    report_path = f"bronze/validation_report_{year}{month}{day}.json"
    s3.write_file(report_path, validation_results)
    print(f"💾 Validation report saved to: {report_path}")

    # -----------------------------------------
    # STEP 6: Pipeline Status
    # -----------------------------------------
    if validation_results["failed_datasets"] > 0:
        validation_results["overall_status"] = "FAILED"
        raise Exception("❌ Bronze validation failed. Stop pipeline.")
    elif validation_results["warnings"]:
        validation_results["overall_status"] = "PASSED_WITH_WARNINGS"
    else:
        validation_results["overall_status"] = "PASSED"

    return validation_results
