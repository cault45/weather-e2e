import requests
import json
import pandas as pd
import yaml
import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

CONFIG_DIR = PROJECT_ROOT / "config"
DATA_DIR = PROJECT_ROOT / "data"

METADATA_FILE = CONFIG_DIR / "metadata.yml"
DATATYPE_FILE = CONFIG_DIR / "datatype_config.json"

RAW_JSON = DATA_DIR / "raw" / "raw_weather.json"
SILVER_PARQUET = DATA_DIR / "silver" / "validated_silver.parquet"

def setup_logging():

    # Set up logging for pipeline
    if logger.handlers:
        return
    logger.setLevel(logging.INFO)
    console_handler = logging.StreamHandler()
    file_handler = logging.FileHandler("pipeline.log", mode='a', encoding='utf-8')
    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s",
                                  datefmt="%Y-%m-%d %H:%M:%S")
    console_handler.setFormatter(formatter)
    file_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

def get_api(locations):

    # If api json exists then load it
    if os.path.exists(RAW_JSON):
        with open(RAW_JSON) as f:
            data = json.load(f)
        df = pd.DataFrame(data)
        return df
    # Call api if json file doesn't exist
    else:
        url = "https://api.open-meteo.com/v1/forecast"
        weather_dfs = []

        for location in locations:
            response = requests.get(f"{url}?latitude={location['lat']}&longitude={location['lon']}&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation,visibility,rain,cloud_cover")
            response.raise_for_status()
            weather = response.json()
            df = pd.DataFrame(weather["hourly"])
            df["location_id"] = location["location_id"]
            df["city"] = location["city"]
            weather_dfs.append(df)

        logger.info("API returned")

    return weather_dfs

def bronze(weather_dfs):

    # Concat weather dfs from api
    df = pd.concat(weather_dfs)

    # Convert df to json
    df_json = df.to_json(RAW_JSON, orient="records", indent=4)

    return df

def numeric_conversion(series):
    # Convert series to numeric
    return pd.to_numeric(series, errors="coerce")

def datetime_conversion(series):
    # Convert series to datetime
    return pd.to_datetime(series, errors="coerce")

def string_conversion(series):
    # Convert series to string
    return series.astype(str)


def rename_columns(df, column_mapping):

    # Rename columns to defined mapping
    df = df.rename(columns=column_mapping)

    return df


# def schema_validation(df, config):
def schema_validation(df, config):

    # Arrange set of columns for expected and actual
    expected = set(config["expected_columns"])

    # For full api code run
    actual = set(df.columns)

    # Get required columns into set
    required = set(config["required_columns"])

    # Check differences for expected
    exp_diff = expected.difference(actual)

    # Check differences for actual
    act_diff = actual.difference(expected)

    # If length > 0 then source data has extra columns
    if len(act_diff) > 0:
        logger.warning(f"Extra columns showing in source data: {act_diff}")

    req_diff = exp_diff.intersection(required)

    # If length > 0 then required / expected columns are missing from the source data, error raised if required are missing
    if len(req_diff) > 0:
        raise ValueError(
            f"Required columns missing from source table: {req_diff}"
        )
    elif len(exp_diff) > 0:
        logger.warning(f"Expected columns missing from source table: {exp_diff}")

    logger.info("Schema validation checks completed")


def datatype_validation_conversion(df, config, datatype, validation_report):

    # Get datatypes of df fileds into dict and convert to string
    actual_dtypes = df.dtypes.to_dict()

    for k in actual_dtypes:
        actual_dtypes[k] = str(df.dtypes[k])

    normalised_dtypes = {}

    # Convert datatype name to normalised name
    for k, v in actual_dtypes.items():
        if v in datatype:
            normalised_dtypes[k] = datatype[v]
        else:
            normalised_dtypes[k] = "unknown"

    # Dict to assign datatype to function to call
    data_conversion = {"float": numeric_conversion, "datetime": datetime_conversion, "string": string_conversion}

    # Get pre-conversion nulls
    null_counts = df.isna().sum().to_dict()

    # try converting to prescribed data type
    unexpected_columns = []

    # Logic for datatype conversion
    for col in df.columns:
        expected_type = config["data_types"].get(col)
        # Checks column exists
        if expected_type is None:
            unexpected_columns.append(col)
            continue
        original = df[col].copy()

        # Setup default report entries for column
        validation_report[col] = {
            "data_types": {
                "expected": expected_type,
                "actual": normalised_dtypes[col]
                },
            "conversion": {"fail_count": 0, "fail_detail": []},
            "constraints": {"fail_count": 0, "fail_detail": []},
            "time_series": {"fail_count": 0, "fail_detail": []}
        }
        # Check whether current column datatype matches expected schema
        if expected_type != normalised_dtypes[col]:
            column_conversion_detail = []

            # Retrieve appropriate conversion function for expected datatype
            convert_func = data_conversion.get(expected_type)
            if convert_func is None:
                logger.error(f"No conversion function defined for data type '{expected_type}'")
                raise ValueError(f"No conversion function defined for data type '{expected_type}'")

            # Attempt to convert the column to the expected data type
            converted = convert_func(original)

            # Identify calues that failed conversion before and after conversion
            conversion_mask = (original.notna()) & (converted.isna())

            # Replace the original column with the converted values
            df[col] = converted
            # Capture details of each failed conversion for reporting
            for row, value in original[conversion_mask].items():
                column_conversion_detail.append({
                    "row": row,
                    "column": col,
                    "original_value": value
                })

            # Record conversion failures in the validation report
            validation_report[col]["conversion"]["fail_count"] = int(conversion_mask.sum())
            validation_report[col]["conversion"]["fail_detail"] = column_conversion_detail

    # Record dataset-level validation results
    validation_report["dataset"]["unexpected_columns"] = unexpected_columns
    validation_report["dataset"]["pre_conversion_null_count"] = null_counts

    logger.info("Datatype validation and conversion complete")
    return validation_report


def constraint_validation(df, config, validation_report):

    # Investigate for values outside contraints
    for col, constraint in config["constraints"].items():
        # Check required constraint column exists in source data
        if col not in df.columns:
            raise ValueError(
                f"Constraint column {col} missing from source data."
                f"Check that {col} is listed in required_columns in metadata.yml"
            )
        column_constraint_detail = []
        column_time_detail = []

        # Logic for constraints containing min and max
        if "min" in constraint and "max" in constraint:
            series = df[col]
            outside_constraints = (series < constraint["min"]) | (series > constraint["max"])

            # Add outside values to detail list
            for row, value in series[outside_constraints].items():
                column_constraint_detail.append({
                    "row": row,
                    "column": col,
                    "offending_value": value
                })

            # Update validation report
            validation_report[col]["constraints"]["fail_count"] = int(outside_constraints.sum())
            validation_report[col]["constraints"]["fail_detail"] = column_constraint_detail

        # Logic for time contraint fields
        if col in config["time_column"]:
            series = df[col]
            min_date = pd.to_datetime(constraint.get("min_date", "2025-01-01"))
            now = pd.Timestamp.now()
            timestamp_mask = (series > now) | (series < min_date)
            for row, value in series[timestamp_mask].items():
                column_time_detail.append({
                    "row": row,
                    "column": col,
                    "offending_value": value
                })

            # Update validation report
            validation_report[col]["time_series"]["fail_count"] = int(timestamp_mask.sum())
            validation_report[col]["time_series"]["fail_detail"] = column_time_detail

            # Define full range of missing times
            start = min_date
            full_range = pd.date_range(start=start, end=now, freq="h")
            missing_times = full_range.difference(series.dropna())
            validation_report["dataset"]["time_series_summary"] = {
                "missing_count": len(missing_times),
                "is_sorted": bool(series.is_monotonic_increasing)
                    }

    logger.info("Column constraint validation complete")
    return validation_report


def duplicate_validation(df, config, validation_report):

    # Identify duplicates on specified columns
    unique_columns = config["unique_columns"]
    df_duplicates = df.duplicated(subset=unique_columns, keep=False)

    # Convert bool series to df
    duplicate_values = df[df_duplicates]
    duplicate_detail = {}

    # Add detail to list
    for key, group in duplicate_values.groupby(unique_columns):
        duplicate_detail[str(key)] = {
            "count": len(group),
            "rows": group.index.tolist()
        }

    # Update validation report
    validation_report["dataset"]["duplicates"] = {
        "total_duplicate_count": int(df_duplicates.sum()),
        "unique_duplicate_count": len(duplicate_detail),
        "duplicate_detail": duplicate_detail
    }

    # Drop duplicate entries and keep the latest
    df = df.drop_duplicates(subset=unique_columns, keep="last")

    logger.info("Duplication validation complete")
    return df, validation_report


def silver(df, config, datatype):

    schema_validation(df, config)

    # Column mapping to rename columns
    column_mapping = {
        "temperature_2m": "temperature",
        "relative_humidity_2m": "humidity",
        "wind_speed_10m": "wind_speed"
    }

    df = rename_columns(df, column_mapping)

    validation_report = {}
    validation_report["dataset"] = {}

    # Run validation functions
    validation_report = datatype_validation_conversion(df, config, datatype, validation_report)
    validation_report = constraint_validation(df, config, validation_report)
    df, validation_report = duplicate_validation(df, config, validation_report)

    logger.info(f"Validation complete - {len(df)} rows processed")
    print(df.head())

    return df, validation_report

def identify_inserts_and_matches(df_clean, df_existing, unique_columns):

    cols = df_clean.columns

    # Merge df_clean and df_existing on unique columns to get table of matches
    merged_rows = df_clean.merge(df_existing, how="inner", on=unique_columns, suffixes=("_match", "_exist"))

    # Left merge to determine rows not in df_existing
    inserts = df_clean.merge(df_existing, how="left", on=unique_columns, indicator=True, suffixes=("", "_exist"))

    # Filter for left_only in _merge column to get insert population
    inserts = inserts[inserts["_merge"] == "left_only"][cols]

    return inserts, merged_rows


def compare_matching_rows(merged_rows):

    # Remove column suffix where equals _match
    columns = [c.replace("_match", "") for c in merged_rows.columns if c.endswith("_match")]

    # Create bool column to check columns are equal
    for c in columns:
        merged_rows[f"{c}_is_equal"] = merged_rows[f"{c}_match"].eq(merged_rows[f"{c}_exist"])

    equal_cols = merged_rows.columns[merged_rows.columns.str.endswith("_is_equal")]

    # Verify if all rows are identical
    merged_rows["identical_flag"] = merged_rows[equal_cols].all(axis=1)

    return merged_rows

def build_final_silver(merged_rows, inserts, df_existing, unique_columns):

    # Drop where flag = True and redundant columns from incremental loading and rename remaining that still have suffix
    drop_columns = [c for c in merged_rows.columns if c.endswith("_exist") or c.endswith("_is_equal") or c == "identical_flag"]
    merged_final = merged_rows[merged_rows["identical_flag"] == False].drop(columns=drop_columns)
    merged_final.columns = merged_final.columns.str.replace("_match", "")

    # Retrieve unchanged population of existing rows
    exist_cols = df_existing.columns
    existing_unchanged = df_existing.merge(merged_final, how="left", on=unique_columns, indicator=True, suffixes=("", "_other"))
    existing_unchanged = existing_unchanged[existing_unchanged["_merge"] == "left_only"][exist_cols]

    # Merge the three dfs into one silver table
    dfs = [merged_final, inserts, existing_unchanged]
    df_silver = pd.concat(dfs).reset_index(drop=True).sort_values(by=unique_columns)
    df_silver = df_silver.rename(columns={"temperature_2m": "temperature", "relative_humidity_2m": "humidity", "wind_speed_10m": "wind_speed"})

    return df_silver

def update_merge_metrics(validation_report, merged_rows, inserts):

    # Update validation report with merged metrics
    validation_report["merged_data"] = {
        "updated_count": int((~merged_rows["identical_flag"]).sum()),
        "unchanged_count": int(merged_rows["identical_flag"].sum()),
        "insert_count": len(inserts)
    }


def merge_data(df_clean, df_existing, validation_report, config):

    # Define key column(s)
    unique_columns = config["unique_columns"]

    # Create masks for inserts and matches
    inserts, merged_rows = identify_inserts_and_matches(
        df_clean,
        df_existing,
        unique_columns
    )

    # Identify col
    merged_rows = compare_matching_rows(merged_rows)

    # Construct final silver table
    df_silver = build_final_silver(merged_rows, inserts, df_existing, unique_columns)

    # Update validation report
    update_merge_metrics(validation_report, merged_rows, inserts)

    logger.info("Merge and insert completed, final silver table ready")

    return df_silver, validation_report


def create_location_dim(locations):

    # Create dimension table for locations
    city_and_country = {"Berlin": "Germany", "London": "United Kingdom", "Paris": "France"}

    dim_location = pd.DataFrame(locations)
    dim_location["country"] = dim_location["city"].map(city_and_country)

    dim_location["location_key"] = dim_location.index + 1

    return dim_location


def create_date_dim(df_silver):

    # Create dimension table for dates
    dates = pd.date_range(
        start=(df_silver["time"]).min(),
        end=(df_silver["time"]).max()
    )

    season_map = {
    12: "Winter",
    1: "Winter",
    2: "Winter",
    3: "Spring",
    4: "Spring",
    5: "Spring",
    6: "Summer",
    7: "Summer",
    8: "Summer",
    9: "Autumn",
    10: "Autumn",
    11: "Autumn",
    }

    dim_date = pd.DataFrame({"full_date": dates})

    dim_date["date_key"] = dim_date["full_date"].dt.strftime("%Y%m%d").astype(int)
    dim_date["year"] = dim_date["full_date"].dt.year
    dim_date["year_month"] = dim_date["full_date"].dt.strftime("%Y-%m")
    dim_date["month"] = dim_date["full_date"].dt.month
    dim_date["month_name"] = dim_date["full_date"].dt.month_name()
    dim_date["day_of_month"] = dim_date["full_date"].dt.day
    dim_date["week_number"] = dim_date["full_date"].dt.isocalendar().week
    dim_date["quarter"] = dim_date["full_date"].dt.quarter
    dim_date["day_name"] = dim_date["full_date"].dt.day_name()
    dim_date["is_weekend"] = dim_date["full_date"].dt.weekday >= 5
    dim_date["season"] = dim_date["month"].map(season_map)

    dim_date = dim_date[["date_key", "year_month", "full_date", "year", "month", "month_name", "day_of_month", "week_number", "quarter", "day_name", "is_weekend", "season"]]

    return dim_date


def create_weather_fact(df_silver, dim_date, dim_location):

    # Create fact for weather
    fact_weather = df_silver.copy()
    fact_weather["date"] = fact_weather["time"].dt.normalize()

    fact_weather = fact_weather.merge(dim_location[["location_key", "city"]], how="left", on="city")
    fact_weather = fact_weather.merge(dim_date[["date_key", "full_date"]], how="left", left_on="date", right_on="full_date")
    fact_weather = fact_weather.drop(columns=["location_id", "full_date", "city"])

    return fact_weather

def main():

    # Initialise logging
    setup_logging()

    # Open metadata file and raise error if not found
    try:
        with open(METADATA_FILE, "r") as f1:
            config = yaml.safe_load(f1)
    except FileNotFoundError:
        logger.error("Config file 'metadata.yml' not found")
        raise
    except yaml.YAMLError as e:
        raise ValueError(f"Invalid YAML in metadata.yml: {e}")

    # use on test runs only
    # try:
    #     with open(RAW_JSON, "r") as f2:
    #         raw_weather = json.load(f2)
    # except FileNotFoundError:
    #     logger.error("JSON file 'raw_weather.json' not found")
    #     raise
    # except json.JSONDecodeError as e:
    #     raise ValueError(f"Invalid JSON in raw_weather.json: {e}")

    # Open datatype json and raise error if not found
    try:
        with open(DATATYPE_FILE, "r") as f3:
            datatype = json.load(f3)
    except FileNotFoundError:
        logger.error("Datatype config file 'datatype_config.json' not found")
        raise
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON in datatype_config.json: {e}")

    # Verify time column count (must be 1)
    if len(config["time_column"]) != 1:
        raise ValueError("Exactly one time column must be defined")

    # Details for api parameters
    locations = [
        {"location_id": 1, "city": "Berlin", "lat": 52.52, "lon": 13.41},
        {"location_id": 2, "city": "London", "lat": 51.51, "lon": -0.13},
        {"location_id": 3, "city": "Paris", "lat": 48.86, "lon": 2.35}
    ]

    # Call api based on location data
    weather_dfs = get_api(locations)

    # If first run or raw_weather doesn't exist this will run bronze
    if not os.path.exists(RAW_JSON):
        weather_dfs = bronze(weather_dfs)
    # else:
    #     df_bronze = pd.concat(weather_dfs)

    # Run silver
    df_clean, validation_report = silver(weather_dfs, config, datatype)

    if os.path.exists(SILVER_PARQUET):
        df_existing = pd.read_parquet(SILVER_PARQUET)
        df_silver, validation_report = merge_data(df_clean, df_existing, validation_report, config)
        df_silver.to_parquet(SILVER_PARQUET)
    else:
        df_clean.to_parquet(SILVER_PARQUET)
        df_silver = df_clean.copy()

    dim_location = create_location_dim(locations)
    dim_date = create_date_dim(df_silver)
    fact_weather = create_weather_fact(df_silver, dim_date, dim_location)



if __name__ == "__main__":
    main()




