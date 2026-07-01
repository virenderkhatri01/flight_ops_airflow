import json  # Used to read JSON files
import pandas as pd  # Used for data manipulation and DataFrame operations
from pathlib import Path  # Used to create and manage file paths


def run_silver_transform(**context):
    """
    Silver Layer Transformation Task

    - Read the raw Bronze JSON file.
    - Convert it into a Pandas DataFrame.
    - Select only the required columns.
    - Save the cleaned data as a CSV file in the Silver layer.
    - Push the Silver file path to XCom for downstream tasks.
    """

    # Get the DAG execution date in YYYYMMDD format.
    # Example: 20260701
    execution_date = context["ds_nodash"]

    # Retrieve the Bronze file path from XCom.
    # This file path was pushed by the 'bronze_ingest' task.
    bronze_file = context["ti"].xcom_pull(key="bronze_file", task_ids="bronze_ingest")

    # Stop execution if the Bronze file path was not found.
    if not bronze_file:
        raise ValueError("Bronze file path not found in XCom")

    # Create the Silver directory if it does not already exist.
    silver_path = Path("/opt/airflow/data/silver")
    silver_path.mkdir(parents=True, exist_ok=True)

    # Open and read the Bronze JSON file.
    with open(bronze_file) as f:
        raw = json.load(f)

    # Convert the "states" array from the JSON into a Pandas DataFrame.
    # OpenSky API returns flight information under the "states" key.
    df_raw = pd.DataFrame(raw["states"])

    # Assign meaningful column names to the DataFrame.
    # The API returns data as a list without column names.
    df_raw.columns = [
        "icao24",  # Aircraft unique ICAO identifier
        "callsign",  # Flight callsign
        "origin_country",  # Country of origin
        "time_position",  # Last position update time
        "last_contact",  # Last contact timestamp
        "longitude",  # Aircraft longitude
        "latitude",  # Aircraft latitude
        "baro_altitude",  # Barometric altitude
        "on_ground",  # Whether aircraft is on the ground
        "velocity",  # Aircraft speed
        "true_track",  # Direction of travel
        "vertical_rate",  # Climb/descent rate
        "sensors",  # Sensor information
        "geo_altitude",  # GPS altitude
        "squawk",  # Transponder code
        "spi",  # Special Position Identification flag
        "position_source",  # Source of position information
    ]

    # Select only the columns required for downstream processing.
    # This is the cleaned Silver dataset.
    df = df_raw[["icao24", "origin_country", "velocity", "on_ground"]]

    # Create the output file name using the execution date.
    # Example: flights_silver_20260701.csv
    output_file = silver_path / f"flights_silver_{execution_date}.csv"

    # Save the cleaned DataFrame as a CSV file.
    # index=False prevents writing the DataFrame index as an extra column.
    df.to_csv(output_file, index=False)

    # Store the Silver file path in XCom.
    # The next task (Gold aggregation) will retrieve this path.
    context["ti"].xcom_push(key="silver_file", value=str(output_file))
