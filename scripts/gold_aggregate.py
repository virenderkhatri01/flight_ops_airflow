import pandas as pd  # Used for reading CSV files and performing data aggregation
from pathlib import Path  # Used to create and manipulate file paths


def run_gold_aggregate(**context):
    """
    Gold Layer Aggregation Task

    - Read the cleaned Silver layer CSV file.
    - Perform business-level aggregations.
    - Save the aggregated data to the Gold layer.
    - Push the Gold file path to XCom for the next task
      (loading into Snowflake).
    """

    # Retrieve the Silver file path from XCom.
    # This path was stored by the 'silver_transform' task.
    silver_file = context["ti"].xcom_pull(
        key="silver_file", task_ids="silver_transform"
    )

    # Read the Silver CSV file into a Pandas DataFrame.
    df = pd.read_csv(silver_file)

    # Aggregate flight data by country.
    #
    # For each origin_country calculate:
    # 1. Total number of flights
    # 2. Average flight velocity
    # 3. Number of aircraft currently on the ground
    agg = (
        df.groupby("origin_country")
        .agg(
            total_flights=("icao24", "count"),  # Count aircraft records
            avg_velocity=("velocity", "mean"),  # Average aircraft speed
            on_ground=("on_ground", "sum"),  # Count aircraft on the ground
        )
        .reset_index()  # Convert origin_country from index back to a normal column
    )

    # Create the Gold layer file path by replacing
    # 'silver' with 'gold' in the existing file path.
    #
    # Example:
    # /data/silver/flights_silver_20260701.csv
    #
    # becomes
    #
    # /data/gold/flights_gold_20260701.csv
    gold_path = Path(silver_file.replace("silver", "gold"))

    # Store the Gold file path in XCom.
    # The next task (Snowflake load) will retrieve this path.
    context["ti"].xcom_push(key="gold_file", value=str(gold_path))

    # Save the aggregated DataFrame as a CSV file.
    # index=False prevents writing the DataFrame index
    # as an extra column in the output file.
    agg.to_csv(gold_path, index=False)
