import requests  # Used to make HTTP requests to APIs
import json  # Used to work with JSON data
from datetime import datetime  # Used to generate timestamp for file name
from pathlib import Path  # Used to work with file paths in an OS-independent way

# URL of the OpenSky Network API that returns the current state of all flights
URL = "https://opensky-network.org/api/states/all"


def run_bronze_ingestion(**context):
    """
    Bronze Layer Ingestion Task

    - Fetch flight data from the OpenSky API.
    - Save the raw JSON response to the Bronze layer.
    - Push the file path to XCom so downstream tasks can access it.
    """

    # Send a GET request to the API with a timeout of 30 seconds
    response = requests.get(URL, timeout=30)

    # Raise an exception if the API request failed (e.g., 404, 500)
    response.raise_for_status()

    # Convert the JSON response into a Python dictionary
    data = response.json()

    # Generate a UTC timestamp to create a unique file name
    timestamp = datetime.utcnow().strftime("%Y%m%d%H%M%S")

    # Create the output file path in the Bronze layer
    # Example: /opt/airflow/data/bronze/flights_20260701103045.json
    path = Path(f"/opt/airflow/data/bronze/flights_{timestamp}.json")

    # Write the raw API response to the JSON file
    with open(path, "w") as f:
        json.dump(data, f)

    # Push the file path to XCom so downstream Airflow tasks
    # (such as the Silver transformation task) can retrieve it
    context["ti"].xcom_push(key="bronze_file", value=str(path))
