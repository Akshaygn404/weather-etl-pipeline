from airflow.decorators import dag, task
from datetime import datetime
import sys
from pathlib import Path
import json

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.append(str(PROJECT_ROOT))
from scripts.weather_api import load_cities, get_weather


@dag(
    dag_id="weather_ingestion",
    start_date=datetime(2026, 7, 1),
    schedule=None,
    catchup=False,
    tags=["weather"],
)
def weather_ingestion():

    @task
    def extract_weather():

        cities = load_cities()

        weather_data = []

        for city in cities:
            weather = get_weather(
                city["city"],
                city["latitude"],
                city["longitude"]
            )

            weather_data.append(weather)

        return weather_data

    @task
    def validate_weather(weather_data):

        required_fields = [
            "temperature_2m",
            "relative_humidity_2m",
            "wind_speed_10m"
        ]

        for city in weather_data:

            if "city" not in city:
                raise ValueError("City name missing")

            if "current" not in city:
                raise ValueError(f"Current weather missing for {city['city']}")

            for field in required_fields:
                if field not in city["current"]:
                    raise ValueError(
                        f"{field} missing for {city['city']}"
                    )

        print("Validation successful")

        return weather_data

    
    @task
    def save_raw(weather_data):

        output_dir = Path("data/raw")
        output_dir.mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        output_file = output_dir / f"weather_{timestamp}.json"

        with open(output_file, "w") as file:
            json.dump(weather_data, file, indent=4)

        print(f"Saved weather data to {output_file}")

        return str(output_file)

    weather=extract_weather()
    validated_weather=validate_weather(weather)
    save_raw(weather)
    

weather_ingestion()