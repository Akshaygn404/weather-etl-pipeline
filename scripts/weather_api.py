import json
import requests


def load_cities():
    """Load the list of cities from the JSON configuration file."""
    with open("config/cities.json", "r") as file:
        return json.load(file)


def get_weather(city, latitude, longitude):
    """Fetch the current weather for one city."""
    url = "https://api.open-meteo.com/v1/forecast"

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": [
            "temperature_2m",
            "relative_humidity_2m",
            "wind_speed_10m",
            "pressure_msl",
        ],
    }

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()

    # Add the city name so we know which response belongs to which city.
    data["city"] = city

    return data