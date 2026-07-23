from scripts.weather_api import load_cities, get_weather

cities = load_cities()

for city in cities:
    weather = get_weather(
        city["city"],
        city["latitude"],
        city["longitude"]
    )

    print(weather)

    