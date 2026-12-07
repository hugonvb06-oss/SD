# WM_W - Weather Control Office (Release 2). Consulta OpenWeather y notifica a API_Central.
# Contexto de compilacion: la carpeta "WaterManagement Release 2"
#   docker build -f WM_W/Dockerfile -t wm-w .
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY WM_W/pom.xml ./pom.xml
COPY WM_W/src ./src
COPY WM_W/config ./config
RUN mvn -B -DskipTests package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/target/wm-weather-1.0.0.jar ./wm-weather.jar
COPY --from=build /src/config ./config
# La API key se monta como secreto en /run/secrets/openweather.key (o por variable de entorno).
ENV WM_OPENWEATHER_KEY_FILE=/run/secrets/openweather.key \
    WM_API_CENTRAL_URL=http://api-central:8080 \
    WM_API_CENTRAL_ALERT_PATH=/api/alerta \
    WM_WEATHER_INTERVAL_MS=4000 \
    WM_W_CITIES_FILE=config/cities.json
ENTRYPOINT ["java", "-jar", "/app/wm-weather.jar"]
