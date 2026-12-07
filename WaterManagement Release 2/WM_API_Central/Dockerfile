# WM_API_Central - API REST del sistema (Release 2).
# Contexto de compilacion: la carpeta "WaterManagement Release 2"
#   docker build -f WM_API_Central/Dockerfile -t wm-api-central .
FROM eclipse-temurin:17-jdk AS build
WORKDIR /src
COPY WM_API_Central/src ./src
COPY lib ./lib
RUN mkdir -p out && javac -encoding UTF-8 -cp "lib/*" -d out src/*.java

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/out ./out
COPY --from=build /src/lib ./lib
ENV WM_API_PORT=8080 \
    WM_DB_PATH=/data/watermanagement.db \
    WM_GUI=false
VOLUME ["/data"]
EXPOSE 8080
ENTRYPOINT ["java", "-cp", "/app/out:/app/lib/*", "ApiCentral"]
