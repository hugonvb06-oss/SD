FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN mvn -B package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/target/wm-weather-1.0.0.jar /app/weather.jar
COPY config /app/config
ENTRYPOINT ["java", "-jar", "/app/weather.jar"]
