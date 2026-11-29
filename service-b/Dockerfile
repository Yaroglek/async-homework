FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY messaging/pom.xml ./messaging/
COPY service-a/pom.xml ./service-a/
COPY service-b/pom.xml ./service-b/
COPY messaging/src ./messaging/src
COPY service-b/src ./service-b/src
RUN mvn -q -pl service-b -am -DskipTests package
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/service-b/target/service-b-1.0.0.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
