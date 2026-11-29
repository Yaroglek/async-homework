FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY messaging/pom.xml ./messaging/
COPY service-a/pom.xml ./service-a/
COPY service-b/pom.xml ./service-b/
COPY messaging/src ./messaging/src
COPY service-a/src ./service-a/src
RUN mvn -q -pl service-a -am -DskipTests package
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/service-a/target/service-a-1.0.0.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
