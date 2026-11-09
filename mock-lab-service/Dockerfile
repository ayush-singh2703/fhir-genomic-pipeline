# ---- build stage: compile the Spring Boot jar inside Docker ----
FROM maven:3.9-eclipse-temurin-25 AS build
WORKDIR /build
# Download dependencies first so they are cached between code changes
COPY pom.xml .
RUN mvn -q -B dependency:go-offline || true
COPY src ./src
RUN mvn -q -B -DskipTests package

# ---- runtime stage: JRE only ----
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --from=build /build/target/*.jar app.jar
EXPOSE 8083
# Use up to 75% of the container memory limit for the heap
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
