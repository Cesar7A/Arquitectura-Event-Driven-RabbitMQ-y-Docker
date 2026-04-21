FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn dependency:go-offline -q
COPY src ./src
RUN mvn package -DskipTests -q

FROM eclipse-temurin:17-jre-jammy
WORKDIR /app
COPY --from=build /app/target/app.jar app.jar
COPY --from=build /app/target/dependency/ dependency/
CMD ["java", "-cp", "app.jar:dependency/*", "com.workshop.ProducerNotifications"]
