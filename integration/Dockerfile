FROM openjdk:17-jdk-slim

WORKDIR /app


RUN apt-get update && apt-get install -y maven


COPY pom.xml .
RUN mvn dependency:go-offline


COPY src ./src


RUN mvn package


EXPOSE 8080
CMD ["java", "-jar", "target/producer-1.0.0.jar"]