# Use a lightweight base image
FROM openjdk:17-jdk-slim

# Install Scala for running the producer script
RUN apt-get update && \
    apt-get install -y scala && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy the Kafka producer script
COPY kafka /app/kafka

# Copy the data directory
COPY data /app/data

# The entrypoint is defined in docker-compose.yml
CMD ["/bin/bash"]
