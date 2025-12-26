# Use a base image with Spark and Scala pre-installed
FROM bitnami/spark:3.4.1

# Install sbt for building the Scala application
USER root
RUN apt-get update && \
    apt-get install -y wget apt-transport-https gnupg dirmngr && \
    echo "deb https://repo.scala-sbt.org/scalasbt/debian all main" | tee /etc/apt/sources.list.d/sbt.list && \
    echo "deb https://repo.scala-sbt.org/scalasbt/debian /" | tee /etc/apt/sources.list.d/sbt_old.list && \
    curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73CDE496242269C27BE" | gpg --no-default-keyring --keyring /etc/apt/keyrings/sbt-archive.gpg --import && \
    apt-get update && \
    apt-get install -y sbt && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy the Spark application source code and build file
COPY spark-streaming /app/spark-streaming

# Build the application and package it into a JAR
# This step is crucial for the Spark application to run on the cluster
RUN cd /app/spark-streaming && sbt clean assembly

# The application is now ready to be run
# The entrypoint is defined in docker-compose.yml
USER spark
