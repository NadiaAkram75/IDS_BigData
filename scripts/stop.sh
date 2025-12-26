#!/bin/bash

# Navigate to the docker directory
cd ids-project/docker

# Stop and remove all containers, networks, and volumes
echo "Stopping and removing all IDS containers and volumes..."
docker-compose down -v

echo "All services stopped and removed."
