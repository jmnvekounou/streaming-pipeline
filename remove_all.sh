#!/bin/bash

docker-compose stop
docker-compose down -v
docker conntainer prune
docker image prune
docker volume prune