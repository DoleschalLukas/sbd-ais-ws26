#!/bin/sh# todo
set -eu
cd "$(dirname "$0")"

# docker build
docker build -t orderservice .
docker network inspect orderservice-network >/dev/null 2>&1 || docker network create orderservice-network

# docker run db
docker run -d --name orderservice-db \
    --network orderservice-network \
    --env-file debug.env \
    -p 127.0.0.1:5432:5432 \
    -v orderservice-data:/var/lib/postgresql/18/docker \
    postgres:18

until docker exec orderservice-db sh -c 'pg_isready -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'; do
    sleep 1
done

# docker run orderservice
docker run --rm --name orderservice \
    --network orderservice-network \
    --env-file debug.env -e DB_HOST=orderservice-db \
    -p 3000:3000 orderservice
