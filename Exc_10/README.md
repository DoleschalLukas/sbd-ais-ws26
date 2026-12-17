# Software Architecture for Big Data - Exercise 10

We are going to put the PostgreSQL and orderservice containers
from the Dockerfile exercise (Exc_4) into one docker compose file.

## Todo
- [ ] Create a docker compose file with two services: PostgreSQL (`postgres:18`) and `ordersystem`
    - Share a network between DB and our application
    - Publish the correct ports to the host (`3000` for the application, `5555` for the DB)
    - Add a named volume to make the PostgreSQL data persistent
        - Mount it at `/var/lib/postgresql`
        - Since PostgreSQL 18 the old path `/var/lib/postgresql/data` does not work anymore, the container exits with an error
    - Add environment variables to **both** services (see below)
        - Set the `DB_HOST` environment variable to the service name of your PostgreSQL service
    - Add the Dockerfile from Exc_4 to your `ordersystem` service entry
    - Make sure the application starts **after** the DB is ready
        - Add a `healthcheck` to the PostgreSQL service (`pg_isready -U docker -d order`)
        - Use `depends_on` with `condition: service_healthy` in the `ordersystem` service
        - Without this, the application starts too early, cannot connect to the DB and exits

Environment variables for the PostgreSQL service:

```env
POSTGRES_DB=order
POSTGRES_USER=docker
POSTGRES_PASSWORD=docker
PGPORT=5555
```

Environment variables for the `ordersystem` service:

```env
POSTGRES_DB=order
POSTGRES_USER=docker
POSTGRES_PASSWORD=docker
PGPORT=5555
DB_HOST=<your-postgres-service-name>
```

`PGPORT` has to be set in **both** services: It tells PostgreSQL on which port to listen,
and it tells the application on which port to connect.

## Tips and Tricks

To find out more about docker-compose files, have a look over at
the [Docker Compose documentation](https://docs.docker.com/compose/)
and [Docker Compose Getting started](https://docs.docker.com/compose/gettingstarted/).

To manage local Docker containers in a convenient way,
you can use [lazydocker](https://github.com/jesseduffield/lazydocker).

Docker commands are documented here: [Docker](https://docs.docker.com/reference/cli/docker/) ([Cheatsheet](https://docs.docker.com/get-started/docker_cheatsheet.pdf)), [Docker Compose](https://docs.docker.com/reference/cli/docker/compose/)
