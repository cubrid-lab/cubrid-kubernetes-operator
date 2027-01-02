# Verification guide

> Part of the root [AGENTS.md](../../AGENTS.md), kept here to keep that file short. Scope: a separate CUBRID server for checks.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

## A separate server for checking

Use this for another CUBRID version or a clean database, so that the person's database is not touched. Never open existing data with another CUBRID version.

Choose a random number for this check and write it instead of `NNNN` in every command below, so that two checks at the same time never share a server. Docker Compose rejects the name if you leave `NNNN` in it. If port 33114 is taken, use another free port everywhere.

Then check that the name is free. Both commands must print nothing; otherwise choose another number.

```bash
docker ps -aq --filter label=com.docker.compose.project=cubrid-kubernetes-operator-verify-NNNN
docker volume ls -q --filter label=com.docker.compose.project=cubrid-kubernetes-operator-verify-NNNN
```

Start it, and repeat the settings on every command. For another version, also add `CUBRID_VERSION=11.2` to both:

```bash
make try COMPOSE_PROJECT_NAME=cubrid-kubernetes-operator-verify-NNNN CUBRID_TEST_PORT=33114
make csql COMPOSE_PROJECT_NAME=cubrid-kubernetes-operator-verify-NNNN CUBRID_TEST_PORT=33114 SQL="SELECT VERSION()"
```

This server is not part of any cluster. Never use these commands against a Kind or lab cluster.

When all checks are done, remove the server that you started, and only that one. This deletes its data:

```bash
docker compose -p cubrid-kubernetes-operator-verify-NNNN down -v
```
