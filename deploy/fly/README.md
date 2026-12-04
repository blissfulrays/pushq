# Deploy pushq to Fly.io

Runs the published Docker image on one machine with SQLite on a Fly volume.

```bash
fly launch --config deploy/fly/fly.toml --copy-config --no-deploy   # pick a unique app name
fly volumes create pushq_data --size 1 --config deploy/fly/fly.toml
fly secrets set PUSHQ_API_KEYS="admin:pq_$(openssl rand -hex 24)" --config deploy/fly/fly.toml
fly deploy --config deploy/fly/fly.toml
```

Set `PUSHQ_API_KEYS` before the first deploy: the server is public as soon as it starts, and without a key anyone could complete first-time setup. Then open `https://<app>.fly.dev/` and create the admin account; setup asks for the admin key.

SQLite on one volume means one machine. For several machines, point `PUSHQ_DB` at Postgres (`fly secrets set PUSHQ_DB=postgres://...`) and remove the `[mounts]` section. See the [self-hosting docs](https://pushqueue.dev/docs/self-hosting/install/).
