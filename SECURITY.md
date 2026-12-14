# Security

## Reporting a vulnerability

Please report suspected vulnerabilities privately via GitHub Security
Advisories (repository → **Security** → **Report a vulnerability**) rather
than public issues. Do not include live credentials or exploit payloads in
reports. Maintainers aim to acknowledge reports within a few days; this is
a demo project with no supported-release maintenance commitment.

## Scope notes

- `.env.example` ships placeholders for the Airflow/Maple secrets, but
  the demo admin login is the well-known `admin` / `admin` pair. It is
  bound to loopback and is meant only for the local demo stack: change
  `AIRFLOW_ADMIN_PASSWORD` before starting any deployment reachable from
  another host. Generate your own keys for every secret, keep `.env`
  untracked (it is gitignored) and at mode 600 (the setup scripts enforce
  this), and never commit real keys.
- Demo stacks bind published ports to `127.0.0.1` only. OTLP traffic is
  plaintext solely on the private Compose network; for remote servers,
  terminate TLS on 443 in front of Maple (see
  [docs/maple-integration.md](docs/maple-integration.md)).
- The Maple ingest key is write-only (telemetry ingestion); the Maple
  access token is the admin credential for the dashboard/CLI. Keep them
  separate, as in `.env.example`.
