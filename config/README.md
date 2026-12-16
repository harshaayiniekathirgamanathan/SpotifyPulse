# config/

Project settings that aren't secret and are the same on every machine.

## What goes where

| Kind of value                                   | Location               | Committed? |
|-------------------------------------------------|------------------------|------------|
| Bucket names, schema names, layer naming        | `config/settings.yaml` | Yes        |
| Credentials, passwords, access keys             | `.env`                 | **No**     |
| Hosts, ports, endpoints (differ per machine)    | `.env`                 | **No**     |

## Rules

- **Never put secrets in `settings.yaml`.** Credentials belong in `.env` only.
- Add new keys to `settings.yaml` only when a pipeline phase needs them.
- When a new environment variable is introduced, add a placeholder for it to
  `.env.example`.
