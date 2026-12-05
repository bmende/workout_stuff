# Running Coaching App

## Purpose

This repository is the home for a personal running-coaching application. It will consolidate training history and related health/training data, present it in a useful dashboard, preserve training plans and structured workouts, and support an interactive coaching workflow.

The initial data sources are expected to include COROS and Strava. Treat each imported activity or workout as source data: retain its origin, import time, external identifier when available, and original file or response where practical.

## Product Direction

The app should support:

- A coaching profile: goals, events, constraints, preferences, training zones, and relevant history.
- Imported activities and detailed activity data such as GPS, heart rate, pace, elevation, and power when available.
- Training plans, scheduled workouts, workout completion, and retrospective notes.
- A readable dashboard for recent training, trends, workload, upcoming sessions, and coaching context.
- An interactive coaching experience grounded in the stored profile, plan, and activity data.
- A clear separation between proposed workouts and workouts explicitly exported or sent to a device.

Do not treat coaching guidance as medical advice. Surface uncertainty and encourage appropriate professional care for injury, illness, or other health concerns.

## Data and Integration Principles

- Begin with explicit imports and inspect real export formats before committing to an integration design.
- Keep raw imported data separate from normalized application records so re-importing and parser improvements remain possible.
- Make imports idempotent using source-specific external IDs or a stable content fingerprint.
- Store credentials, refresh tokens, and API secrets outside version control. Never place real tokens in source, fixtures, documentation, or commits.
- Design provider integrations behind a source-specific boundary so COROS, Strava, and future sources can coexist.

## Strava API Notes

- OAuth 2.0 is required. Access tokens expire after six hours and must be refreshed using a refresh token.
- API base URL: `https://www.strava.com/api/v3`
- Rate limits: 100 requests per 15 minutes and 1,000 requests per day.
- Activities: `GET /athlete/activities`
- Per-activity streams, including GPS, heart rate, and power when available: `GET /activities/{id}/streams`

## Eventual BeanLab Deployment

The application is intended to be deployable to the BeanLab k3s cluster, but local development should not depend on that cluster.

When deployment work begins:

- Put the application source, container build configuration, and local-development tooling in this repository.
- Add the GitOps manifests to `../BeanLab/apps/<app-name>/`, then add that directory to `../BeanLab/apps/kustomization.yaml`.
- BeanLab is reconciled by Flux CD from the `master` branch. Do not use `kubectl apply` for managed application manifests, and do not commit directly to BeanLab's protected `master` branch; use a pull request.
- BeanLab applications run in the `default` namespace and typically use single-replica `Recreate` deployments.
- Use Flux variable substitution for non-secret configurable values. Create Kubernetes Secrets outside git for credentials and tokens; document the required secret keys without recording values.
- Choose a suitable existing node label deliberately. The current application-oriented label is `node-role.beanlab/streaming: "true"` on the server/control-plane node.
- Define persistent storage explicitly before relying on stored data. The application must tolerate restarts without losing its database or imported data.

## Working Style

- Prefer a narrow, functioning vertical slice before adding more providers or advanced coaching analytics.
- Verify behavior with tests and representative, sanitized fixtures.
- Document setup, data ownership, import behavior, and deployment requirements in reader-facing project documentation as they become concrete.
