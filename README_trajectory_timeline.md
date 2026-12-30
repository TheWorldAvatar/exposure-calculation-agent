# Authenticated trajectory exposure calculations

This is designed to be called by the [Timeline app](<https://github.com/TheWorldAvatar/TimelineApp>).

`POST /calculate_exposure_for_timeline` calculates exposure across the authenticated
user's devices. A user can have multiple devices if they reinstall the app.

The POST authenticates and validates settings, then returns HTTP **202** with
`job_id`, `status: "queued"`, and `status_url: "jobs/active"`.
Poll `GET /jobs/active` with a valid bearer token. It returns a JSON array of only
that user's queued and running jobs, or `[]` when none are active.

`EXPOSURE_WORKER_CONCURRENCY` controls simultaneous calculation processes (default 4).

Configure these environment variables in the deployed agent:

- `KEYCLOAK_SERVER`: Keycloak base URL, matching the token issuer's base URL.
- `KEYCLOAK_REALM`: realm name.

Example request:

```http
POST /calculate_exposure_for_timeline?rdf_type=https://www.theworldavatar.com/kg/ontoexposure/TrajectoryCount&dataset_iri=https://example.com/dataset/parks&distance=10&lowerbound=2026-09-01T00:00:00Z&upperbound=2026-09-02T00:00:00Z
Authorization: Bearer <access-token>
```

Required query parameters are `rdf_type` (a supported trajectory calculation IRI), `dataset_iri` (an absolute dataset IRI), and `distance` in metres (finite and non-negative). Trajectory ownership comes from the bearer token; `subject`, `subject_query_file`, `user_id`, and `userId` parameters are rejected.
Optional `lowerbound` and `upperbound` must be ISO datetimes with timezones; filtering
is inclusive. If both bounds are supplied, `lowerbound` must not exceed `upperbound`.
Each intersecting processing window is recalculated in full, including observations
outside the request dates. Numeric epoch bounds are not accepted by this endpoint.

Optional `dataset_filter` accepts a JSON object of column equality filters, for example `{"year":2016}`. Values must be strings, finite numbers, or booleans; nulls, arrays, and nested objects are rejected. URL-encode the JSON when placing it in a query string. Multiple filters are combined with AND.

## Processing windows

Timeline calculations reuse a calculation IRI for the same trajectory type, distance
and dataset filter. Each combination of trajectory, calculation and dataset retains
its own result measure. Existing bounded calculation IRIs are left alone.

Run joint detection with TripAgent's processing window support. Observations
with the same TripProcessingWindowID UUID across devices are processed together.
Trip indices can restart between windows. Trip zero splits at session changes.
Once any owned trajectory has trip metadata, points without a window wait for
TripAgent. If all trajectories lack trip and window measures, the user's whole
trajectory is one trip. A manual request intersecting it reruns the whole trip.

The worker reads Ontop time series tables in the configured PostgreSQL database.
It locks point IRIs in the same order as TripAgent, using the same advisory keys.
All device observations for a window are written in one JDBC transaction.

## Recurring calculations

Use the same bearer token as the manual endpoint. Substitute a registered dataset.

```http
POST /timeline/schedules
Authorization: Bearer <access-token>
Content-Type: application/json

{
  "rdf_type": "https://www.theworldavatar.com/kg/ontoexposure/TrajectoryCount",
  "dataset_iri": "https://example.com/dataset/parks",
  "distance": 100,
  "dataset_filter": {}
}
```

Registration returns HTTP 200 with `id` and `calculation_iri`. Repeating the same
configuration returns the existing schedule ID. Omit bounds and user identifiers.
The agent stores the authenticated subject and settings without the bearer token.

- `GET /timeline/schedules` lists your schedules, settings, status and check times.
  Status can be pending, queued, waiting, checked or failed. Check active jobs
  for running work. A successful check may still leave windows for later batches.
- **DELETE /timeline/schedules/{id}** removes the schedule and matching trajectory
  result measures and metadata for currently owned devices, including manually
  calculated values sharing that same identity. It preserves calculation methods,
  datasets, GPS and trips. Deletion waits for running scheduled work. Queued
  scheduled jobs with an obsolete reservation skip execution. Independent manual
  requests can recreate results. Deletion returns 204 or 404.

Start with `python -m agent.run`. Set `TIMELINE_EXPOSURE_SCHEDULER_ENABLED=true`
to enable polling (default off). The API remains available with polling off.
The agent creates `timeline_exposure_schedule` on first use and requires schema
creation privileges. `TIMELINE_CHECK_SECONDS` defaults to 300 seconds after
each check. Lost queue reservations expire after 15 minutes.

The scheduler checks for absent or NULL exposure values. Zero is complete.
Up to eight pending windows run per check. After failure, missing values remain
eligible for retry. Use manual recalculation when source data changes without
invalidating results, such as a dataset revision or an in-place GPS correction.
