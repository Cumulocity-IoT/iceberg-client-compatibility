# Dremio Cloud

[`example.py`](example.py) queries the lakehouse through an Iceberg REST Catalog source in a Dremio Cloud project, with
Dremio Cloud's REST API, as a service user. A table is addressed as `<source>.<namespace>.<table>`.

## Setup

1. Add a source of type **Iceberg REST Catalog** to the project:
   * Name: the tenant ID, or another name in `DREMIO_SOURCE`. The name cannot be changed later.
   * Endpoint URI: the catalog URI, `https://iceberg.<environment-domain>/api/catalog`.
   * Use vended credentials: on, the default.
   * Advanced Options, Catalog Properties: `warehouse` = the tenant ID, `scope` = `PRINCIPAL_ROLE:ALL`, and
     `oauth2-server-uri` = `https://iceberg.<environment-domain>/api/catalog/v1/oauth/tokens`.
   * Advanced Options, Catalog Credentials: `credential` = `<clientId>:<clientSecret>` of a read-only catalog principal.
2. Add a service user under Organization, User management, Service users, and generate an OAuth secret under its
   Credentials. The secret is valid for 90 to 180 days; renew it before then. Grant the service user, directly or
   through a role, SELECT on the source, USAGE on the project, and USAGE on the engine; the PUBLIC role has USAGE on
   every engine unless it was revoked.
3. Queries through the REST API run on the project's `default` engine, unless a workload management rule routes them
   to another engine. With a minimum of 0 replicas, the engine starts with the first query and stops after its
   auto-stop delay.

| Setting | Value |
|---|---|
| `DREMIO_URL` | `https://api.dremio.cloud`, or `https://api.eu.dremio.cloud` for the EU control plane |
| `DREMIO_PROJECT_ID` | the project's ID, under Project Settings |
| `DREMIO_CLIENT_ID`, `DREMIO_CLIENT_SECRET` | the service user's OAuth client ID, a UUID that Dremio assigns (`oauthClientId` in the Users API), and its OAuth secret |
| `DREMIO_SOURCE` | the source's name; default the tenant ID |

## Values

* `decimal(38,9)`: the REST API returns exact JSON number literals. Read them as decimals; a JSON parser that reads
  numbers as doubles rounds them.
* Timestamps: the REST API has no session time zone and returns the instant in UTC, without a zone.
