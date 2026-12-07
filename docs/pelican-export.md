# PFB Export

The `pelican-export` job takes a Guppy filter and a user's access token as input. It queries Guppy for the list of cases for that filter. The output can be a URL or the GUID for an [Indexd](https://github.com/uc-cdis/indexd) record.

## Launching the job

In this section, we assume the job is already configured (if not, see [Setup](#setup) section).

Start the Sower job by hitting the `POST <base URL>/job/dispatch` endpoint with the body below.

```
{
  "action": "export",
  "access_format": "str",
  "input": {
    "filter": { "=": { "project_id": "my_program-my_project" } },
    "root_node": "my_node"
  }
}
```

- `action`: `"export"`
- `input`: `{"filter": { <Guppy filter> }, "root_node": "str" }`.
  - `filter`: optional; defaults to `{}`. See Guppy documentation about filters [here](https://github.com/uc-cdis/guppy/blob/master/doc/queries.md#filter).
  - `root_node`: optional; name of the root node in the graph data model. If omitted, Pelican assumes it is the same as the name of the index configured as `ROOT_NODE` in the Sower configuration (see [Setup](#setup) section).
  - `destination`: optional; where the PFB goes, for example `"terra"`. It is only recorded in the [audit event](#audit-events). Pelican keeps it only if it matches `[a-z0-9_-]{1,64}`. Leave it out for a download.
- `access_format`: optional. Set it to `"guid"` to index exported PFBs in [Indexd](https://github.com/uc-cdis/indexd). By default, the job returns a URL to the exported PFB.

## Setup

1. This job should be deployed alongside the `metadata-delete-expired-objects` cronjob:
    - Add `"metadata-delete-expired-objects": "quay.io/cdis/metadata-delete-expired-objects:<version>"` to the `versions` block of the manifest.
    - Run `gen3 kube-setup-metadata-delete-expired-objects-cronjob`.
    - Grant the `metadata-delete-expired-objects-job` client access to `(resource=/mds_gateway, method=access, service=mds_gateway)` and `(resource=/programs, method=delete, service=fence)` in the `user.yaml`.
2. Run `gen3 kube-setup-pelicanjob`. This will create the S3 bucket for exported PFB files and the Fence client for submitting to the metadata service.
3. Grant the `pelican-export-job` client access to `(resource=/mds_gateway, method=access, service=mds_gateway)` in the `user.yaml`.
4. Set up and deploy [Sower](https://github.com/uc-cdis/sower).
5. Update the manifest to include the configuration for the `pelican-export` job:

##### Manifest configuration

The `pelican-export` job should have the following environment variables and mounts set:

* Environment variable:
    * `DICTIONARY_URL`
    * `GEN3_HOSTNAME`
    * `ROOT_NODE`
    * `EXTRA_NODES` an optional comma-delimited list of nodes to additionally include in the PFB.
* Mounts:
    * `pelican-creds-volume` - the secret from `kube-setup-pelicanjob`
    * `peregrine-creds-volume` - the secret to access sheepdog database.
    * `indexd-creds-volume` - the secret to access indexd submissions

```
{
  "name": "pelican-export",
  "action": "export",
  "container": {
    "name": "job-task",
    "image": "quay.io/cdis/pelican-export:master",
    "pull_policy": "Always",
    "env": [
      {
        "name": "DICTIONARY_URL",
        "valueFrom": {
          "configMapKeyRef": {
            "name": "manifest-global",
            "key": "dictionary_url"
          }
        }
      },
      {
        "name": "GEN3_HOSTNAME",
        "valueFrom": {
          "configMapKeyRef": {
            "name": "manifest-global",
            "key": "hostname"
          }
        }
      },
      {
        "name": "ROOT_NODE",
        "value": "subject"
      },
      {
        "name": "EXTRA_NODES",
        "value": "reference_file,reference_file_index"
      }
    ],
    "volumeMounts": [
      {
        "name": "pelican-creds-volume",
        "readOnly": true,
        "mountPath": "/pelican-creds.json",
        "subPath": "config.json"
      },
      {
        "name": "peregrine-creds-volume",
        "readOnly": true,
        "mountPath": "/peregrine-creds.json",
        "subPath": "creds.json"
      },
      {
        "name": "indexd-creds-volume",
        "readOnly": true,
        "mountPath": "/indexd-creds.json",
        "subPath": "creds.json"
      }
    ],
    "cpu-limit": "1",
    "memory-limit": "12Gi"
  },
  "volumes": [
    {
      "name": "pelican-creds-volume",
      "secret": {
        "secretName": "pelicanservice-g3auto"
      }
    },
    {
      "name": "peregrine-creds-volume",
      "secret": {
        "secretName": "peregrine-creds"
      }
    },
    {
      "name": "indexd-creds-volume",
      "secret": {
        "secretName": "indexd-creds"
      }
    }
  ],
  "restart_policy": "Never"
}
```

## Audit events

When `ENABLE_AUDIT_LOGS` is `true`, each successful export sends one `export_data` event to [audit-service](https://github.com/uc-cdis/audit-service). The event records who exported, the authz resource paths of every exported record, and the `destination` from the input. The job sends it after the upload, and before the `[out]` line. [audit-service](https://github.com/uc-cdis/audit-service) sets the timestamp.

| Field | Value |
|---|---|
| `type` | `pfb_export` |
| `username`, `sub` | From the dispatcher's access token. A client token has no `sub`, and its client id is the username. |
| `resource_paths` | The sorted, distinct `auth_resource_path` values of every record that matches the filter. Left out if there are none. |
| `destination` | From `input.destination`. Left out if it is missing or invalid. |
| `request_url`, `status_code` | `/job/dispatch`, `200` |
| `additional_data` | `root_node`, `access_format`, `node_count`, and `output_guid` for `guid` exports. It never holds the presigned URL. |


If the event cannot be sent, the job logs the error and still succeeds with its usual output.

### Environment variables

| Variable | Default | Description |
|---|---|---|
| `ENABLE_AUDIT_LOGS` | `false` | `true` to send audit events. Any value other than `true` or `false` fails the job at startup. |
| `AUDIT_PUSH_TYPE` | none | Required when `ENABLE_AUDIT_LOGS` is `true`. `api` posts to audit-service. `aws_sqs` sends to the queue that audit-service reads. |
| `AUDIT_SERVICE_URL` | `http://audit-service` | Base URL of audit-service, for `api`. |
| `AUDIT_SQS_URL` | none | URL of the audit queue. Required for `aws_sqs`. |
| `AUDIT_SQS_REGION` | none | AWS region of the audit queue. Required for `aws_sqs`. |

If the settings are invalid, the job fails at startup before it exports anything.

### `aws_sqs`

Use the queue that Fence sends its audit events to. The job needs `sqs:SendMessage` on it.

Open question: should that permission go on the existing Pelican IAM user, or on an IAM role for service accounts (IRSA)? The SQS client uses the default AWS credential chain, which reads an IRSA role or the standard AWS environment variables.

* **IRSA** works with the current code. Set `serviceAccountName` in the Sower job config to a service account bound to the role, as in the example below. Do not use Fence's service account, which would give the job all of Fence's AWS permissions.
* **The Pelican IAM user** needs more setup. The job reads that user's keys from `/pelican-creds.json` for the S3 upload, but the SQS client does not use them. Either the job would need a code change to pass those keys to the SQS client, or the keys would need to be set as `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in the job's environment. Those variables need their own secret, because `pelicanservice-g3auto` stores the keys inside a single JSON file.

With IRSA, the job config includes:

```json
{
  "name": "pelican-export",
  "action": "export",
  "serviceAccountName": "pelican-export-audit",
  "container": {
    "env": [
      {"name": "ENABLE_AUDIT_LOGS", "value": "true"},
      {"name": "AUDIT_PUSH_TYPE", "value": "aws_sqs"},
      {"name": "AUDIT_SQS_URL", "value": "https://sqs.us-east-1.amazonaws.com/<account>/<audit queue>"},
      {"name": "AUDIT_SQS_REGION", "value": "us-east-1"}
    ]
  }
}
```

### `api`

The job posts to `<AUDIT_SERVICE_URL>/log/export_data`. If `global.netPolicy.enabled` is `true`, audit-service does not admit Sower job pods (label `app: sowerjob`), and revproxy only forwards `GET` requests to audit-service. Use `aws_sqs` on those commons.

### Deploy order

Deploy audit-service `2026.12` or later, with its database migrations, before you set `ENABLE_AUDIT_LOGS` to `true`. An older audit-service has no `export_data` category so it would return 404 on the API, and on SQS it retries until the queue's retention period ends, which delays Fence's events in the same queue.

## Architecture

<a href="https://www.lucidchart.com/publicSegments/view/78ed9fc6-6ab4-4035-8bda-9bd4269cce05/image.png"><img src="https://www.lucidchart.com/publicSegments/view/78ed9fc6-6ab4-4035-8bda-9bd4269cce05/image.png" width="600" /></a>
