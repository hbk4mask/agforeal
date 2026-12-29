# Agents

Each folder here is one self-contained agent. It has its own code, dependencies and Cloud Run service, so you can add, change or deploy one without affecting the others.

| Agent | What it does | Where |
|---|---|---|
| Sourcework | Profiles, cleans and onboards Parquet event sources | [repository root](../README.md) |
| GCP sample data | Makes configurable sample data from a Cloud Storage path or BigQuery table | [gcp-sample-data](gcp-sample-data/README.md) |

Sourcework came first and stays at the root, because its Dockerfile, deploy script and tests run from there.

## Add an agent

1. Create `agents/<name>/`, in lowercase with hyphens.
2. Give it this shape:

   ```
   agents/<name>/
   ├── README.md          what it does, how to run it, its settings
   ├── Dockerfile         starts the app on $PORT
   ├── requirements.txt   its own pinned dependencies
   ├── .dockerignore
   ├── .gcloudignore
   ├── app/
   └── tests/
   ```

3. Don't import code from another agent. Each one is built from its own folder, so code outside it isn't in the container.
4. Add a row to the table above.

Deploy from inside the agent's folder, using its name as the service name:

    cd agents/<name>
    gcloud run deploy <name> --source . --region REGION

Each README lists the extra flags that agent needs, such as its service account. Give every agent its own service account, with access only to what it uses.
