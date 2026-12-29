# GCP sample data

Give it a Cloud Storage path or a BigQuery table. It reads the schema, lets you change it, and returns a sample of the size you ask for as CSV, JSON lines or Parquet.

**Paths:** `gs://bucket/file.parquet`, `gs://bucket/folder/`, `gs://bucket/dt=2026-*/*.csv`, `project.dataset.table`, or a file link copied from the Cloud console.
**File types:** Parquet, ORC, Avro, CSV, JSON (the last two also as .gz, .bz2 or .zst).

## What each column can contain

| Setting | Result |
|---|---|
| Generate (default) | Made-up values with the same type, range, share of empties and pattern. A list (`A, B, C`) or range (`18..65`) overrides this. |
| Keep real | Actual source values. Off unless `ALLOW_REAL_VALUES=true`. |
| Hash | A keyed hash. The same input always gives the same output, so joins still work. |
| Leave empty | Nulls. |

Generated data isn't a formal anonymity guarantee:

- A category value that occurs at least 5 times (such as `active`) is reused as is, unless the column name looks personal.
- Number and date ranges follow the real ones.
- A lead-in shared by every value (such as `CUST-`) is kept.
- Columns are generated separately, so relationships between them aren't preserved.

Have your data governance team approve it before pointing it at personal data.

## Run it on your machine

    pip install -r requirements.txt
    gcloud auth application-default login
    ALLOWED_PATHS="gs://my-bucket" uvicorn app.main:app --reload

Open http://localhost:8000. API docs are at `/docs`.

## Host it on Cloud Run

Everyone who can open the app reads data through the app's service account, not their own access. So two things decide what they can see: what you grant that account, and `ALLOWED_PATHS`.

### 1. Set up the service account

    export PROJECT=my-project REGION=asia-south1 BUCKET=my-bucket
    export SA=sample-data@$PROJECT.iam.gserviceaccount.com
    gcloud config set project $PROJECT
    gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com iap.googleapis.com bigquery.googleapis.com secretmanager.googleapis.com
    gcloud iam service-accounts create sample-data
    export NUM=$(gcloud projects describe $PROJECT --format='value(projectNumber)')

    # Lets Cloud Build turn the source folder into a container (takes a couple of minutes to apply)
    gcloud projects add-iam-policy-binding $PROJECT \
      --member=serviceAccount:$NUM-compute@developer.gserviceaccount.com --role=roles/run.builder

    # Read access, only to what the app should sample
    gcloud storage buckets add-iam-policy-binding gs://$BUCKET \
      --member=serviceAccount:$SA --role=roles/storage.objectViewer
    bq query --use_legacy_sql=false \
      "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`$PROJECT.my_dataset\` TO 'serviceAccount:$SA'"

    # Key for hashed columns
    openssl rand -hex 32 | gcloud secrets create sample-data-hash --data-file=-
    gcloud secrets add-iam-policy-binding sample-data-hash \
      --member=serviceAccount:$SA --role=roles/secretmanager.secretAccessor

Pick the region your buckets are in, to avoid paying for data transfer.

### 2a. Anyone in your company (recommended)

Identity-Aware Proxy puts Google sign-in in front of the app.

    gcloud run deploy sample-data --source . --region $REGION \
      --service-account $SA --memory 2Gi --cpu 2 --concurrency 4 --max-instances 5 --timeout 300 \
      --set-env-vars "^@^ALLOWED_PATHS=gs://$BUCKET,bq://$PROJECT.my_dataset" \
      --set-secrets HASH_KEY=sample-data-hash:latest \
      --no-allow-unauthenticated --iap

    gcloud beta services identity create --service=iap.googleapis.com --project=$PROJECT
    gcloud run services add-iam-policy-binding sample-data --region $REGION \
      --member=serviceAccount:service-$NUM@gcp-sa-iap.iam.gserviceaccount.com --role=roles/run.invoker

    gcloud iap web add-iam-policy-binding --resource-type=cloud-run --service=sample-data --region=$REGION \
      --member=domain:yourcompany.com --role=roles/iap.httpsResourceAccessor

Use `group:team@yourcompany.com` in the last command to limit it to a team. If the project has no organization, turn IAP on the first time from the Cloud Run page in the console.

### 2b. Anyone on the internet

Only for data you'd be happy to publish. Use a separate project and a bucket holding nothing else. Run the same deploy command, but replace the last line with:

      --no-invoker-iam-check

Leave `ALLOW_REAL_VALUES` unset, and set a budget alert, since strangers can run up usage.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `ALLOWED_PATHS` | nothing | Comma-separated prefixes: `gs://bucket/folder`, `bq://project.dataset`. `*` opens everything the service account can read. |
| `ALLOW_REAL_VALUES` | `false` | Lets users choose Keep real. |
| `MAX_ROWS` | `100000` | Largest sample. Raise memory along with it. |
| `PROFILE_ROWS` | `5000` | Rows read to learn what the data looks like. |
| `HASH_KEY` | random | Set it, or hashes differ between instances. |
| `FAKER_LOCALE` | `en_US` | Style of made-up names and addresses, such as `en_IN`. |

## Limits

- BigQuery views and external tables aren't supported, because reading them means running a billed query.
- "Random" picks random files and positions within them. It isn't a statistically uniform sample.
- Delta and Iceberg folders are read as plain Parquet files, so deleted rows can appear.
- For a folder with more than 5,000 files, only the first 5,000 are considered.

## Call it from code

    curl -X POST localhost:8000/api/sample -H 'Content-Type: application/json' -o sample.parquet -d '{
      "path": "gs://my-bucket/events/", "rows": 5000, "format": "parquet", "seed": 7,
      "columns": [
        {"name": "id", "source": "customer_id", "rule": "hash"},
        {"name": "status", "source": "status"},
        {"name": "age", "type": "int64", "values": "18..65"}
      ]}'

Leave out `columns` to get every source column, generated.

## Tests

    pip install pytest httpx gcp-storage-emulator && python -m pytest
