# Drop Status Web Runner

Drop Status updates Ahrefs metrics and Wayback history in the Airtable
`Drop Status` table. It does not read or update `DR`. In production, it is
mounted at `/drop-status/` inside the existing Email Finder Render service;
the Email Finder remains available at `/`.

## Local run

The runner reads `AIRTABLE_TOKEN` and `AHREFS_API_KEY` from the workspace `.env`.
On localhost, the development server permits loopback access without a web
password. From the workspace root:

```powershell
python .\drop_status_web.py
```

Or double-click `RUN_DROP_STATUS_WEB.bat`.

Open `http://127.0.0.1:5050`.

## Render configuration

Configure these environment variables on the existing Email Finder service in
the Render dashboard before deploying:

- `AHREFS_API_KEY`: Ahrefs API v3 key with Site Explorer access.
- `DROP_STATUS_USERNAME`: username for Drop Status Basic Auth.
- `DROP_STATUS_PASSWORD`: a strong password shared only with the intended user.

The existing `AIRTABLE_TOKEN` must have read/write access to the Drop Status
base as well as any base used by Email Finder. Open the production tool at
`https://email-finder-6vcn.onrender.com/drop-status/` and use the configured
Basic Auth credentials. API keys stay on the server; do not put credentials in
this file, source control, or chat.

## Running jobs

- The **Показники Ahrefs** button processes only `Backlinks 1k+`. Existing
  `Spam Links` and `Keywords` Airtable values are left unchanged. The
  **WAYBACK CHECKS** button processes Wayback First/Last Year,
  `Wayback Theme Count (est.)`, and `Casino/Adult History`, plus the archive
  status and evidence fields. It does not call Ahrefs.
- Both run buttons write results to Airtable after a confirmation. There is no
  preview mode in the web interface.
- Only records with `instantdomainsearch.com` set to `available`, blank `Status`,
  and at least one blank target field are read. Wayback records with
  `Wayback Status` set to `Partial` are also retried, and their Wayback metrics
  are refreshed.
  Other existing values, including numeric zeroes, are preserved.
- `Backlinks 1k+` stores active referring domains with traffic of at least
  1,000, with one result per domain and no first-seen date restriction.
- The Wayback scan uses CDX resume-key pagination and reads up to 150,000 HTML
  captures per domain. It classifies every homepage capture in the retrieved
  history and scans up to 50 additional unique non-homepage snapshots for
  casino/adult/sex terms. Unique snapshots are downloaded with at most four
  concurrent requests. It fills the earliest/latest capture years and fetches
  archived HTML to estimate sequential homepage theme periods. Theme periods
  are based only on casino/adult/sex
  terms, with all other captures classified as `Other`; returning to a theme
  after a different period counts again. `Casino/Adult History` is the
  combined result across scanned snapshots and can report `Casino found`,
  `Adult found`, `Sex found`, or any combination such as
  `Casino + Adult + Sex found`, as well as `Not found`, `Inconclusive`, or
  `No captures`. Sex terms (`sex`, `sexo`, `sexual`, `erotic`, `erotica`,
  `escort`) are classified separately; `escort` remains an Adult term as well.
  Capped or incomplete scans are marked `Partial`; if no terms are found in a
  partial scan, the combined result is `Inconclusive`. If CDX reaches its cap or
  some non-homepage snapshots are not scanned, the archive status is `Partial`.
- `Wayback First Year` and `Wayback Last Year` are Number fields. When no HTML
  captures are found, both are written as `0`.
- The `All Backlinks` field is not calculated or changed by this runner.
- The default batch is 25 domains, with a maximum of 100 per run.
- The Ahrefs run makes one request per unique domain in a run and returns at most
  12 qualifying rows. With the current fields and filters, that caps the request
  at 144 API units per domain (12 rows × 12 units); the minimum is 50 units.
  If all 12 rows are returned, the result may be truncated, so `Backlinks 1k+`
  is left unchanged rather than writing an incomplete count. Duplicate domains
  reuse the same result within the run.
  The WAYBACK CHECKS run uses Wayback CDX and is independent of Ahrefs API units.
  It requires the Airtable token but not the Ahrefs API key.
- If Internet Archive returns HTTP 503, the runner reports that Wayback is
  temporarily unavailable, cancels queued snapshot requests, and skips the
  remaining domains in that batch. The failed domain is not written to Airtable;
  retry the batch after the archive service recovers.
- The worker runs in memory. Do not restart or redeploy the service during a
  job. Stop cancels queued snapshot fetches and marks an interrupted scan
  `Partial`, so it can be retried. Render's free service may sleep while idle;
  open it and wait for it to wake before starting a run.