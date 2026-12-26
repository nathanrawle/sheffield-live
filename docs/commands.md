# Command Reference

This repository has one Go monolith and two entrypoints:

- `./cmd/web` serves the site
- `./cmd/ingest` performs manual venue-source ingestion and review staging

## `./cmd/web`

Run:

```bash
ADMIN_AUTH_DISABLED=1 go run ./cmd/web
```

Environment:

- `ADDR` defaults to `:8080`
- `DB_PATH` defaults to `./data/sheffield-live.db`
- `MEDIA_ROOT` defaults to `./data/media`
- `MEDIA_URL_PREFIX` defaults to `/media`
- `ADMIN_PASSWORD_HASH` is required unless `ADMIN_AUTH_DISABLED=1`
- `ADMIN_AUTH_DISABLED=1` disables admin login for disposable local development only
- `ADMIN_COOKIE_SECURE` defaults to `true`; set `false` only when testing auth over local HTTP
- `LOG_LEVEL` defaults to `info`; supported values are `debug`, `info`, `warn`, and `error`
- `LOG_FORMAT` defaults to `text`; supported values are `text` and `json`

See [Logging](logging.md) for log fields, examples, and stdout/stderr behavior.

Generate an admin password hash:

```bash
printf '%s' 'your admin passphrase' | go run ./cmd/admin-password-hash
```

Behavior:

- opens and bootstraps the SQLite database on startup
- validates the opened store once before serving
- serves server-rendered HTML
- protects `/admin` routes with a passphrase-backed session when auth is enabled
- serves copied local media files from `MEDIA_ROOT` under `MEDIA_URL_PREFIX`
- logs startup, request, readiness, and internal error events to stderr
- uses `modernc.org/sqlite`
- requires writable storage for the database path

Routes:

- `GET /` home event board
- `GET /events` event board alias
- `GET /events/{slug}` event detail
- `GET /events/{slug}/calendar.ics` single-event iCalendar download for a public listing
- `GET /venues` venue list
- `GET /venues/{slug}` venue detail
- `GET /admin/login` admin login page
- `POST /admin/login` start an admin session
- `POST /admin/logout` end an admin session
- `GET /admin` admin landing page
- `GET /admin/review` open event-review cluster queue
- `GET /admin/event-review/history` event-review history
- `GET /admin/event-review/{clusterID}` event-review cluster detail
- `GET /admin/legacy-review*` authenticated 404 for retired legacy review routes
- `GET /admin/import-runs` read-only import history
- `GET /admin/import-runs/{id}` read-only import run snapshot metadata
- `GET /admin/venues` provisional venue queue
- `GET /admin/venues/{slug}` provisional venue detail
- `GET /admin/rooms` provisional room queue
- `GET /admin/rooms/{venueSlug}/{roomSlug}` provisional room detail
- `GET /admin/configuration` genre inference configuration
- `POST /admin/configuration` save, delete, or recompute genre inference rules
- `POST /admin/venues/{slug}` save provisional venue field edits or validate the venue when venue writes are available
- `POST /admin/rooms/{venueSlug}/{roomSlug}` save provisional room field edits or validate the room when room writes are available
- `POST /admin/event-review/{clusterID}` discard, save source identity choices, supersede, or resolve an eligible event-review cluster
- `GET /healthz` plain-text health check
- `GET /readyz` plain-text readiness check backed by a cheap store probe
- `GET /static/site.css` embedded stylesheet
- `GET /static/cards/{name}.svg` embedded illustrations for event cards without artwork
- `GET /media/{path}` copied event media when `MEDIA_ROOT` is configured

The provisional venue queue lists provisional venue rows created from newly detected venue evidence during new-cluster staging, singleton auto-promotion, or manual review resolution. Detail pages show upcoming linked events. When venue writes are available, they also show editable venue fields and support two POST actions on the same route: save field edits in place or validate the venue and return to the queue. If venue writes are unavailable, provisional venue detail remains read-only and hides those controls.

The provisional room queue lists provisional room rows created from newly detected room evidence under an existing venue. Detail pages show upcoming linked events for that venue room. When room writes are available, they support the same save-or-validate workflow as provisional venues.

`/admin/configuration` exposes genre inference rules. Defaults are loaded from `config/genres.yaml`, copied into SQLite, and can be overridden through the admin page. Saving or deleting a rule recomputes stored event genres and refreshes the top-two `events.genre` summary cache.

`/events` shows tonight, tomorrow and seven more days in Sheffield time. It displays the date range and skips days without shows. **Show later dates** jumps to the next populated day in the all-dates view, keeping any venue and area filters.

Use the date links for today, this weekend (Friday to Sunday), the next seven days including today, or all upcoming dates. **Clear filters** returns to the default board. Direct links accept these query parameters.

- `window=all|today|tonight|week|weekend` (`tonight` is an alias for `today`)
- `area={venue-neighbourhood}`
- `venue={venue-slug}`

`/admin/review` flash query parameters:

- `event_review_discarded=1`
- `event_review_resolved=1`
- `event_review_superseded=1`

`/admin/event-review/{clusterID}` flash query parameters:

- `source_identity_choices_saved=1`

Review behavior:

- `/admin/review` is the open event-review cluster queue
- event-review clusters use field-by-field source identity choices, a canonical draft summary, and persisted majority defaults
- open event-review clusters preselect those persisted defaults when no manual draft exists
- event-review history and detail live under `/admin/event-review/...`
- `/admin/legacy-review*` returns 404 after admin auth; legacy review groups are historical schema only
- event-review detail pages link event context through `/admin/events/{slug}`, so admins can inspect withheld or duplicate records that public `/events/{slug}` may hide
- event-review detail pages may include a `Live canonical snapshot` matrix column sourced from an existing live event
- review summaries derive shared venue labels from deterministic matching over stored candidate venue slug, venue text, and raw location evidence
- review candidates can carry optional room evidence; room selection is a canonical field, and published events keep both the selected venue and selected venue room links
- the event-review queue shows a read-only link to the latest successful import when the store provides import history
- `action=save_source_identity_choices` stores source identity choices for eligible event-review clusters
- `action=discard` discards an event-review cluster
- `action=supersede` marks an event-review cluster as superseded by another cluster
- discard and supersede are administrative escape hatches; terminal editorial decisions are the eligible resolve actions shown on the detail page
- eligible import-review resolve actions can insert a new listing, attach selected supporting evidence to one existing event, confirm a near-title same-event match, confirm a near-title false positive and insert a new listing with separations, or apply authoritative import semantics
- eligible title-repair resolve actions can apply a simple repair, merge/update a slug-conflict duplicate, or keep a slug-conflict event separate without changing the title
- eligible historical-duplicate resolve actions can apply stored live actions, override canonical/withhold actions, or keep all reviewed/provisional events separate with pairwise separations
- unknown open conflict types show an unsupported-cluster blocker and remain non-resolvable until a producer and editorial policy exist
- eligible resolve actions publish or update one canonical public event, or record a no-publish separation decision for false-positive duplicates
- manual review resolution canonicalizes the selected venue to an existing venue when the evidence yields one unique match
- new-cluster staging and non-authoritative singleton auto-promotion can create provisional venue rows immediately when venue evidence is uniquely new
- open-cluster restaging can backfill a provisional venue row only when a previously evidence-less candidate is refreshed with usable raw venue evidence
- when no unique existing venue match exists at manual review resolution time, resolution creates a provisional venue row and publishes against it in the same transaction if one does not already exist
- ambiguous venue evidence fails closed and leaves the cluster open
- canonical-backed duplicate resolution can update the matched live event in place
- when authoritative source identity and canonical slug match point at different live events, authoritative identity wins
- resolved event-review clusters can persist secondary-source `genre` and `description` evidence for matching non-selected candidates
- non-authoritative secondary-source evidence is cumulative; matching candidates use the same venue slug and start time plus a title match after case and whitespace normalization
- later resolved review records overwrite matching source/event rows when they provide new non-empty values, but absence does not delete earlier rows
- resolved or discarded event-review clusters are read-only and disappear from the open queue
- event-review history lists the 50 newest terminal clusters
- import history and import run detail pages are read-only and available only when the store implements them
- import run detail pages show summary fields and snapshot metadata only; stored snapshot payload bodies are not rendered

## `./cmd/ingest`

Run:

```bash
go run ./cmd/ingest -user-agent "sheffield-live manual ingest (contact: you@example.com)"
```

Or let the command derive a default user agent from git config:

```bash
go run ./cmd/ingest
```

Defaults:

- no `-source` runs every registered source in registry order
- `-source {key}` runs one source
- `-limit` defaults to `20`
- `-timeout` defaults to `10s`
- `-db` overrides `DB_PATH`
- event reviews are staged by default
- logs are written to stderr; stdout remains the JSON report stream

Validation:

- `-limit` applies to live ingest and replay, and must be between `1` and `50`
- `-timeout` must be positive
- command flags for `replay` must appear before the optional import run ID, e.g. `replay -limit 20 42`
- replay does not require a user agent

Live ingest:

- user-agent flag: `-user-agent`
- `-contact` overrides the contact detail used in the default user agent
- `-contact none|null|false` suppresses contact info in the default user agent even when git `user.email` is set
- when `-user-agent` is omitted, the command uses `sheffield-live ingest/1.0` and appends `(contact: <email>)` when it can derive an email from local or global git `user.email`
- supported source keys come from the [source catalog](sources.md#source-catalog) in [config/sources](../config/sources/)
- each GET has one timeout budget across both attempts. HTTP 502, 503 and 504 get one retry after a second unless the server specifies a wait. HTTP 429 requires an explicit `Retry-After`. A requested delay must be valid, at most two seconds and shorter than the remaining budget
- no `-source` emits one aggregated JSON report under `results`
- fetches the selected source page
- Sidney & Matilda snapshots the source page, fetched ICS payloads, and linked event detail pages. ICS remains authoritative for event identity/times; detail pages enrich blank descriptions from clean schema.org `Event` JSON-LD or bounded event content only. The source page also supplies room evidence for known room labels such as Factory, Basement, and Gallery.
- Cafe No. 9 snapshots the WeGotTickets organiser page, follows pagination, snapshots event detail pages, and enriches descriptions from the detail page `Event information` section.
- Jazz at The Lescar snapshots the source page and parses repeated listing blocks into review candidates, using page text-fragment URLs as authoritative event identity
- The Greystones snapshots the events hub, discovers linked month pages, snapshots those pages, and parses repeated month-page listing rows into review candidates
- Leadmill snapshots the source page and fetched ICS payloads, then keeps only `Live` listings with Sheffield locations
- Yellow Arch snapshots the source page, parses embedded JSON-LD event data from that page, then snapshots candidate detail pages for description enrichment
- Corporation snapshots the source page, discovers linked event detail pages, snapshots those pages, and parses candidates from the detail-page HTML
- parses candidates, skips, and errors
- copies supported event images into local media storage when a source image URL is available; failures are reported as warnings and do not fail the ingest
- stores a best-effort image focus point for copied event images so card crops can prefer the most visually interesting area
- writes `sources`, `import_runs`, `snapshots`, and per-import-run snapshot retention metadata
- records the latest parseable candidate start time from the live ingest report for later snapshot cleanup; replay-derived reports do not update this metadata
- automatically runs stale snapshot cleanup after live modes that create snapshots, including default all-source ingest, single-source ingest, live repairs, and live repair `-dry-run`; cleanup and vacuum errors are logged but do not fail the ingest
- prints a JSON report to stdout
- batch mode continues after per-source failures but returns non-zero if any source run fails
- `-dry-run` skips event-review staging but still writes import runs, snapshots, and media metadata

Snapshot cleanup:

- command: `fix snapshots [-db path]`
- network-free
- deletes all snapshots for finished import runs whose recorded latest candidate start time is before today in `Europe/London`
- deletes finished import runs with no retention row or no parseable candidate start once their `finished_at` is at least 7 days old
- leaves `import_runs` rows in place and records a prune reason in `import_run_snapshot_retention`
- runs `VACUUM` after deleting snapshots and reports whether vacuum succeeded
- pruned import runs are no longer replayable because replay requires the stored snapshots

Replay:

- `replay [-db path] [-limit N] [-dry-run] [id]`
- no ID selects the latest finished import run by highest ID
- failed selected runs return a clear error; replay does not fall back to the latest successful run
- network-free
- only replays finished succeeded runs
- validates the stored snapshot envelope version and body SHA-256
- refuses missing or ambiguous snapshot matches
- auto-detects the source from stored page snapshot metadata
- reconstructs source-specific extraction from stored source page snapshots
- reuses previously copied image assets by source URL and does not fetch remote image bytes
- Sidney & Matilda replays source-page extraction to ICS links and matching ICS snapshots by URL and final URL
- Leadmill replays source-page extraction to the linked official iCal feed and reapplies the same `Live` plus Sheffield filter from stored ICS snapshots
- Yellow Arch replays candidate parsing from the stored source page snapshot and replays stored detail-page snapshots for description enrichment without network access
- Sidney & Matilda and Cafe No. 9 replay stored detail-page snapshots for description enrichment without network access

Event-review staging:

- runs by default for live ingest and normal replay
- `-dry-run` emits an explicit disabled `review_stage` object and skips staging
- wraps the ingest report with `review_stage`
- creates duplicate event-review clusters
- creates singleton event-review clusters only for singleton candidates that were not auto-promoted first
- persists review-candidate venue evidence as `venue_text` and `venue_location_raw`; for ICS sources `venue_text` stays cleaned for display while `venue_location_raw` preserves the unfolded raw `LOCATION` text for later decoded comma/newline venue parsing
- persists optional review-candidate room evidence as `room_text` plus room slug/name rows
- singleton candidates may auto-promote when they are the first matching live event seen; authoritative sources can also upgrade provisional events in place
- supporting singleton candidates are not auto-promoted when a nearby same-venue live event matches by exact clean title, aggressively normalized title, or normalized headliner
- singleton auto-promotion can create a provisional venue row immediately for a uniquely new venue
- duplicate event-review clusters may also auto-resolve as `canonical_exact_match` or `unanimous_duplicate`
- reports `event_review_clusters_created` and `event_review_clusters_reused`
- reports `auto_promoted_count` and `auto_promoted`
- reports `event_review_clusters_auto_resolved_count` and `event_review_clusters_auto_resolved`
- each staged or reused cluster includes `cluster_id` and `result: created|reused`
- when staged evidence mixes terminal and open matches, `event_review_clusters[].cluster_id` is the open/actionable cluster ID for follow-up review
- each duplicate auto-resolved row includes `title`, `result`, `cluster_id`, `candidate_count`, and `canonical_event_slug` when applicable
- `event_review_clusters_auto_resolved[].cluster_id` is the terminal auto-resolved cluster ID for that history row
- each staged or reused cluster persists a link to the current import run
- staging can create provisional venue rows immediately for newly created staged clusters when venue evidence is uniquely new, even when no event is published yet
- successful supporting singleton auto-promotion creates provisional events, does not create authoritative source links, does not create secondary-source info rows, and resolves matching stale open singleton clusters by `staging_key` while linking the current import run
- supporting singleton candidates blocked by the near-title guard remain available as staged review evidence
- only runs after a successful ingest

Description repair:

- live mode: `fix descriptions [-source sidney-and-matilda|cafe-no-9]`
- replay mode: `replay -descriptions [id]`
- applies by default; `-dry-run` skips repair writes
- reuses the normal live or replay parser output, including stored detail-page snapshots during replay
- updates only eligible existing `events.description` values for owned authoritative sources
- does not stage event-review clusters, auto-promote events, create new events, or mutate non-description event fields
- emits `description_repair` with dry-run/apply state, `description_repaired`, `description_unchanged`, `description_skipped`, and repaired event slugs

Event title repair:

- live mode: `fix titles [-source <key>]`
- replay mode: `replay -titles [id]`
- applies by default; `-dry-run` skips repair writes
- authoritative source matches may update existing `events.name` and derived `events.slug` directly
- non-authoritative matches never overwrite events with authoritative source links; eligible supporting matches create or reuse an event-review cluster
- does not create new public events
- emits `title_repair` with dry-run/apply state, event-review cluster counts, and per-event change rows
- staged cases include `event_review_cluster_id` and `event_review_cluster_status`

Historical duplicate repair:

- command: `fix historical-duplicates`
- applies by default; `-dry-run` skips repair writes
- uses the store default historical duplicate window
- emits `historical_duplicate_repair`

Image focus repair:

- command: `fix image-focus [-media-root path]`
- applies by default; `-dry-run` skips focus writes
- reads existing local copied image files from `-media-root`, `MEDIA_ROOT`, or `./data/media`
- recomputes image focus metadata on `image_assets`, `review_candidates`, and `events`
- emits `image_focus` with dry-run/apply state, `updated`, `defaulted`, `missing_files`, `decode_failures`, and any per-asset errors
- returns non-zero only when the report's `errors` list is non-empty

### Checking all sources in isolation

Run from the repository root with both storage paths isolated. This exercises staging and snapshot cleanup without touching the normal database or media.

```bash
work=$(mktemp -d)
mkdir -p "$work/media/events"
DB_PATH="$work/events.db" MEDIA_ROOT="$work/media" go run ./cmd/ingest \
  >"$work/report.json" 2>"$work/ingest.log"
jq -r '.results[] | [.source, .report.status, .report.totals.candidates,
  .report.totals.skips, (.report.totals.unavailable_pages // 0),
  .report.totals.errors] | @tsv' "$work/report.json"
```

Check `unavailable_pages` even when the command succeeds. An empty Skiddle HTTP 202 can leave individual tickets unavailable at Alder or Delicious Clam. The report preserves the other listings and identifies the affected page in `calendars[].warnings`. A run with only unavailable pages fails.

A zero-candidate run can succeed when the parser explicitly marked every recognised listing as filtered. Inspect `calendars[].skips` and the `filtered` log field for the reasons. An empty page, unrecognised markup or an unexpected skip alone still fails. Replay uses the original capture time for date-sensitive filters.
